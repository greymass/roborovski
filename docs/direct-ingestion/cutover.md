# Cutover

You can move an existing store from trace_api mode to plugin mode, and back, without re-encoding any history. The new writer verifies the overlap with what the store holds and appends from the block after the store's head. New history pauses from the moment the old writer stops until the new one catches up, and readers keep serving everything already published throughout.

Both directions follow the same five steps:

1. Run release binaries for every reader and both writers.
2. Run the [preflight](preflight.md) for the replacement writer and resolve its blockers.
3. Stop the current writer.
4. Start the replacement writer, which validates the store again under its own lock and recovers any interrupted commit before it writes.
5. Run coreindex in the role the new mode needs, and check that the published head and the consumers advance.

## Before the first cutover

- Every reader and coreindex run the release, and coreindex in trace_api mode has started once on the store, which writes `control/manifest` and `control/published`. [Production rollout](rollout.md) gives the order.
- nodeos with `eosio::roborovski_writer_plugin` is built, and the trace-patched nodeos the store was written with stays available for the way back.
- The history node can take snapshots. Load `eosio::producer_api_plugin` and bind its `snapshot` HTTP category to an address only operators reach, for example `http-category-address = snapshot,127.0.0.1:8888` beside the node's other category addresses, or use the node's existing snapshot schedule. Without the category address, `create_snapshot` returns `404 Unknown Endpoint`.

The examples use core storage at `/data/roborovski/core` and the ABI cache at `/data/roborovski/core/abis`.

## From trace_api mode to plugin mode

1. **Take a snapshot on the trace_api node** at a block S that the store already holds or will hold within minutes, copy it out of the node's data directory, and describe it:

   ```bash
   curl -s -X POST http://127.0.0.1:8888/v1/producer/create_snapshot
   cp /data/nodeos/snapshots/snapshot-<id>.bin /data/snapshots/
   spring-util snapshot info /data/snapshots/snapshot-<id>.bin > /data/snapshots/S.info.json
   ```

   A snapshot close to the store's head keeps the pause short, because nodeos replays every block from S to the head before it appends.

2. **Run the preflight** once the store's published head has passed S:

   ```bash
   coreindex --preflight --preflight-target plugin \
     --index-storage /data/roborovski/core --abi-source /data/roborovski/core/abis \
     --chain-id <chain id> --snapshot-info /data/snapshots/S.info.json
   ```

   Continue on exit 0. The report's `block source` entry is unestablished: nodeos needs blocks S+1 onward from its peers.

3. **Stop coreindex, then the trace_api nodeos,** with SIGTERM. The store's published head H is now fixed, and readers that read files keep serving through H. Running the preflight again reports H as `boundary.head`, with `writer_active` false.

4. **Start nodeos with the plugin from the snapshot.** Move the trace_api node's data directory aside and start the release nodeos on an empty data directory with the plugin's configuration (`plugins/roborovski_writer_plugin/examples/config.ini` in `greymass/spring`):

   ```bash
   nodeos --data-dir /data/nodeos --config-dir /etc/nodeos-direct --snapshot /data/snapshots/snapshot-<id>.bin
   ```

   The log reports `Roborovski writer started live at committed block H` as the plugin starts. nodeos then fetches blocks from S+1 from its peers, the plugin checks each block up to H against the block ID core storage holds and skips it, and it appends from H+1. `roborovski_writer_committed_block` passing H shows the overlap verified and new history written.

5. **Start coreindex with `--read-only`** using [`examples/coreindex-read-only.conf`](examples/coreindex-read-only.conf). `get_info` reports `state: ready` and a head past H. actionindex and txindex continue from their indexed heads without a reindex.

## From plugin mode to trace_api mode

1. **Take a snapshot on the plugin node** at a block S and copy it to `/data/snapshots/`, as above, and let the store's published head pass it.

2. **Stop nodeos** with SIGTERM. The plugin commits what is irreversible and exits; its log reports `Roborovski writer stopped at committed block H`. coreindex with `--read-only` keeps serving through H.

3. **Start the trace-patched nodeos from the snapshot.** Move the plugin node's data directory aside and start the trace-patched nodeos on an empty data directory, with trace_api writing to a trace directory inside it ([`examples/nodeos-trace.ini`](examples/nodeos-trace.ini)):

   ```bash
   nodeos --data-dir /data/nodeos --config-dir /etc/nodeos-trace --snapshot /data/snapshots/snapshot-<id>.bin
   ```

   Wait until its last irreversible block passes H, so the trace files hold H+1.

4. **Run the preflight:**

   ```bash
   coreindex --preflight --preflight-target trace_api \
     --index-storage /data/roborovski/core --abi-source /data/roborovski/core/abis \
     --chain-id <chain id> --trace-dir /data/nodeos/traces --stride 10000
   ```

   Continue on exit 0. A blocked `trace input` check means the trace files do not hold H+1; its detail adds the block they start at, or the stride they use, when either rules H+1 out. A blocked `trace identity` check means the trace files hold another chain or branch at H+1.

5. **Restart coreindex as the trace writer.** Stop coreindex running with `--read-only`, then start it with [`examples/coreindex-trace.conf`](examples/coreindex-trace.conf). It reads trace files from H+1 onward, and the published head passes H. actionindex and txindex continue without a reindex.

## When the new writer refuses

A replacement writer that finds a mismatch at startup exits before it writes, leaves the store unchanged, and names what is missing.

- nodeos started from a snapshot above H reports `nodeos is irreversible through block R but cannot name block H+1`. Start it again on an empty data directory from a snapshot at or below H.
- A snapshot whose block ID differs from the store at the same height fails the preflight's `snapshot` check, and the plugin stops with `block N is <id> in nodeos but <id> in committed history`. The snapshot belongs to another chain or fork; take one from this chain.
- coreindex in trace_api mode exits when the trace files start above H+1, with `trace files in <trace dir> start at block S+1, above block H+1 where coreindex resumes`. The trace_api nodeos started from a snapshot above H. Start it again on an empty data directory from a snapshot at or below H.
- coreindex in trace_api mode exits with `trace files in <trace dir> use stride 10000, but coreindex reads stride 500` when its `--stride` differs from the trace_api nodeos's `trace-slice-stride`. The trace_api preflight's `trace input` check names the same stride. Set `--stride` to match.
- coreindex in trace_api mode exits with `trace block H+1 in <trace dir> follows block ID <id>, and core storage holds <id> at block H` when the trace files come from another chain or branch, including trace files replaced after the preflight passed. Nothing is appended. Start the trace_api nodeos again on an empty data directory from a snapshot of this chain at or below H.
- While the trace files end below H+1, coreindex in trace_api mode waits and logs `Sync stalled at block H+1` every 30 seconds. Let the trace_api nodeos run past H, or point `trace-dir` at the right directory.
- A second writer on the same store, such as coreindex in trace_api mode while nodeos with the plugin runs, fails to take the writer lock and changes nothing.
- A service started with a socket path that a running service listens on exits with `socket <path>: another process is listening on this socket` and leaves that socket in place. Stop the running service first, or give the new one other socket paths.

A writer that stops part way through step 4 or 5 leaves the store at its last commit. Starting the same writer again resumes from there. Returning to the former mode is another cutover in the other direction, with the same steps.

nodeos that exits uncleanly during a cutover, from a crash, a kill or a power loss, refuses its data directory on the next start with `database dirty flag set (likely due to unclean shutdown): replay required`. The store is still at its last commit. Move the data directory aside and start nodeos again from the same snapshot on an empty data directory; the plugin accepts any snapshot at or below its committed head and resumes after that head. The same applies to the trace-patched nodeos, whose trace files then start again from the snapshot.

The plugin's buffer directory stays in core storage after a cutover to trace_api mode. Leave it: on its next start the plugin discards every buffered block at or below the committed head. Deleting it while nodeos is stopped is also safe, because it holds no committed history.
