# New deployment from a block log

You build a new plugin-mode deployment by replaying a chain's block log through nodeos with the plugin, then starting coreindex with `--read-only`, the indexers and apiproxy on the store it writes. The replay writes every block from genesis, and the steps follow the order in which the services depend on each other.

## Storage

Plan six places before you build anything:

| Data | Filesystem | Notes |
|------|-----------|-------|
| Block log | Durable | A copy of an existing node's `blocks.log` and `blocks.index`. nodeos keeps appending to it once live. |
| Core storage and the ABI cache | Durable, with working syncs | The writer syncs each commit once nodeos is live. Put `abis/` inside core storage. |
| The plugin's buffer | Any local filesystem | Holds accepted blocks until they are irreversible. |
| Indexer databases | Fast local storage | One directory each for actionindex, txindex and any other consumer. |
| nodeos state | `tmpfs` or local disk | `chain-state-db-size-mb` must fit the chain. |
| Snapshots | Durable, apart from nodeos state | The restart point after a power loss when nodeos state is on `tmpfs`. |

Core storage compresses well under filesystem compression: on ZFS with `compression=zstd`, a Jungle4 store compressed 1.54 to 1, with `data.log` at 1.47 and `blocks.index` at 1.77. Keep syncs on for core storage. A filesystem that is slow to sync slows the writer directly; watch `roborovski_writer_fsync_seconds`, and check the pool's drives when it climbs.

The buffer's syncs matter only when its filesystem can lose writes that nodeos's state keeps. When nodeos state lives on `tmpfs`, a power loss or kernel crash loses that state too, and nodeos restarts from a snapshot or a replay that executes the buffered blocks again, so the buffer can sit on a filesystem with syncs off.

## Build

Build nodeos and `spring-util` from the release's `greymass/spring` commit as `plugins/roborovski_writer_plugin/README.md` describes, and coreindex, actionindex, txindex, coreverify and apiproxy from the release's `greymass/roborovski` commit with `make build`. Keep the build information with the commit:

```bash
./programs/spring-util/spring-util chain-state build-info -o build-info.json
```

`build-info` needs `-o <file>` or `-p` (print).

## Copy and check the block log

Copy the block log from a stopped node, or from a filesystem snapshot of a running one, into the new block directory, then check it:

```bash
spring-util block-log smoke-test --blocks-dir /data/chain/blocks
```

The check reports the log's version, its first and last block, and whether `blocks.log` and `blocks.index` agree. Start nodeos only on a log that passes.

## Replay

Configure nodeos as a history node with the plugin: `plugin = eosio::roborovski_writer_plugin`, `read-mode = head`, `blocks-dir` on the copied log, and `roborovski-writer-dir`, `roborovski-writer-abi-dir` and `roborovski-writer-buffer-dir` on the directories planned for them. `roborovski-writer-log-interval = 10` logs the replay rate. The plugin's example is `plugins/roborovski_writer_plugin/examples/config.ini` in `greymass/spring`.

Start nodeos on an empty core storage directory and an empty state directory. It replays the log from genesis; the writer records the genesis ABIs at block 1 and starts history at block 2. Follow the replay with:

```bash
grep "Block:" nodeos.log | tail -1
```

When the replay reaches the end of the log, nodeos syncs from its peers to the live head. Catch-up runs at the speed of the writer's per-commit syncs on core storage, which the `writer:` share of each rate line shows.

## coreindex

Start coreindex with `--read-only` on the store as [coreindex with --read-only](read-only.md) describes, with the chain's `chain-id`. On a long chain its first poll reads the whole block index before it serves (about a minute for 300 million blocks), and it answers `no published view` until then.

## Indexers

Start actionindex and txindex with local `history-source` and `abi-source` on core storage, each with its own `index-storage`. Each reads the store's block index for one to two minutes before it logs sync progress, then indexes from block 2 to the head and follows. Set `ignored-actions = eosio::onblock` on actionindex unless you serve `onblock` history.

Give actionindex a `stream-socket` or `stream-listen` when other services follow its actionstream, and start those services once actionindex is live.

## apiproxy

Start apiproxy last, with one `[route]` for each path you serve and the indexers' sockets as backends:

```
http-listen = 127.0.0.1:8080
metrics-listen = 127.0.0.1:9590
log-file = /var/log/roborovski/apiproxy.log

[route]
path = /account
backend = unix:///run/roborovski/actionindex.sock

[route]
path = /transaction
backend = unix:///run/roborovski/txindex.sock
```

## Check the heads

The deployment is live when every head equals nodeos's irreversible block: `last_irreversible_block_num` from nodeos's `/v1/chain/get_info`, `coreindex_committed_head_block`, `coreindex_served_head_block` and `coreindex_abi_head_block` from coreindex, and `actionindex_indexed_head_block` and `txindex_indexed_head_block` from the indexers. Compare a few account and transaction lookups through apiproxy with an existing deployment of the same chain.

## Snapshots

Once nodeos is live, take snapshots on a schedule through `/v1/producer/create_snapshot`, which needs `eosio::producer_api_plugin`, with `snapshots-dir` on the snapshot directory. After a power loss with nodeos state on `tmpfs`, nodeos restarts from a snapshot at or below the writer's committed block, and without one it needs a full replay.
