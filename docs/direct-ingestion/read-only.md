# coreindex with --read-only

In plugin mode you run coreindex with `--read-only` beside the nodeos that writes the store. coreindex then serves the store over its local files, HTTP, the ABI endpoints and corestream, exactly as it does in trace_api mode, and writes nothing in core storage or the ABI cache. The flag serves any store another process writes, so a second coreindex can also run with it beside a coreindex that writes the store in trace_api mode.

## Configuration

```
read-only = true
index-storage = /data/roborovski/core
abi-source = /data/roborovski/core/abis
chain-id = <64 hex characters>
http-listen = 127.0.0.1:9400
http-socket = /run/roborovski/coreindex.sock
stream-listen = 127.0.0.1:9401
stream-socket = /run/roborovski/corestream.sock
metrics-listen = 127.0.0.1:9402
```

`index-storage` is the plugin's `roborovski-writer-dir` and `abi-source` is its `roborovski-writer-abi-dir`. The full file is [`examples/coreindex-read-only.conf`](examples/coreindex-read-only.conf).

With `--read-only`, coreindex refuses to start with any flag that writes or rebuilds storage: `--replay`, `--verify`, `--verify-only`, `--repair-slice`, `--repair-all`, `--rebuild-abis`, `--slice-download-url`, `--trace-cleanup-mode` and `--start-block`. It exits with one line naming each one it found:

```
--read-only serves storage another process writes; it refuses --replay, --trace-cleanup-mode
```

Remove those flags from its configuration. The trace_api-mode settings (`trace-dir`, `stride`, `workers`, `zstd`) are ignored with `--read-only`, so one file can serve coreindex in both modes during a cutover once `read-only` is the only line that changes.

## Start order

1. Start nodeos with the plugin. The core storage directory must exist before coreindex starts; nodeos creates it on its first start.
2. Start coreindex with `--read-only`.
3. Start actionindex, txindex and other consumers once coreindex reports `ready`.

coreindex can start before nodeos has committed anything. It opens its listeners, reports `not_ready`, refuses stream clients, and checks `control/published` every 100 ms until a published view appears.

## Readiness

`/v1/chain/get_info` and `/v1/history/get_info` report coreindex's state:

| `state` | HTTP status | Meaning |
|---------|-------------|---------|
| `ready` | 200 | coreindex serves history up to `head_block_num`, and corestream sends live blocks. |
| `not_ready` | 503 | No published view exists yet. The body carries `"error": "no published view"`. |
| `head_uncertain` | 503 | Storage extends past the published head and no writer holds the lock, which follows a writer crash. coreindex serves history through `history_through_block_num` and holds back head status and live blocks. |

A ready response also carries `committed_head_block_num`, the manifest's `epoch` and `manifest_age_seconds`, the time since the writer last published. Every info response carries `started_at_us`, the process start time in Unix microseconds, which changes only when coreindex restarts. When nodeos stops, coreindex keeps serving the last published view and `manifest_age_seconds` grows; alert on it the way you would on a stalled head.

coreindex serves the ABI cache at `abi-source` only while it belongs to the store it serves and holds everything the published view commits. On every poll it checks that the cache's `store.binding` names the same store UUIDs and chain ID as the core storage's binding and the manifest, and that `abis.dat` and `abis.index` reach the committed lengths with the last committed record in place. The info response carries `abi_path` and `abi_state`, which is `ready` or `not_ready`; while the cache is not served it also carries `abi_error`, naming the path and the mismatch, and the ABI endpoints answer 503 with the same message. A refused ABI cache leaves `state` and the served core history unchanged. Point `abi-source` at the plugin's `roborovski-writer-abi-dir`, or restore the cache that belongs to the store, and coreindex serves it from the next poll.

`head_uncertain` clears once a writer has recovered the store. Start nodeos again, and the plugin recovers it at startup. When nodeos cannot start, run [`coreindex --recover`](recover.md) on the store.

## Metrics

With `metrics-listen` set, coreindex exposes `/metrics`:

| Metric | Meaning |
|--------|---------|
| `coreindex_committed_head_block` | Head of the published view coreindex last read. |
| `coreindex_served_head_block` | Head coreindex serves over HTTP and corestream. |
| `coreindex_abi_head_block` | Block through which the served ABI cache is committed, and 0 while `abi_state` is `not_ready`. |
| `coreindex_head_uncertain` | 1 in the `head_uncertain` state. |
| `coreindex_commit_to_serve_seconds` | Histogram of the time from a commit to coreindex serving it. |

actionindex and txindex expose `actionindex_indexed_head_block` and `txindex_indexed_head_block`. The same coreindex gauges exist in trace_api mode, where coreindex commits and serves the same head.

## Consumers

actionindex and txindex read core storage and the ABI cache directly, or follow corestream (actionindex through `--sync-source`, txindex through a `stream://` history source). Both work unchanged in plugin mode once they run the release's binaries, which bound every read by `control/published`. Reading files directly, each takes core storage, the ABI cache and its own index directory:

```bash
actionindex --history-source /data/roborovski/core --abi-source /data/roborovski/core/abis --index-storage /data/roborovski/actionindex
txindex --history-source /data/roborovski/core --abi-source /data/roborovski/core/abis --index-storage /data/roborovski/txindex
```

With a local `--history-source`, each consumer decodes actions with the ABI cache at `--abi-source` only while that cache belongs to the store and holds everything its published view commits, the same check coreindex runs, repeated every 100 ms. While the check fails the consumer keeps indexing and returns actions undecoded, actionindex answers an explicit `decode=true` with 503 and the mismatch, and both log a warning naming the path and the mismatch; decoding resumes on the first check that passes. Decoding needs a local `--history-source` with a manifest: with a `stream://` source or a store that has no manifest, the consumer returns actions undecoded, actionindex answers an explicit `decode=true` with 400 `decode_unavailable`, and the startup log says the cache cannot be checked.

They keep following through a cutover in either direction without a restart. Consumers that use only coreindex's HTTP API or corestream need no upgrade.

During a [repair](repair.md), coreindex's head drops to the retained boundary, blocks above it return not found, and coreindex disconnects stream clients. A client that reconnects with a cursor above the new head is refused until the rebuild passes the cursor, then continues without receiving a block twice. Retained history stays readable throughout. Consumers keep what they indexed above the boundary; repair does not rewind them.

## Upgrades

Upgrade readers before writers, one at a time: actionindex, txindex and coreverify first, then coreindex, then nodeos. [Production rollout](rollout.md) gives the full order for an existing deployment.
