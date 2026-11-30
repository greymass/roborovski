# Recover

When a writer crashed and nodeos cannot start, you run `coreindex --recover` to bring core storage and the ABI cache back to their last commit. Every writer runs the same recovery when it starts, so in most cases starting the writer again is all a crash needs. Use this command when the writer cannot start, or when coreindex running with `--read-only` reports `head_uncertain` and you want readers back at full service before the writer returns.

```bash
coreindex --recover \
  --index-storage /data/roborovski/core \
  --abi-source /data/roborovski/core/abis
```

The command takes both writer locks, so stop every writer on the store first. It refuses to start while nodeos with the plugin, or coreindex in trace_api mode, holds the store. coreindex with `--read-only` holds no lock and can keep running.

Recovery removes everything written after the last commit: blocks past the manifest's head in the active slice, slices past it, and ABI entries past the committed extent. It changes nothing at or below the commit. It also finishes a [reset](reset-after-block.md) that was interrupted, and writes `control/published` so readers see the committed view. A store written before the release, with no manifest, is adopted at its last complete block instead.

Each root holds a `store.binding` file that names the store, and a writer writes the one in core storage first. Recovery completes a pair that a writer stopped between the two files: core storage bound and the ABI cache unbound before the store has a manifest, or a chain ID recorded in one root only. It refuses an ABI cache bound to a store whose core storage has no binding, a manifest beside an unbound ABI cache, and two roots that name different stores or different chain IDs.

Before it changes anything, recovery checks the committed head block. Its slice header must record the store's slice span and the slice's own block range, and its record must pass its CRC check, hold the head's block number and carry the block ID the manifest commits. Adoption also requires every slice above the adopted head to hold no block records, so a slice whose `blocks.index` cannot be read stops it, and requires `abis.index` and `abis.dat` in the ABI cache whenever core storage holds history. When a check fails, the command exits with an error that names the file or block and leaves every existing file as it was. Repair or remove the slice it names, or restore the ABI cache that belongs to the store, then run it again. Every writer makes the same checks at startup and refuses in the same way.

On success it prints one of:

```
Core storage and the ABI cache match the manifest: block 24851230, epoch 1, 4211 ABI entries
Adopted the store at block 24851230 under epoch 1
```

The blocks it removed were never published, so no reader saw them. The writer writes them again from its own source when it starts: nodeos from its buffer or by replay, coreindex from the trace files.

`--recover` runs on its own. It refuses to combine with `--read-only`, `--replay`, `--preflight`, `--reset-after-block` or the verify, repair and ABI rebuild modes.
