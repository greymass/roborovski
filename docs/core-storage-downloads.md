# Core storage downloads

You can start a Roborovski server from core storage that someone else published, which replaces the replay of a chain's whole history with a download. `roboutil core restore` downloads the store and a nodeos snapshot that fits it. `roboutil core publish` offers your own store to others, or to your own servers.

## Restore

Stop nodeos and every Roborovski service that uses the store: coreindex, actionindex and txindex. `roboutil` refuses to run while a writer holds the store, but it cannot see actionindex, txindex or a coreindex with `--read-only`.

```bash
roboutil core restore --chain jungle4 \
  --index-storage /data/roborovski/core --snapshot-dir /data/nodeos/snapshots
```

The command prints where the snapshot is and the order to start the services in: nodeos with `--snapshot`, coreindex, actionindex, txindex. nodeos runs forward from the snapshot, and the first blocks it processes are already in the store.

Every slice is checked as it arrives and put in place, so a restore that stops continues from there when you run the same command again. A store that already holds blocks of the chain keeps its finished slices and gains the ones it lacks. Slices that were there before are not checked; `coreverify --full --data-path /data/roborovski/core` checks them.

| Option | Use |
| --- | --- |
| `--source` | Another publisher's web address, or a folder |
| `--abi-source` | An ABI cache outside the core storage directory |
| `--buffer-dir` | The `roborovski-writer-buffer-dir` of nodeos, when a store that nodeos writes is updated or repaired and the buffer is outside core storage. `none` when nodeos does not continue from its own state |
| `--snapshot` | Your own nodeos snapshot, at or below the last block of the source |
| `--downloads` | Downloads at the same time, 64 by default and at most 256. Some storage hosts limit the speed of each connection, and more downloads make a restore from them faster |
| `--ignore-free-space` | Restore onto a compressed file system that has less free space than the unpacked files need |

### Damaged slices

`coreverify --full` reports damaged slices by number. This downloads slices 41 and 97 again and leaves the rest of the store alone:

```bash
roboutil core restore --chain jungle4 --index-storage /data/roborovski/core --replace-slice 41,97
```

nodeos continues from its own last block afterwards, because `roboutil` keeps the plugin's buffer of blocks that are not yet irreversible. It looks for the buffer inside core storage, and `--buffer-dir` names another place. When it finds no blocks there, it stops without changing the store. If the command is interrupted, run it again before you start nodeos.

The damaged copy stays until the new one has arrived and passed its checks. If actionindex or txindex read the damaged slice, rebuild that index.

## Publish

A store can be published when it holds the chain from its first block. nodeos and coreindex keep running, because a publish reads finished slices only.

```bash
roboutil core publish --config /etc/roborovski/publish-jungle4.ini
```

```ini
chain = jungle4
index-storage = /data/roborovski/core
catalog-target = /etc/roborovski/catalog-storage.env
files-target = /etc/roborovski/file-storage.env
snapshot-url = https://snapshots.eosnation.io/jungle4-v8/latest
upload-limit = 50
```

Each run uploads what the source lacks, uploads the catalog last and exits with an error if anything failed. Start it from a timer, for example every hour. The first run uploads the whole history, and later runs add a slice about every 83 minutes. One server publishes a chain at a time; another server with the same settings can take over.

`catalog-target` and `files-target` each take a folder or a file of storage settings. Without `files-target`, everything goes to the catalog's target. A folder needs a web server in front of it that answers requests for part of a file. When `files-target` is a folder of its own, `files-url` is the web address that serves it.

`snapshot-url` is an address that redirects to the newest nodeos snapshot. A publish follows it once a day, reads the snapshot's block and chain, and names it in the catalog when the published blocks reach it. The snapshot stays on its own host.

### Storage settings

The file has one setting on each line. Only the user that runs the publish should be able to read it.

```bash
S3_ENDPOINT=https://s3.gra.io.cloud.ovh.net
S3_BUCKET=example-core-storage
S3_REGION=gra
S3_KEY_ID=...
S3_SECRET=...
S3_ACL=public-read
PUBLIC_URL=https://example-core-storage.s3.gra.io.cloud.ovh.net
```

`PUBLIC_URL` is the address that readers download from. `S3_ACL` is for hosts that need each file marked as public, such as OVHcloud. Leave it out for Cloudflare R2.

### A damaged file at the source

A restore that receives a damaged file names it. Upload it again from the store:

```bash
roboutil core publish --config /etc/roborovski/publish-jungle4.ini \
  --upload-again 0000000001-0001000000.tar.zst
```

The new copy gets a new name, `0000000001-0001000000.2.tar.zst`, and the catalog switches to it. Regular runs do not read back files that are already online.

[The source format](../services/coreindex/coresource/FORMAT.md) describes the files and the catalog.
