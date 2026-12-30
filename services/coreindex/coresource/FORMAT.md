# Core storage source format

A publisher offers a chain's core storage as files that never change, plus one list of them, the catalog. `roboutil core publish` writes the files and `roboutil core restore` reads them. Any web server that answers requests for part of a file can serve them, and so can a folder.

## Layout

A source is a web address or a folder. Each chain has one folder below it, named with lowercase letters, digits, dots, underscores and dashes.

| Path | Contents |
| --- | --- |
| `<chain>/catalog.json` | The catalog |
| `<chain>/archives/<first>-<last>.tar.zst` | 100 slices, 1,000,000 blocks |
| `<chain>/slices/<first>-<last>.tar.zst` | One slice, 10,000 blocks |
| `<chain>/abis/<last>.tar.zst` | The ABI cache through block `<last>` |

Block numbers in names have ten digits. A corrected or replaced copy has a number before the suffix, as in `0000000001-0001000000.2.tar.zst`. The catalog is the only record of which files are in use and where they are, so a reader takes addresses from it and never builds them.

A publisher uploads a file before the catalog that names it. The catalog is the only file that is overwritten, and web servers should send it with `Cache-Control: no-cache`.

## Archives and slices

Each file is an ordinary tar file compressed with zstd. A slice's three files, `data.log`, `blocks.index` and `sha256.txt`, are stored under the slice's directory name, `history_0000000001-0000010000`. They are copies of the files in a store, which [the publication format](../../../libraries/coremanifest/FORMAT.md) describes.

Every slice is one zstd frame. The catalog holds the frame's position, length and checksum, so a reader can fetch and check one slice of an archive by its byte range. The frame unpacks to the slice's three tar entries. The last frame of a file holds the 1,024 zero bytes that end a tar file and belongs to no slice.

An archive replaces the single slices of its range once all 100 are finished. The replaced files stay at the source for 30 days.

## ABI cache

The file holds `abis.dat` and `abis.index`, cut after the last entry at or below the catalog's `last_block`. A new one is published with every new slice, and the one before it stays for a day.

## Catalog

The catalog is a JSON object.

| Field | Meaning |
| --- | --- |
| `format` | 1. A reader refuses any other number |
| `chain` | The chain's folder name |
| `chain_id` | The chain ID, 64 hex characters |
| `updated` | When the catalog was written, in UTC |
| `slice_blocks` | Blocks in a slice, 10,000 |
| `last_block` | Last block of the last file |
| `files` | Archives and slices in block order, from block 1 to `last_block` without a gap |
| `abi_cache` | `url`, `last_block`, `bytes`, `size` and `sha256` of the ABI cache |
| `snapshot` | A nodeos snapshot at or below `last_block`: `url`, `block`, `block_id`, `bytes`, `size` and `sha256`. Absent when the publisher names none |
| `publisher` | What the next publish needs. Readers ignore it |

In every entry `bytes` is the length of the file as it is downloaded and `size` is its length unpacked. A `url` is a full web address, or a path below the catalog's folder.

Each entry of `files` has these fields:

| Field | Meaning |
| --- | --- |
| `url` | Where the file is |
| `first_block`, `last_block` | The block range |
| `bytes`, `sha256` | Length and SHA-256 checksum of the whole file |
| `slices` | One entry for each slice, in order |

Each entry of `slices` has these fields:

| Field | Meaning |
| --- | --- |
| `offset`, `bytes` | Where the slice's frame starts in the file and how long it is |
| `size` | The length of the slice's three files together |
| `sha256` | SHA-256 checksum of the frame |
| `last_block_id` | ID of the slice's last block |

Two writers of the same chain store the same blocks in files that differ, because each record holds the writer's own execution times. `last_block_id` shows whether a store and a source hold the same history.

## The publisher's own fields

`publisher.remove` lists replaced files as `url` and `after`, the time from which a publish deletes them. `publisher.snapshot_checked` is when the publisher last looked for a nodeos snapshot, and `publisher.snapshot_waiting` is one above `last_block`, which the catalog names once the published slices reach it.
