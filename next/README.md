# amber-next - an experiment

A second, independent implementation of amber's core, written to find out
whether a simpler design holds up at the size amber is used at (around
300,000 photos). Nothing under `src/` is touched and the two do not share a
repository format.

It covers `init`, `add`, `status`, `missing`, `orphaned`, `remove`, `move`,
`fsck`, `sync`, `push`, `pull`, `remote`, `config set-name` and `serve`, with
a progress bar and a log file per run. About 3,600 lines, against roughly
20,000.

## What is different

**One database.** A repository is a single RocksDB with a column family per
table. A commit is one write batch through the write-ahead log: log entries,
the state they reduce to and the version vector land together. There is no
reducer task, no watermark and nothing to catch up on when opening.

**Events are named `(origin, seq)`.** Every repository numbers its own events
from 1 without gaps. "What do you have?" is then one number per origin - a
version vector - and syncing is "send me everything above these". No table of
known ids, no per-peer offsets, and history travels through intermediaries
for free.

**Conflicts resolve the same everywhere.** A write is stamped with a hybrid
logical clock and its origin; the larger stamp wins a key, so a tie cannot
depend on arrival order. Removals stay as tombstones. See *A convergence bug*
below for why that matters.

**One remote abstraction.** `Remote` is seven methods: exchange log entries,
send blobs, fetch blobs. It has three implementations:

| | |
|---|---|
| `Repo` | a repository on this machine, called directly; blobs are shared by reflink or hard link, or copied and verified |
| `wire::Client` | a repository behind a pipe: `ssh host amber-next serve /path`. Replaces gRPC, the forwarded port, the auth key and the embedded SSH client |
| `Bucket` | plain storage - a directory or an S3 bucket. Replaces rclone and the parquet files |

**A store is just your files.** A bucket holds every file under its own
name, so it can be browsed, served to an image viewer or read with any S3
tool, without amber. Amber's records sit beside them under `.amb/`: the log
as immutable segments (`.amb/log/<origin>/<first>-<last>`), which is all a
second repository needs to join. Nothing is ever rewritten, so concurrent
writers need no lock. As today, a blob is fetched from where it was uploaded
(a rename moves nothing), a name is never overwritten (new content for a path
goes beside the old as `Photo.3f2a91c0.jpg`), and names an object key cannot
hold are escaped. Unlike today, non-ASCII names are kept as they are.

**Transfers run in parallel.** Eight blobs at a time between repositories -
over SSH on eight connections that only touch the blob store, beside the one
that owns the database - and sixteen requests at a time against S3, with
multipart upload for large files.

**Threads and batches instead of async streams.** A scan is four stages -
walk, classify, hash, collect - joined by bounded channels that carry batches
of files. The classifier looks a whole batch up with one multi-get per table,
which is the hand-written left join, done by RocksDB. Tokio appears only
inside the S3 backend, where sixteen uploads at once is what it is good at.

**Scanning an unchanged tree writes nothing.** One cache row per path
(`size, mtime -> blob`) replaces the observation, check and materialisation
tables. "May amber replace this file?" becomes "is its content safe in the
blob store?".

**Paths are bytes.** A file name need not be UTF-8.

## Measurements

300,000 files (1.9 GB, ~2% duplicates), 4 cores, warm page cache, both built
`--release`. Time and peak memory:

| step | amber | amber-next |
|---|---|---|
| `add`, everything new | 47.0 s, 576 MB | 12.0 s, 152 MB |
| `status`, nothing changed | 4.7-5.2 s, 215 MB | 1.7-2.9 s, 105 MB |
| `add`, nothing to do | 5.1 s | 1.7 s |
| `push` to a local repository | 107.7 s, 647 MB (rclone copies) | 10.8 s, 244 MB (hard links) |
| `push` over the pipe protocol (copies and verifies) | - | 19.9 s, 211 MB |
| `push` to a directory store (copies) | - | 17.4 s, 354 MB |
| `push` again, nothing to send | 8.6 s | 3.9 s |
| materialise 300k files in the receiver | 21.1 s | 9.3 s |
| `status` in the receiver | 16.3 s | 1.9 s |
| `sync`, nothing to exchange | 5.6 s | 1.9 s |
| `fsck` (reads every blob) | not measured | 3.6 s |
| database size | 376 MB | 90 MB |

Hashing itself is the same code in both (40 x 64 MB: 0.3 s either way), so
with 400 GB of photos the first `add` is bound by the disk in both; the
difference above is everything around the hashing.

The S3 backend was run against `rclone serve s3` on localhost: 20,000 files
and two 64 MB multipart uploads pushed in 5.6 s, checked, and pulled into a
second repository in 4.7 s with byte-identical trees. It has not been run
against a real provider, and the pipe protocol has not been run over a real
SSH connection - only over a local command.

## A convergence bug this design avoids

`a` adds `f.txt`. `b`, without having synced, adds its own `f.txt` and then
removes it. `c` syncs with `b` then `a`; `d` syncs with `a` then `b`.

With today's amber, `c` ends up believing `f.txt` exists and `d` that it does
not, and syncing `c` with `d` does not repair it: the removal deletes the row,
so when `a`'s older write arrives at `c` there is nothing left to compare it
against. Reproduced with the current binary. Here the tombstone keeps the
removal's stamp
(`repositories_converge_whatever_order_they_hear_things_in`).

## What is not here

- Migration from an existing repository or an existing rclone store.
- Windows, by decision.
- A real-world run: actual SSH, an actual S3 provider, 400 GB.
- `--transfers` and friends: the degree of parallelism is a constant.
- Resuming inside a large file. An interrupted transfer repeats the blobs
  that were in flight, not the ones that arrived.
- Protection against two repositories uploading different content under the
  same new name at the same moment. The loser's blob fails verification when
  fetched, and `fsck` of a store compares names and sizes, not content.
- Names that differ only in case, for stores on case-insensitive filesystems.
- Compaction and compression of a store's log segments (about 100 bytes per
  event today).
- The progress display is one bar per phase - no per-file lines.
