# amber-next - an experiment

A second, independent implementation of amber's core, written to find out
whether a simpler design holds up at the size amber is used at (around
300,000 photos). Nothing under `src/` is touched and the two do not share a
repository format.

It covers `init`, `add`, `status`, `missing`, `rm`, `sync`, `push`, `pull`,
`remote` and `serve`. About 2,800 lines, against roughly 20,000.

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

**A store is just objects.** Because log entries are immutable and named,
a bucket holds the log as immutable segments (`log/<origin>/<first>-<last>`)
and blobs under their id. Nothing is ever rewritten, so concurrent writers
need no lock.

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
| `add`, everything new | 47.0 s, 576 MB | 12.6 s, 153 MB |
| `status`, nothing changed | 4.7-5.2 s, 215 MB | 2.2 s, 103 MB |
| `add`, nothing to do | 5.1 s | 1.7 s |
| `push` to a local repository | 107.7 s, 647 MB (rclone copies) | 16.5 s, 241 MB (hard links) |
| `push` over the pipe protocol (copies and verifies) | - | 22.9 s, 207 MB |
| `push` to a directory store (copies) | - | 21.7 s, 287 MB |
| `push` again, nothing to send | 8.6 s | 4.0 s |
| materialise 300k files in the receiver | 21.1 s | 8.4 s |
| `status` in the receiver | 16.3 s | 2.2 s |
| `sync`, nothing to exchange | 5.6 s | 2.3 s |
| database size | 376 MB | 89 MB |

Hashing itself is the same code in both (40 x 64 MB: 0.3 s either way), so
with 400 GB of photos the first `add` is bound by the disk in both; the
difference above is everything around the hashing.

The S3 backend was run against `rclone serve s3` on localhost: push, pull
from a second repository, byte-identical trees, including a 64 MB multipart
upload. It has not been run against a real provider.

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

- `mv`, `fsck`, `orphaned`, `config`, and Windows.
- Progress bars and the log file. Output is a summary line.
- Parallel bulk transfer over SSH. The pipe is one stream; for 400 GB over a
  fast link it would want several.
- Browsable names in a store. Blobs are stored by id, which is what makes the
  store lock-free and rename-free, but you cannot look at the bucket and see
  your photos. Amber's current store keeps names; that is a real trade.
- Compaction of a store's log segments, and compression of them
  (about 100 bytes per event today).
- Migration from an existing repository.
- Hardening: one process per repository at a time is enforced by the
  database lock and nothing friendlier.
