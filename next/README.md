# amber-next - an experiment

A second, independent implementation of amber's core, written to find out
whether a simpler design holds up at the size amber is used at (around
300,000 photos). Nothing under `src/` is touched and the two do not share a
repository format.

It covers `init`, `add`, `status`, `missing`, `orphaned`, `remove`, `move`,
`fsck`, `sync`, `push`, `pull`, `remote`, `config set-name`, `serve` and
the new `assimilate`, with
a progress display and a log file per run - the same commands, flags and
output as today. About 4,000 lines, against roughly 20,000.

Two things say whether it could replace the current implementation:

- **The existing integration tests pass against it.** All 101 cases in
  `tests/integration_*.rs` are read from the original files and run against
  this binary ([`tests/ported.rs`](tests/ported.rs)) - see
  [Parity](#parity-with-the-current-amber).
- **An end-to-end run at size**, with a local S3 server and a second machine
  over SSH, is one `docker compose` command: [`soak/`](soak/README.md).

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
goes beside the old as `Photo.3f2a91c0.jpg`), names differing only in case
are kept apart, and names outside a conservative ASCII set are escaped
exactly as today (`Übersicht` becomes `--c3-9cbersicht`).

**A name in a store is never written over, whoever took it.** Before an
upload the store is asked whether the name is free. If something is there
that this repository has not heard of - another repository got there first,
an upload was cut short before it was recorded, a file was put there by
hand - it is read back: if it is this very content it is taken as the
upload, and if not it is left alone and the blob goes beside it under a
name of its own. An upload that fits one request (8 MB) is also sent
"only if absent" (`If-None-Match: *`), so a store that honours that refuses
it even if someone took the name a moment after it was asked. And the ETag
the store gives an upload is recorded with the blob; a store gives an object
a new one when it is replaced, so `fsck` of the store notices anything
written over behind amber's back.

**What a store has to support is the plain core of S3.** Providers differ
in everything beyond it, so amber requires only:

- requests signed with SigV4, sent path-style to the endpoint
  (`https://fsn1.your-objectstorage.com/bucket/key`);
- `PutObject`, and multipart upload (`CreateMultipartUpload`, `UploadPart`
  in parts of 8 MiB, `CompleteMultipartUpload`; `AbortMultipartUpload` when
  an upload fails) for files over 8 MiB;
- `HeadObject` giving the size, `GetObject` with `Range` (an interrupted
  download goes on from where it broke off; the ETag is compared by amber,
  no conditional header is sent), `ListObjectsV2` by prefix, page by page.

Nothing is deleted, copied or written over - the log's segments and the
store's id are written once under names of their own - so versioning,
object lock, `CopyObject` and `DeleteObject` are never needed, and nor are
checksum headers or conditional requests.

Two things are used where a store has them, and amber copes without:

- **"Only if absent"** (`If-None-Match: *`) on uploads that fit one
  request. A store honours it (VersityGW, SeaweedFS), ignores it and writes
  over (rclone's S3 server), or refuses the request. Refused once, amber
  says so - `hetzner: the store refuses uploads sent only if the name is
  free (...); sending them without` - and sends uploads without it from
  then on. Every name is still asked about first either way.
- **ETags.** If a store gives an object one tag on upload and another in
  listings, the first `fsck` of the store reads each such object back once:
  unchanged content keeps its blob and the listed tag is recorded; only
  different content is reported lost. A store with no tags at all is
  checked by size, and `fsck --deep` reads everything.

**Hetzner, as far as it could be checked.** Its documentation could not be
opened from where this was written; what follows comes from search results
quoting it. Hetzner describes the service as S3-compatible with SigV4, and
its list of supported actions marks conditional writes as unsupported on
versioned buckets - which amber copes with as above. Its limits are far from
what amber asks: 750 requests a second per IP and per bucket, 256 parallel
connections per IP, 10 Gbit/s per bucket, parts of up to 5 GB and 10,000 of
them, 50 million objects per bucket; amber keeps at most 16 requests with
data and 16 lookups going at once. When Hetzner throttles it answers 503,
which amber retries. Not documented anywhere found: whether path-style
requests work (a third-party plugin for Hetzner uses them by default) and
what its ETags look like. Both, and everything in the list above, are what
[`tests/s3_probe.rs`](tests/s3_probe.rs) checks against a real endpoint. It
fails only on what amber requires and prints the rest as notes:

```text
AMBER_PROBE_REPO=~/photos AMBER_PROBE_REMOTE=hetzner \
  cargo test --release -p amber-next --test s3_probe -- --ignored --nocapture
```

VersityGW and SeaweedFS pass with no notes; rclone's S3 server passes with
a note that it writes over; a proxy that refuses `If-None-Match` with 400 or
501 passes with a note saying so.

**Slow and unsteady lines.** At most 16 requests carrying data are under
way at once, files and parts together, and a part is read from disk only
once it may be sent - so at most 128 MiB is in flight and in memory. Each
such request may take 10 minutes, which is enough down to an uplink of
about 2 Mbit/s. A download has no time limit; it fails only when nothing
arrives for 60 s, and then goes on by range. A request that fails is tried
again for up to 12 minutes, the pause between tries growing to 30 s, so a
line dropping or a router restarting is waited out; a store that cannot be
reached at all, or that refuses the keys, is reported at once when the
command starts.

An upload cut short by an error aborts its multipart upload. One cut short
by Ctrl-C or a power cut leaves its parts in the store, where Hetzner
counts them as stored data; amber deletes nothing, so a lifecycle rule on
the bucket that aborts incomplete multipart uploads after a few days
(`AbortIncompleteMultipartUpload`) is worth setting.

**The keys to a bucket stay on the machine.** They are read from
`~/.config/amber/remotes.toml` (`$XDG_CONFIG_HOME` is honoured), one section
per repository and remote, and the file is refused unless only its owner can
read it. The repository itself records nothing but `s3://bucket/prefix`: its
log travels to other repositories and into the bucket.

```toml
[504c27958e6f4746b8f251fa20c84f59.offsite]      # repository id . remote name
endpoint = "https://fsn1.your-objectstorage.com"
region = "fsn1"
access_key_id = "..."
secret_access_key = "..."
```

`init` prints the repository's id, and a command that finds no section
prints the one to fill in. There is no fallback: a section has to give all
four values, and the `AWS_*` environment variables are never read - a remote
cannot end up reading, writing or deleting anywhere but where its section
says.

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
`--release`. Time and peak memory, taken before the work described under
[Memory](#memory) and not repeated since - the memory figures of amber-next
are superseded by the table there:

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
second repository in 4.7 s with byte-identical trees. The [soak test](soak/README.md)
has since run both the S3 backend (against VersityGW) and the wire protocol
over real SSH. Neither has been run against a real provider or over a real
network.

Through a proxy holding the line to 1 MB/s in each direction (in front of
`rclone serve s3`): 8 files of 24 MB pushed in 192 s - the full line, never
more than 17 connections, 168 MB peak memory - and pulled into a new
repository in 192 s at 21 MB, byte-identical; 4 files of 24 MB pushed in
131 s with the line cut for 15 s in the middle, then read back intact by
`fsck --deep`. Before this work, 4 files of 40 MB failed over the same
line: every request was held to 30 s in all, and with no cap on parts
across files each part got too little of the line to make it in time.

### Memory

No command keeps a list, set or map with an entry per file. Files, blobs and
log entries are worked through 4,096 at a time; output lines are printed as
they are produced; what has to be remembered across chunks - a store's
listing during `fsck`, what `sync` still has to materialise, which inodes
`assimilate` has already read - goes to a scratch table in the database
instead of the heap. The database itself is held to fixed budgets whatever
its size: 48 MB of block cache, 48 MB of write buffers (a writer that gets
ahead of flushing waits), 256 open files. A store's log is written in
segments of 16,384 entries, which is also the most that is read back at once.

Peak resident memory, tiny files so that nothing but the per-file overhead
shows, before and after this was done:

| command | before, MB at 100k / 300k / 900k files | after |
|---|---|---|
| `status`, everything new | 32 / 56 / - | 23 / 27 / 30 |
| `add` | 76 / 154 / - | 82 / 104 / 169 |
| `status`, nothing changed | 62 / 106 / 237 | 54 / 91 / 108 |
| `sync`, receiving all history | 68 / 152 / 227 | 85 / 118 / 200 |
| `status`, everything missing | 52 / 88 / 230 | 35 / 65 / 69 |
| `missing` | 55 / 134 / 349 | 36 / 64 / 70 |
| `missing --summary` | 42 / 91 / 243 | 34 / 64 / 68 |
| `pull` from a local repository, materialising | 109 / 257 / 487 | 119 / 194 / 207 |
| `push` to a directory store | 136 / 295 / 423 | 118 / 120 / 152 |
| `fsck` of the store | 73 / 178 / 370 | 58 / 87 / 90 |
| `fsck` | 73 / 155 / 310 | 74 / 129 / 130 |
| `pull` from a directory store | 154 / 276 / 458 | 125 / 149 / 190 |
| `rm --hard` of 40,000 files | 82 / 72 / 93 | 43 / 43 / 45 |
| `orphaned` | 127 / 200 / 267 | 81 / 91 / 103 |
| `assimilate`, then materialising | not measured | 120 / 199 / 228 |
| `mv` of a directory of 20,000 files | not measured | 51 / 49 / 49 |

What is left grows from 100k to 300k because the database's budgets are not
yet full at 100k, and then flattens. At 2.7 million files: `status`
everything new 24 MB, `missing` 71 MB, `status` everything missing 84 MB,
`status` nothing changed 120 MB, `add` 196 MB, `sync` receiving all history
231 MB. So it is flat for everything that reads, and close to it for what
writes: `add` and `sync` gain about 30 MB between 900k and 2.7 million
files. About 35 MB of `add`'s figure (measured at 900k) is the allocator
keeping an arena per thread; where the rest of that slope comes from was
not tracked down.

Commands that open two repositories in one process (`sync`, `pull` and
`push` with a `local` remote) carry two databases' budgets. Transfers add
their buffers on top: 8 blobs in flight, 8 MB parts for S3.

The fixed budgets cost time once the database outgrows them. At 300k files
nothing got slower (`add` 10.8 s before, 9.9-11.4 s after; `pull` 16.9 s
before, 17.0-18.2 s after). At 900k `pull` from a local repository went from
74 s to about 125 s and `push` to a directory store from 70 s to 86-92 s,
and at 2.7 million `add` takes 354 s - ten times the 900k figure for three
times the files. The budgets are two constants in `store.rs`.

Still proportional to something, by design: the version vector (one entry
per repository ever seen), `missing --summary` (one counter per directory
down to the requested depth), and the list of a store's log segments (one
entry per 16,384 events).

## A convergence bug this design avoids

`a` adds `f.txt`. `b`, without having synced, adds its own `f.txt` and then
removes it. `c` syncs with `b` then `a`; `d` syncs with `a` then `b`.

With today's amber, `c` ends up believing `f.txt` exists and `d` that it does
not, and syncing `c` with `d` does not repair it: the removal deletes the row,
so when `a`'s older write arrives at `c` there is nothing left to compare it
against. Reproduced with the current binary. Here the tombstone keeps the
removal's stamp
(`repositories_converge_whatever_order_they_hear_things_in`).

## Parity with the current amber

`cargo test -p amber-next --test ported` runs the scripts of the original
integration tests, unchanged, against this binary: 99 cases pass as written,
the two `--prefer-ref-links` cases are skipped on a filesystem without
reflinks (as they are in the original suite), and one case has three
assertions adapted. A case added to `tests/` and not listed in `ported.rs`
fails the build of that test.

The runner translates how remotes are reached, because that is the part
that was redesigned:

| the scripts say | this binary is given |
|---|---|
| `remote add store rclone :local:/path` | `remote add store dir /path` (a bucket is `s3 s3://bucket/prefix`) |
| `remote add x ssh user:pw@host:port/` and a built-in SSH server | `remote add x command "amber-next serve /path"`; real use is `ssh user@host:/path`, which runs the system `ssh` |

What behaves differently on purpose:

- **`fsck <store>` checks a store against its listing** - every blob under
  its name, at its size and, where the store gave one, its ETag - without
  downloading it or needing a local copy. That is the adapted case
  (`rclone_fsck_local_no_files`: a repository holding none of the blobs can
  still check the store). `fsck <store> --deep` reads every object back and
  hashes it, for corruption a listing cannot show: a store that rots an
  object in place without changing its ETag, or a directory store, which
  has no ETags. `fsck` of a repository always reads every blob.
- **`mv` of a directory onto a file that is in the way** leaves that one
  file alone - tracked and on disk under its old name - and moves the rest.
  Today the move is recorded and only the file on disk stays behind.
- **`rm --hard` decides "was this modified?"** from the scan cache where
  size and modification time still match, and reads the file only otherwise.
- `--rclone-transfers` and `--rclone-checkers` are gone with rclone.

## Moving an existing collection over

There is no in-place conversion, and none is needed:

1. **The main repository**: move the old `.amb` away, `init`, `add`. Every
   file is hashed once; nothing is copied.
2. **The bucket**: start an empty one (or a new prefix) and `push`.
3. **Every other copy** - a portable disk, another machine: move the old
   data aside, `init` a new repository next to it, add the main repository
   as a remote and `sync`. Every file is now known and missing. Then

   ```sh
   amber-next assimilate ../unused/old-photos
   ```

   reads through the old copy and takes in whatever the repository is
   missing - by reflink where the filesystem has them (btrfs, XFS, APFS:
   no data is written and no space used), by a verified copy elsewhere -
   and puts the files in place. What it could not find, `pull` fetches.

`assimilate` goes by content only: names and layout of the old copy do not
matter, so it can be pointed at the old tree, at an old `.amb/blobs`, at a
backup, or at all of them at once. It reads a file only if something still
missing has exactly its size, so a tree and an old blob store holding the
same photos are read once, not twice (39,920 files in such a copy: 20,001
read, 2.5 s). The old copy is never written to and can be deleted
afterwards. An interrupted run keeps what it found.

## What is not here

- Conversion of an existing repository or rclone store in place; see
  "Moving an existing collection over" for what replaces it.
- Windows, by decision.
- A run against a real S3 provider, and one at 400 GB. The probe above is
  the first thing to run against Hetzner. The soak test has
  been run at 5 GB against a local S3 server and real SSH; pointing it at
  Hetzner Object Storage is a matter of four settings
  ([`soak/README.md`](soak/README.md)).
- Taking in files that something else put into a bucket. A bucket can be
  read by anything, but only amber adds to it.
- `--transfers` and friends: the degree of parallelism is a constant.
- Resuming inside a large file. An interrupted transfer repeats the blobs
  that were in flight, not the ones that arrived.
- Complete protection against two repositories uploading different content
  under the same new name at the same moment, on a store that ignores or
  refuses "only if absent", or for a file over 8 MB (multipart uploads are
  not sent conditionally). Then one upload can still replace the other; the loser's
  recorded ETag no longer matches, so `fsck` of the store reports its blob
  lost and the next `push` uploads it again beside the winner.
- Compaction and compression of a store's log segments (about 100 bytes per
  event today).
- A full-screen TUI. The progress display is one block per phase: what is
  done and to whom (`sending to hetzner`), a bar over the bytes with the
  files counted beside it, speed, time taken and time left, and a line for
  each file of 1 MB or more in flight (up to 8). The log file gets a line on
  how far the phase has come every 30 seconds.
