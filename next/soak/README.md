# Soak test

One command runs amber-next through a full life at a realistic size, against
a local S3 server and a second machine reached over SSH:

```sh
docker compose -f next/soak/docker-compose.yml up --build \
    --abort-on-container-exit --exit-code-from driver
docker compose -f next/soak/docker-compose.yml down -v     # frees the disk
```

`SIZE_GB=20 docker compose ...` changes the size; the default is 100. The
run needs about **four times** that on disk (the tree, the bucket, the SSH
peer, a second repository). The exit code is 0 only if every check passed.

## What runs

Three containers: `s3` (VersityGW, an S3 server that keeps each object as a
plain file), `peer` (sshd and an empty repository) and `driver`, which runs
[`soak.py`](soak.py):

1. Generates a photo-like tree - mostly small messenger pictures, phone
   photos, some 25 MB raw files, a few videos up to 300 MB, 1% duplicates,
   album names with umlauts, CJK and emoji, and a dozen names that are
   awkward for a shell, a bucket or a case-blind disk - and records a SHA-256
   for every file.
2. `add`, `status`, `add` again.
3. `push` to the bucket; `fsck` of the bucket.
4. `pull` into a fresh repository, **killed with SIGKILL** a third of the way
   in, then run again.
5. `push` over SSH to the peer; the peer runs `sync`.
6. A directory is moved, 20 files are removed, 20 replaced, 200 added; the
   changes are pushed to the bucket and the peer and pulled by the second
   repository.
7. An object is deleted from the bucket: `fsck` and `missing` have to notice
   and `push` has to put it back.
8. A file and its blob are deleted from a repository: `fsck` and `missing`
   have to notice and `pull` has to fetch it again.
9. `status`, `sync`, `orphaned` on the finished repository.

## What is checked

amber's own word is not taken for anything. After each step the trees it
produced are read back in full and compared with the checksums from step 1:
the second repository, the peer's tree (through a read-only mount of its
volume), and the bucket itself (through a mount of the S3 server's data
directory) - which also shows that the bucket is readable with no amber
involved, holds each content exactly once, and that nothing in it is ever
moved or overwritten. Beyond that, each command's summary has to report
exactly the expected number of files or blobs.

The run ends with a table of wall time, throughput and peak memory per step.

## Knobs

| variable | default | |
|---|---|---|
| `SIZE_GB` | `100` | how much data to generate |
| `SEED` | `1` | the file names and sizes are drawn from this |
| `S3_URL` | `s3://amber/photos` | bucket and prefix; empty skips the S3 part |
| `BUCKET_DIR` | set | the bucket as a directory, for the independent check; empty skips it |
| `PEER` | `root@peer:/data/peer` | repository to push to over SSH; empty skips it |
| `PEER_DIR` | set | that repository as a directory, for the independent check |
| `S3_ENDPOINT`, `S3_REGION`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | local server | written by the test into the credentials file `amber-next` reads |

The script needs only Python 3, `amber-next` and `ssh`, so it also runs
outside Docker: `SIZE_GB=1 WORK=/tmp/soak PEER= S3_URL=... S3_ENDPOINT=... ./soak.py`.

## Against a real bucket

To aim the same run at Hetzner Object Storage (or any S3-compatible
service), create a bucket and credentials there and override the endpoint.
The independent look into the bucket is not possible then, so `BUCKET_DIR`
is emptied; everything else is checked as before.

```sh
export S3_ACCESS_KEY_ID=... S3_SECRET_ACCESS_KEY=...
docker compose -f next/soak/docker-compose.yml run --rm --no-deps \
    -e SIZE_GB=5 -e PEER= -e BUCKET_DIR= \
    -e S3_URL=s3://my-bucket/soak-test \
    -e S3_ENDPOINT=https://fsn1.your-objectstorage.com -e S3_REGION=fsn1 \
    -e S3_ACCESS_KEY_ID -e S3_SECRET_ACCESS_KEY \
    driver
```

(`fsn1`, `nbg1` or `hel1`, wherever the bucket lives.) This has not been
run: it needs an account. `amber-next` itself never reads these variables,
nor `AWS_*`: the test writes them into a `remotes.toml` of its own, in the
form a real repository's `~/.config/amber/remotes.toml` has (see the main
README).

## Result of the run made while writing this

5 GB (the machine had 31 GB free), 2,355 files, 4 cores, everything on one
disk and over loopback - so the rates show that nothing is slow, not what a
1 Gbit line will carry. All 44 checks passed; the pull was killed
mid-transfer after 3.3 s.

| step | seconds | MB/s | peak memory |
|---|---:|---:|---:|
| add | 0.5 | | 27 MB |
| push to S3 | 9.9 | 517 | 449 MB |
| pull from S3, after the kill | 8.1 | | 53 MB |
| push over SSH | 12.6 | 407 | 21 MB |
| push to S3, 220 new files | 1.1 | | 169 MB |
| pull from S3, 220 new files | 0.7 | | 38 MB |
| fsck, local (reads everything) | 1.2 | | 23 MB |
| status / sync / push with nothing to do | 0.1 | | 22 MB |

Memory during an S3 upload is bounded by the transfer settings, not by the
size of the data: sixteen files at a time, each with up to four 8 MB parts
in flight.
