#!/usr/bin/env python3
"""Drives amber-next through a full life at a realistic size and checks it.

A photo-like tree is generated with a checksum for every file. From then on
the test never trusts amber's own word: every tree it produces - a second
repository filled from the bucket, the SSH peer, the bucket itself - is
read back and compared with those checksums.

Configured by environment variables (see README.md). Needs only Python's
standard library, the amber-next binary and, for the SSH part, `ssh`.
"""

import hashlib
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor

SIZE = int(float(os.environ.get("SIZE_GB", "100")) * 1024**3)
WORK = os.environ.get("WORK", "/work")
AMBER = os.environ.get("AMBER", "amber-next")
S3_URL = os.environ.get("S3_URL", "")
BUCKET_DIR = os.environ.get("BUCKET_DIR", "")  # the bucket as plain files, if visible
PEER = os.environ.get("PEER", "")  # user@host:/path of a repository reached over ssh
PEER_DIR = os.environ.get("PEER_DIR", "")  # that repository as plain files, if visible
SEED = int(os.environ.get("SEED", "1"))
# The binary reads a bucket's endpoint and keys from a file only; the test
# writes that file - into its own directory, not the user's - from these.
S3 = {key: os.environ.get(f"S3_{key.upper()}", "")
      for key in ("endpoint", "region", "access_key_id", "secret_access_key")}
CONFIG = os.path.join(WORK, "config")
JOBS = os.cpu_count() or 4
MB = 1024 * 1024

results = []  # (step, seconds, bytes moved or None, peak RSS in MB)
failures = []


def log(message):
    print(message, flush=True)


def check(what, ok, detail=""):
    log(f"  {'ok  ' if ok else 'FAIL'} {what}{' - ' + str(detail) if detail and not ok else ''}")
    if not ok:
        failures.append(what)


# ---- data -----------------------------------------------------------------

# (share of files, smallest, largest, how it is named)
KINDS = [
    (0.72, 60_000, 400_000, lambda r, d, n: f"WhatsApp Images/IMG-{d.replace('-', '')}-WA{n:04d}.jpg"),
    (0.25, 1_500_000, 6_000_000, lambda r, d, n: f"Handy/{d[:4]}/{d[:7]}/IMG_{n:04d}.jpg"),
    (0.027, 22_000_000, 30_000_000, lambda r, d, n: f"DSLR/{d} {r.choice(ALBUMS)}/_DSC{n:04d}.ARW"),
    (0.003, 50_000_000, 300_000_000, lambda r, d, n: f"Handy/{d[:4]}/{d[:7]}/VID_{n:04d}.mp4"),
]
ALBUMS = ["Urlaub Grüße", "Geburtstag", "café & crème", "日本 2019", "Wanderung (Tag 2)", "😀 party"]
# Names that are awkward somewhere: for a shell, a bucket, a case-blind disk.
AWKWARD = [
    "Sonstiges/Photo.JPG", "Sonstiges/photo.jpg", "Sonstiges/what?.jpg", "Sonstiges/a:b.jpg",
    "Sonstiges/#hash.jpg", "Sonstiges/-dash.jpg", "Sonstiges/ends with dot.", "Sonstiges/100%.jpg",
    "Sonstiges/ leading space.jpg", "Sonstiges/a+b c.jpg", "Sonstiges/leer.txt",
]


def plan(total, rng):
    """Paths and sizes adding up to about `total` bytes."""
    files, used, n = {}, 0, 0
    for path in AWKWARD:
        files[path] = 0 if path.endswith("leer.txt") else rng.randint(1_000, 200_000)
    while used < total:
        n += 1
        x, acc = rng.random(), 0.0
        for share, low, high, name in KINDS:
            acc += share
            if x <= acc:
                break
        size = min(rng.randint(low, high), max(total - used, 1_000))
        date = f"{rng.randint(2005, 2024)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}"
        path = name(rng, date, n)
        if path not in files:
            files[path] = size
            used += size
    return files


def write_random(job):
    path, size = job
    os.makedirs(os.path.dirname(path), exist_ok=True)
    digest = hashlib.sha256()
    with open(path, "wb") as f:
        left = size
        while left > 0:
            chunk = os.urandom(min(left, 8 * MB))
            digest.update(chunk)
            f.write(chunk)
            left -= len(chunk)
    return digest.hexdigest()


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(8 * MB):
            digest.update(chunk)
    return digest.hexdigest()


def generate(root, files, pool):
    """Writes the files and returns {path: checksum}."""
    jobs = [(os.path.join(root, p), s) for p, s in files.items()]
    return dict(zip(files, pool.map(write_random, jobs, chunksize=16)))


def tree(root, skip=(".amb",)):
    found = []
    for directory, dirs, names in os.walk(root):
        if directory == root:
            dirs[:] = [d for d in dirs if d not in skip]
        found.extend(os.path.relpath(os.path.join(directory, n), root) for n in names)
    return found


def verify_tree(what, root, manifest, pool):
    """The tree at `root` holds exactly the files of `manifest`, bit for bit."""
    paths = tree(root)
    extra, lacking = set(paths) - set(manifest), set(manifest) - set(paths)
    check(f"{what}: the same {len(manifest)} files", not extra and not lacking,
          f"{len(extra)} extra {sorted(extra)[:3]}, {len(lacking)} lacking {sorted(lacking)[:3]}")
    common = sorted(set(paths) & set(manifest))
    sums = pool.map(sha256, [os.path.join(root, p) for p in common], chunksize=16)
    wrong = [p for p, s in zip(common, sums) if s != manifest[p]]
    check(f"{what}: every file has its content", not wrong, wrong[:3])


def bucket_root():
    """Where the objects of S3_URL lie as files."""
    return os.path.join(BUCKET_DIR, *S3_URL.split("/")[3:])


def verify_bucket(what, manifest_sums, pool):
    """Every content ever pushed is in the bucket as a plain, readable object."""
    if not BUCKET_DIR:
        return
    prefix = bucket_root()
    objects = [p for p in tree(prefix) if not p.startswith(".")]
    sums = set(pool.map(sha256, [os.path.join(prefix, p) for p in objects], chunksize=16))
    lacking = manifest_sums - sums
    check(f"{what}: the bucket holds all {len(manifest_sums)} contents as plain objects",
          not lacking, f"{len(lacking)} lacking")
    check(f"{what}: one object per content, none twice", len(objects) == len(sums),
          f"{len(objects)} objects, {len(sums)} contents")
    return objects


# ---- running amber --------------------------------------------------------

def amber(repo, *args, step=None, moved=None, fails=False):
    """Runs the binary in `repo`; returns its output. `fails` says whether it
    is expected to."""
    start = time.time()
    process = subprocess.Popen([AMBER, "-C", repo, *args], stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True, env=ENV)
    output = process.stdout.read()
    _, status, usage = os.wait4(process.pid, 0)
    process.returncode = status
    took = time.time() - start
    last = output.strip().splitlines()[-1] if output.strip() else ""
    log(f"$ amber-next {' '.join(args)}   [{took:.1f}s, {usage.ru_maxrss // 1024} MB]  {last}")
    if (status != 0) != fails:  # noqa: it failed when it should not have, or the reverse
        log(output)
        sys.exit(f"`amber-next {' '.join(args)}` {'succeeded' if fails else 'failed'} - giving up")
    if step:
        results.append((step, took, moved, usage.ru_maxrss // 1024))
    return output


ENV = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")} | {"XDG_CONFIG_HOME": CONFIG}


def init(repo, name):
    """Creates a repository and files the bucket's keys under its id."""
    repo_id = amber(repo, "init", name).strip().rsplit("(", 1)[1].rstrip(")")
    if S3_URL:
        os.makedirs(os.path.join(CONFIG, "amber"), exist_ok=True)
        path = os.path.join(CONFIG, "amber", "remotes.toml")
        with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600), "a") as f:
            f.write(f"[{repo_id}.s3]\n" + "".join(f'{k} = "{v}"\n' for k, v in S3.items()) + "\n")


def ssh(command):
    host, _ = PEER.split(":", 1)
    return subprocess.run(["ssh", host, command], capture_output=True, text=True)


def reachable(url):
    host, _, port = url.split("//", 1)[1].split("/")[0].partition(":")
    try:
        default = 80 if url.startswith("http://") else 443
        socket.create_connection((host, int(port or default)), timeout=2).close()
        return True
    except OSError:
        return False


def wait_for(what, probe, tries=120):
    for _ in range(tries):
        if probe():
            return
        time.sleep(1)
    sys.exit(f"{what} did not come up")


def main():
    rng = random.Random(SEED)
    pool = ProcessPoolExecutor(JOBS)
    a, b = os.path.join(WORK, "a"), os.path.join(WORK, "b")
    for repo in (a, b, CONFIG):
        shutil.rmtree(repo, ignore_errors=True)
        os.makedirs(repo)

    log(f"== generating {SIZE / 1024**3:.1f} GB")
    start = time.time()
    files = plan(SIZE, rng)
    manifest = generate(a, files, pool)
    # Some files exist twice, as they do in every photo collection.
    for i, path in enumerate(rng.sample(sorted(files), max(2, len(files) // 100))):
        copy = f"Backup alt/{i:04d} {os.path.basename(path)}"
        os.makedirs(os.path.join(a, "Backup alt"), exist_ok=True)
        shutil.copyfile(os.path.join(a, path), os.path.join(a, copy))
        manifest[copy], files[copy] = manifest[path], files[path]
    total = sum(files.values())
    log(f"   {len(files)} files, {total / 1024**3:.2f} GB, {len(set(manifest.values()))} distinct, "
        f"in {time.time() - start:.0f}s")
    contents = set(manifest.values())  # every content ever pushed

    log("== add")
    init(a, "a")
    out = amber(a, "add", step="add", moved=total)
    check("add takes every file", f"added {len(files)} files" in out, out[-200:])
    out = amber(a, "status", step="status (unchanged tree)")
    check("status finds the tree as added", f"detected {len(files)} materialised files" in out, out[-200:])
    out = amber(a, "add", step="add (nothing new)")
    check("a second add finds nothing", "added 0 files" in out, out[-200:])
    verify_tree("a after add", a, manifest, pool)

    if S3_URL:
        log(f"== push to {S3_URL}")
        if BUCKET_DIR:
            os.makedirs(BUCKET_DIR, exist_ok=True)  # a directory is a bucket to this server
        wait_for("the S3 server", lambda: reachable(S3["endpoint"]))
        amber(a, "remote", "add", "s3", "s3", S3_URL)
        unique = sum({s: files[p] for p, s in manifest.items()}.values())
        out = amber(a, "push", "s3", step="push to s3", moved=unique)
        check("push sends each content once", f"pushed {len(contents)} blobs" in out, out[-200:])
        out = amber(a, "push", "s3", step="push to s3 (nothing new)")
        check("a second push sends nothing", "pushed 0 blobs" in out, out[-200:])
        out = amber(a, "fsck", "s3", step="fsck s3")
        check("fsck of the bucket finds nothing lost", f"checked {len(contents)} blobs" in out and " 0 lost" in out, out[-200:])
        objects = verify_bucket("after push", contents, pool)
        if objects is not None:
            sums = list(manifest.values())
            plain = [p for p in files if p.startswith("WhatsApp Images/") and sums.count(manifest[p]) == 1][:200]
            check("files sit in the bucket under their own names", all(p in objects for p in plain))

        log("== pull into a fresh repository, interrupted half way")
        init(b, "b")
        amber(b, "remote", "add", "s3", "s3", S3_URL)
        # Roughly a third of the way in - sending took about as long.
        patience = max(0.3, next(t for s, t, _, _ in results if s == "push to s3") / 3)
        process = subprocess.Popen([AMBER, "-C", b, "pull", "s3"], stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL, env=ENV)
        time.sleep(patience)
        interrupted = process.poll() is None
        process.send_signal(signal.SIGKILL)
        process.wait()
        log(f"   killed after {patience:.1f}s ({'mid-transfer' if interrupted else 'it had already finished'})")
        out = amber(b, "pull", "s3", step="pull from s3 (after the kill)")
        check("the resumed pull completes", "pulled" in out, out[-200:])
        out = amber(b, "status", step="status (after pull)")
        check("b: status is clean", f"detected {len(files)} materialised files" in out, out[-200:])
        verify_tree("b after pull", b, manifest, pool)

    if PEER:
        log(f"== push over ssh to {PEER}")
        wait_for("ssh", lambda: ssh("true").returncode == 0)
        amber(a, "remote", "add", "peer", "ssh", PEER)
        unique = sum({s: files[p] for p, s in manifest.items()}.values())
        out = amber(a, "push", "peer", step="push over ssh", moved=unique)
        check("push over ssh sends each content once", f"pushed {len(contents)} blobs" in out, out[-200:])
        peer_path = PEER.split(":", 1)[1]
        done = ssh(f"amber-next -C '{peer_path}' sync")
        check("the peer brings its tree up to date", done.returncode == 0, done.stdout + done.stderr)
        if PEER_DIR:
            verify_tree("peer after push", PEER_DIR, manifest, pool)

    log("== a year passes: files are moved, removed, replaced and added")
    albums = sorted({p.split("/")[1] for p in files if p.startswith("DSLR/")})
    if albums:
        old, new = f"DSLR/{albums[0]}", "DSLR/umbenannt äöü"
        amber(a, "mv", old, new)
        for path in [p for p in manifest if p.startswith(old + "/")]:
            manifest[new + path[len(old):]] = manifest.pop(path)
    candidates = sorted(p for p in manifest if p.startswith("WhatsApp Images/"))
    doomed = rng.sample(candidates, min(20, len(candidates)))
    out = amber(a, "rm", "--hard", *doomed)
    check("rm --hard deletes the files", f"removed {len(doomed)} files ({len(doomed)} on disk)" in out, out[-200:])
    for path in doomed:
        del manifest[path]
    candidates = sorted(p for p in manifest if p.startswith("Handy/") and p.endswith(".jpg"))
    replaced = rng.sample(candidates, min(20, len(candidates)))
    amber(a, "rm", *replaced)
    fresh = {p: rng.randint(1_000_000, 3_000_000) for p in replaced}
    fresh.update({f"Neu 2025/IMG_{n:04d}.jpg": rng.randint(1_000_000, 4_000_000) for n in range(200)})
    for path in replaced:
        os.remove(os.path.join(a, path))
    manifest.update(generate(a, fresh, pool))
    out = amber(a, "add", step=f"add ({len(fresh)} new of many)")
    check("add takes exactly the new files", f"added {len(fresh)} files" in out, out[-200:])
    out = amber(a, "status")
    check("a: status is clean", f"detected {len(manifest)} materialised files" in out, out[-200:])
    contents |= set(manifest.values())

    if S3_URL:
        log("== the changes travel through the bucket")
        out = amber(a, "push", "s3", step=f"push to s3 ({len(fresh)} new)")
        check("push sends only the new contents", f"pushed {len(fresh)} blobs" in out, out[-200:])
        out = amber(b, "pull", "s3", step=f"pull from s3 ({len(fresh)} new)")
        check("pull fetches only the new contents", f"pulled {len(fresh)} blobs" in out, out[-200:])
        verify_tree("b after the changes", b, manifest, pool)
        # Nothing in the bucket was moved, deleted or overwritten by any of it.
        verify_bucket("after the changes", contents, pool)

        if BUCKET_DIR:
            log("== the bucket loses an object")
            lost = next(p for p in sorted(manifest) if p.startswith("Neu 2025/"))
            os.remove(os.path.join(bucket_root(), lost))
            out = amber(a, "fsck", "s3")
            check("fsck notices", " 1 lost" in out, out[-200:])
            out = amber(a, "missing", "s3")
            check("missing names the file", f"missing {lost}" in out, out[-300:])
            out = amber(a, "push", "s3")
            check("push puts it back", "pushed 1 blobs" in out, out[-200:])
            out = amber(a, "fsck", "s3")
            check("fsck is satisfied", " 0 lost" in out, out[-200:])
            verify_bucket("after the repair", contents, pool)

        log("== a repository loses a file and its blob")
        victim = next(p for p in sorted(manifest) if p.startswith("Handy/"))
        # The blob is the file in the store that shares the victim's inode.
        inode = os.stat(os.path.join(b, victim)).st_ino
        blob_path = next((os.path.join(d, n) for d, _, names in os.walk(os.path.join(b, ".amb", "blobs"))
                          for n in names if os.stat(os.path.join(d, n)).st_ino == inode), None)
        if blob_path is None:
            log("   (blobs are not hard links here - skipped)")
        else:
            os.remove(blob_path)
            os.remove(os.path.join(b, victim))
            out = amber(b, "fsck", step="fsck (local, reads everything)",
                        moved=sum(os.path.getsize(os.path.join(b, p)) for p in set(manifest) - {victim}))
            check("fsck reports the blob", "blob missing" in out, out[-300:])
            out = amber(b, "missing")
            check("missing names the file and where it still is", f"missing {victim} (exists in: " in out, out[-300:])
            out = amber(b, "pull", "s3")
            check("pull fetches it again", "pulled 1 blobs" in out, out[-200:])
            verify_tree("b after the repair", b, manifest, pool)

    if PEER:
        log("== the changes travel over ssh")
        out = amber(a, "push", "peer", step=f"push over ssh ({len(fresh)} new)")
        check("push over ssh sends only the new contents", f"pushed {len(fresh)} blobs" in out, out[-200:])
        done = ssh(f"amber-next -C '{PEER.split(':', 1)[1]}' sync")
        check("the peer brings its tree up to date", done.returncode == 0, done.stdout + done.stderr)
        if PEER_DIR:
            verify_tree("peer after the changes", PEER_DIR, manifest, pool)

    log("== nothing to do")
    amber(a, "status", step="status (end)")
    if S3_URL:
        amber(a, "sync", "s3", step="sync s3 (nothing new)")
    out = amber(a, "orphaned", step="orphaned")
    orphans = len(contents - set(manifest.values()))
    check("the contents no file refers to any more are orphaned, nothing else",
          f"{orphans} orphaned blobs" in out, out[-200:])

    log("\n{:<34} {:>9} {:>10} {:>9}".format("step", "seconds", "MB/s", "peak MB"))
    for step, took, moved, rss in results:
        rate = f"{moved / MB / took:.0f}" if moved and took > 0 else ""
        log(f"{step:<34} {took:>9.1f} {rate:>10} {rss:>9}")
    if failures:
        log(f"\n{len(failures)} CHECKS FAILED:")
        for failure in failures:
            log(f"  {failure}")
        sys.exit(1)
    log(f"\nall checks passed ({len(files)} files, {total / 1024**3:.2f} GB)")


if __name__ == "__main__":
    main()
