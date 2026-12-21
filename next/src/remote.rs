//! Other repositories, and what is done with them.
//!
//! A remote is two things: a log to exchange entries with, and a place blobs
//! can be sent to and fetched from. [`Remote`] is exactly that, and it is the
//! only abstraction here - a repository on this machine implements it by
//! being called directly, one elsewhere by speaking [`crate::wire`], and a
//! bucket by being read and written as plain objects.

use crate::bucket::Bucket;
use crate::model::{BlobId, Entry, Event, Info, RelPath, RepoId, VersionVector};
use crate::repo::{Repo, display, parallel};
use crate::scan::{Mode, State, scan};
use crate::store::CHUNK;
use crate::ui::Unit;
use anyhow::Result;
use serde::{Deserialize, Serialize};

/// How many blobs are in flight at once.
pub const TRANSFERS: usize = 8;

/// A blob to transfer, and a file it belongs to - a store names it after one.
#[derive(Clone, Debug)]
pub struct Wanted {
    pub blob: BlobId,
    pub size: u64,
    pub path: RelPath,
}

pub trait Remote {
    fn info(&mut self) -> Result<Info>;
    fn version_vector(&mut self) -> Result<VersionVector>;
    /// Every entry the remote holds that a repository at `theirs` lacks.
    fn events_since(
        &mut self,
        theirs: &VersionVector,
        sink: &mut dyn FnMut(Vec<Entry>) -> Result<()>,
    ) -> Result<()>;
    /// Hands entries to the remote. It may still be taking them in when this
    /// returns; [`Remote::settle`] waits for it.
    fn apply(&mut self, entries: Vec<Entry>) -> Result<()>;
    /// Waits until everything handed over so far has been taken in, and
    /// reports what went wrong with any of it.
    fn settle(&mut self) -> Result<()>;
    /// Copies blobs `from` holds to the remote, and has them recorded as
    /// held there.
    fn send_blobs(&mut self, from: &Repo, blobs: &[Wanted]) -> Result<()>;
    /// Copies blobs the remote holds `into` a repository. Recording them is
    /// left to the caller.
    fn fetch_blobs(&mut self, into: &Repo, blobs: &[Wanted]) -> Result<()>;
    /// Checks that the remote still holds what it is recorded as holding,
    /// and records what it has lost. A repository reads every blob it has;
    /// a store is taken at its listing unless `deep`, which reads every
    /// object. Returns (checked, lost).
    fn verify(&mut self, local: &Repo, deep: bool) -> Result<(u64, u64)>;
}

/// How to reach a remote.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Spec {
    /// A repository at a path on this machine.
    Local(String),
    /// A command whose stdin and stdout speak the wire protocol - typically
    /// `ssh host amber-next serve /path`.
    Command(String),
    /// A plain directory that holds a store - a disk, a mounted share.
    Dir(String),
    /// A bucket holding a store: `s3://bucket/prefix`.
    S3(String),
}

/// Connects to a remote of the repository `local`. `name` is what the
/// remote is called there: the keys to a bucket are filed under it, and a
/// store takes it as its own name if this is the first anyone hears of it.
pub fn connect(spec: &Spec, name: &str, local: &RepoId) -> Result<Box<dyn Remote>> {
    match spec {
        Spec::Local(path) => Ok(Box::new(Repo::open(path.as_ref())?)),
        Spec::Command(command) => Ok(Box::new(crate::wire::Client::spawn(command)?)),
        Spec::Dir(path) => {
            let objects = crate::objects::Dir::new(path.as_ref())?;
            Ok(Box::new(Bucket::open(Box::new(objects), name)?))
        }
        Spec::S3(url) => {
            let settings = crate::credentials::lookup(local, name)?;
            let objects = crate::objects::S3::new(url, &settings)?;
            Ok(Box::new(Bucket::open(Box::new(objects), name)?))
        }
    }
}

pub(crate) fn present(repo: RepoId, blobs: &[Wanted]) -> Vec<Event> {
    blobs
        .iter()
        .map(|w| Event::Blob {
            repo,
            blob: w.blob,
            size: w.size,
            present: true,
            at: None,
        })
        .collect()
}

impl Remote for Repo {
    fn info(&mut self) -> Result<Info> {
        Repo::info(self)
    }

    fn version_vector(&mut self) -> Result<VersionVector> {
        Ok(self.store.version_vector())
    }

    fn events_since(
        &mut self,
        theirs: &VersionVector,
        sink: &mut dyn FnMut(Vec<Entry>) -> Result<()>,
    ) -> Result<()> {
        self.store.events_since(theirs, sink)
    }

    fn apply(&mut self, entries: Vec<Entry>) -> Result<()> {
        self.store.apply(&entries).map(|_| ())
    }

    fn settle(&mut self) -> Result<()> {
        Ok(())
    }

    fn send_blobs(&mut self, from: &Repo, blobs: &[Wanted]) -> Result<()> {
        parallel(TRANSFERS, blobs, |w| {
            let _named = from.ui.named(w.size, || display(&w.path).to_string());
            self.blobs
                .ingest_path(&w.blob, w.size, &from.blob_path(&w.blob))?;
            from.ui.inc(w.size);
            Ok(())
        })?;
        self.store.append(present(self.id(), blobs), &[])
    }

    fn fetch_blobs(&mut self, into: &Repo, blobs: &[Wanted]) -> Result<()> {
        parallel(TRANSFERS, blobs, |w| {
            let _named = into.ui.named(w.size, || display(&w.path).to_string());
            into.blobs
                .ingest_path(&w.blob, w.size, &self.blob_path(&w.blob))?;
            into.ui.inc(w.size);
            Ok(())
        })
    }

    fn verify(&mut self, _local: &Repo, _deep: bool) -> Result<(u64, u64)> {
        crate::ops::fsck(self)
    }
}

/// Brings both logs to the same entries. Afterwards the two repositories
/// agree on every file and on who holds what.
pub fn sync(local: &Repo, remote: &mut dyn Remote) -> Result<()> {
    let theirs = remote.version_vector()?;
    let ours = local.store.version_vector();
    let (mut sent, mut received) = (0, 0);
    local.store.events_since(&theirs, &mut |entries| {
        sent += entries.len();
        remote.apply(entries)
    })?;
    remote.settle()?;
    remote.events_since(&ours, &mut |entries| {
        received += local.store.apply(&entries)?;
        Ok(())
    })?;
    local
        .ui
        .log(|| format!("sync: sent {sent} entries, received {received}"));
    Ok(())
}

/// Whether `path` is `prefix` or lies under it.
pub(crate) fn under(path: &[u8], prefix: &[u8]) -> bool {
    prefix.is_empty()
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest[0] == b'/' || prefix.ends_with(b"/"))
}

/// The blobs of current files under `paths` which `source` holds and
/// `destination` lacks, each once, a chunk at a time.
fn transferable(
    local: &Repo,
    source: &RepoId,
    destination: &RepoId,
    paths: &[RelPath],
    each: &mut dyn FnMut(&[Wanted]) -> Result<()>,
) -> Result<u64> {
    let all = [RelPath::new()];
    let paths = if paths.is_empty() { &all[..] } else { paths };
    // A blob several files share goes with one of them: the first of its
    // files that is selected at all, at the first selection that covers it.
    // That is decided per file from the records, so nothing has to be kept
    // about the blobs that went before.
    let covering = |path: &[u8]| paths.iter().position(|prefix| under(path, prefix));
    let leads = |blob: &BlobId, path: &[u8], selection: usize| -> Result<bool> {
        for sharing in local.store.refs(blob) {
            let sharing = sharing?;
            if let Some(first) = covering(&sharing) {
                return Ok(sharing == path && first == selection);
            }
        }
        Ok(false)
    };

    let mut count = 0;
    let mut pending: Vec<(BlobId, RelPath, usize)> = Vec::new();
    let mut flush = |pending: &mut Vec<(BlobId, RelPath, usize)>| -> Result<()> {
        let blobs: Vec<BlobId> = pending.iter().map(|(b, _, _)| *b).collect();
        let at_source = local.store.held(source, &blobs)?;
        let at_destination = local.store.held(destination, &blobs)?;
        let mut chunk = Vec::new();
        for (((blob, path, selection), src), dst) in
            pending.drain(..).zip(at_source).zip(at_destination)
        {
            if let (Some(size), None) = (src, dst)
                && leads(&blob, &path, selection)?
            {
                chunk.push(Wanted { blob, size, path });
            }
        }
        count += chunk.len() as u64;
        if chunk.is_empty() {
            return Ok(());
        }
        local
            .ui
            .grow(chunk.len() as u64, chunk.iter().map(|w| w.size).sum());
        for w in &chunk {
            local
                .ui
                .log(|| format!("transfer {} {}", w.blob, display(&w.path)));
        }
        each(&chunk)
    };

    for (selection, prefix) in paths.iter().enumerate() {
        for file in local.store.files(prefix) {
            let (path, state) = file?;
            if !path.starts_with(prefix) {
                break;
            }
            if let Some(blob) = state.blob
                && under(&path, prefix)
            {
                pending.push((blob, path, selection));
                if pending.len() >= CHUNK {
                    flush(&mut pending)?;
                }
            }
        }
    }
    flush(&mut pending)?;
    Ok(count)
}

/// Sends the remote every blob it lacks. Returns how many.
pub fn push(local: &Repo, remote: &mut dyn Remote, paths: &[RelPath]) -> Result<u64> {
    sync(local, remote)?;
    let there = remote.info()?;
    local
        .ui
        .phase(&format!("sending to {}", there.name), Unit::Bytes);
    let there = there.id;
    let count = transferable(local, &local.id(), &there, paths, &mut |blobs| {
        remote.send_blobs(local, blobs)
    })?;
    remote.settle()?;
    local.ui.done();
    sync(local, remote)?;
    Ok(count)
}

/// Fetches every blob the remote has and this repository lacks, then puts
/// the files in place. Returns how many blobs.
pub fn pull(local: &Repo, remote: &mut dyn Remote, paths: &[RelPath]) -> Result<u64> {
    sync(local, remote)?;
    let there = remote.info()?;
    local
        .ui
        .phase(&format!("fetching from {}", there.name), Unit::Bytes);
    let there = there.id;
    let count = transferable(local, &there, &local.id(), paths, &mut |blobs| {
        remote.fetch_blobs(local, blobs)?;
        local.store.append(present(local.id(), blobs), &[])
    })?;
    local.ui.done();
    sync(local, remote)?;
    materialise(local)?;
    Ok(count)
}

/// Makes the tree show what the repository records, wherever that loses
/// nothing: missing files appear, outdated ones are replaced or removed.
/// Files the user changed are left alone. Returns how many files changed.
pub fn materialise(repo: &Repo) -> Result<u64> {
    let me = repo.id();
    // What there is to do is noted in the database's working space while
    // the tree is looked through, and done afterwards.
    let note = |path: &[u8], target: Option<BlobId>| {
        let target = target.map(|blob| blob.0.to_vec()).unwrap_or_default();
        ([b"m", path].concat(), target)
    };
    repo.store.scratch_clear()?;
    let mut notes = Vec::new();
    let mut wanted = 0u64;
    repo.ui.phase("looking through the tree", Unit::Bytes);
    scan(repo, Mode::Status, &mut |item| {
        match (item.state, item.target) {
            (State::Missing { available: true }, target) | (State::Outdated, target) => {
                wanted += 1;
                notes.push(note(&item.path, target));
                if notes.len() >= CHUNK {
                    repo.store.scratch_put(&std::mem::take(&mut notes))?;
                }
            }
            _ => {}
        }
        Ok(())
    })?;
    repo.store.scratch_put(&notes)?;
    drop(notes);

    repo.ui.phase("putting files in place", Unit::Files);
    repo.ui.grow(wanted, 0);
    let mut changed = 0;
    repo.store.scratch_scan(b"m", &mut |chunk| {
        let chunk: Vec<(RelPath, Option<BlobId>)> = chunk
            .into_iter()
            .map(|(path, target)| (path, target[..].try_into().ok().map(BlobId)))
            .collect();
        let targets: Vec<BlobId> = chunk.iter().filter_map(|(_, t)| *t).collect();
        let mut held = repo.store.held(&me, &targets)?.into_iter();
        let mut placed = Vec::new();
        let mut removed = Vec::new();
        for (path, target) in &chunk {
            match target {
                Some(blob) if held.next().flatten().is_some() => {
                    placed.push((path.clone(), repo.materialise(blob, path)?));
                    repo.ui.log(|| format!("materialised {}", display(path)));
                }
                // The new version is not here yet; the old one stays.
                Some(_) => {}
                None => {
                    std::fs::remove_file(repo.abs(path))?;
                    removed.push(path.clone());
                    repo.ui.log(|| format!("removed {}", display(path)));
                }
            }
            repo.ui.file();
        }
        changed += (placed.len() + removed.len()) as u64;
        repo.store.put_seen(&placed)?;
        repo.store.forget_seen(&removed)
    })?;
    repo.store.scratch_clear()?;
    repo.ui.done();
    Ok(changed)
}
