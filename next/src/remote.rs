//! Other repositories, and what is done with them.
//!
//! A remote is two things: a log to exchange entries with, and a place blobs
//! can be sent to and fetched from. [`Remote`] is exactly that, and it is the
//! only abstraction here - a repository on this machine implements it by
//! being called directly, one elsewhere by speaking [`crate::wire`].

use crate::bucket::Bucket;
use crate::model::{BlobId, Entry, Event, Info, RelPath, VersionVector};
use crate::repo::Repo;
use crate::scan::{Mode, State, scan};
use crate::store::CHUNK;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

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
    /// Copies blobs `from` holds to the remote, which records having them.
    fn send_blobs(&mut self, from: &Repo, blobs: &[(BlobId, u64)]) -> Result<()>;
    /// Copies blobs the remote holds `into` a repository. Recording them is
    /// left to the caller.
    fn fetch_blobs(&mut self, into: &Repo, blobs: &[(BlobId, u64)]) -> Result<()>;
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

pub fn connect(spec: &Spec) -> Result<Box<dyn Remote>> {
    match spec {
        Spec::Local(path) => Ok(Box::new(Repo::open(path.as_ref())?)),
        Spec::Command(command) => Ok(Box::new(crate::wire::Client::spawn(command)?)),
        Spec::Dir(path) => {
            let objects = crate::objects::Dir::new(path.as_ref())?;
            Ok(Box::new(Bucket::open(Box::new(objects), path)?))
        }
        Spec::S3(url) => {
            let objects = crate::objects::S3::new(url)?;
            Ok(Box::new(Bucket::open(Box::new(objects), url)?))
        }
    }
}

fn present(repo: &Repo, blobs: &[(BlobId, u64)]) -> Vec<Event> {
    blobs
        .iter()
        .map(|(blob, size)| Event::Blob {
            repo: repo.id(),
            blob: *blob,
            size: *size,
            present: true,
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

    fn send_blobs(&mut self, from: &Repo, blobs: &[(BlobId, u64)]) -> Result<()> {
        for (blob, size) in blobs {
            self.ingest_path(blob, *size, &from.blob_path(blob))?;
        }
        self.store.append(present(self, blobs), &[])
    }

    fn fetch_blobs(&mut self, into: &Repo, blobs: &[(BlobId, u64)]) -> Result<()> {
        for (blob, size) in blobs {
            into.ingest_path(blob, *size, &self.blob_path(blob))?;
        }
        Ok(())
    }
}

/// Brings both logs to the same entries. Afterwards the two repositories
/// agree on every file and on who holds what.
pub fn sync(local: &Repo, remote: &mut dyn Remote) -> Result<()> {
    let theirs = remote.version_vector()?;
    let ours = local.store.version_vector();
    local
        .store
        .events_since(&theirs, &mut |entries| remote.apply(entries))?;
    remote.settle()?;
    remote.events_since(&ours, &mut |entries| {
        local.store.apply(&entries).map(|_| ())
    })
}

/// Blobs and their sizes.
type Blobs = [(BlobId, u64)];

/// Whether `path` is `prefix` or lies under it.
fn under(path: &[u8], prefix: &[u8]) -> bool {
    prefix.is_empty()
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest[0] == b'/' || prefix.ends_with(b"/"))
}

/// The blobs of current files under `paths` which `source` holds and
/// `destination` lacks, each once, a chunk at a time.
fn transferable(
    local: &Repo,
    source: &crate::model::RepoId,
    destination: &crate::model::RepoId,
    paths: &[RelPath],
    each: &mut dyn FnMut(&Blobs) -> Result<()>,
) -> Result<u64> {
    let all = [RelPath::new()];
    let paths = if paths.is_empty() { &all[..] } else { paths };

    let mut offered: HashSet<BlobId> = HashSet::new();
    let mut count = 0;
    let mut pending: Vec<BlobId> = Vec::new();
    let mut flush = |pending: &mut Vec<BlobId>| -> Result<()> {
        let at_source = local.store.held(source, pending)?;
        let at_destination = local.store.held(destination, pending)?;
        let chunk: Vec<(BlobId, u64)> = pending
            .drain(..)
            .zip(at_source)
            .zip(at_destination)
            .filter_map(|((blob, src), dst)| match (src, dst) {
                (Some(size), None) => Some((blob, size)),
                _ => None,
            })
            .collect();
        count += chunk.len() as u64;
        if chunk.is_empty() {
            Ok(())
        } else {
            each(&chunk)
        }
    };

    for prefix in paths {
        for file in local.store.files(prefix) {
            let (path, state) = file?;
            if !path.starts_with(prefix) {
                break;
            }
            if let Some(blob) = state.blob
                && under(&path, prefix)
                && offered.insert(blob)
            {
                pending.push(blob);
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
    let there = remote.info()?.id;
    let count = transferable(local, &local.id(), &there, paths, &mut |blobs| {
        remote.send_blobs(local, blobs)
    })?;
    remote.settle()?;
    sync(local, remote)?;
    Ok(count)
}

/// Fetches every blob the remote has and this repository lacks, then puts
/// the files in place. Returns how many blobs.
pub fn pull(local: &Repo, remote: &mut dyn Remote, paths: &[RelPath]) -> Result<u64> {
    sync(local, remote)?;
    let there = remote.info()?.id;
    let count = transferable(local, &there, &local.id(), paths, &mut |blobs| {
        remote.fetch_blobs(local, blobs)?;
        local.store.append(present(local, blobs), &[])
    })?;
    sync(local, remote)?;
    materialise(local)?;
    Ok(count)
}

/// Makes the tree show what the repository records, wherever that loses
/// nothing: missing files appear, outdated ones are replaced or removed.
/// Files the user changed are left alone. Returns how many files changed.
pub fn materialise(repo: &Repo) -> Result<u64> {
    let me = repo.id();
    let mut placed = Vec::new();
    let mut removed = Vec::new();
    let mut outdated = Vec::new();
    scan(repo, Mode::Status, &mut |item| {
        match (item.state, item.target) {
            (State::Missing { available: true }, Some(blob)) => {
                placed.push((item.path.clone(), repo.materialise(&blob, &item.path)?));
            }
            (State::Outdated, target) => outdated.push((item.path, target)),
            _ => {}
        }
        Ok(())
    })?;

    for chunk in outdated.chunks(CHUNK) {
        let targets: Vec<BlobId> = chunk.iter().filter_map(|(_, t)| *t).collect();
        let mut held = repo.store.held(&me, &targets)?.into_iter();
        for (path, target) in chunk {
            match target {
                Some(blob) if held.next().flatten().is_some() => {
                    placed.push((path.clone(), repo.materialise(blob, path)?));
                }
                // The new version is not here yet; the old one stays.
                Some(_) => {}
                None => {
                    std::fs::remove_file(repo.abs(path))?;
                    removed.push(path.clone());
                }
            }
        }
    }

    repo.store.put_seen(&placed)?;
    repo.store.forget_seen(&removed)?;
    Ok((placed.len() + removed.len()) as u64)
}
