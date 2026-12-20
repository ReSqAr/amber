//! What can be done to a repository on its own: moving and removing files,
//! and checking that the blob store holds what the records say.

use crate::model::{BlobId, Event, RelPath};
use crate::remote::under;
use crate::repo::{Repo, display, hash_file, parallel};
use crate::ui::Unit;
use anyhow::{Result, bail};
use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind;
use std::sync::Mutex;

/// The tracked files that are `path` or lie under it.
fn tracked(repo: &Repo, path: &[u8]) -> Result<Vec<(RelPath, BlobId)>> {
    let mut found = Vec::new();
    for file in repo.store.files(path) {
        let (p, state) = file?;
        if !p.starts_with(path) {
            break;
        }
        if let Some(blob) = state.blob
            && under(&p, path)
        {
            found.push((p, blob));
        }
    }
    Ok(found)
}

/// Stops tracking the files at or under `paths`. With `hard`, deletes them
/// from the tree as well; without, they stay as untracked files.
pub fn rm(repo: &Repo, paths: &[RelPath], hard: bool) -> Result<u64> {
    let mut events = Vec::new();
    let mut gone = Vec::new();
    for prefix in paths {
        let files = tracked(repo, prefix)?;
        if files.is_empty() {
            bail!("{} is not part of the repository", display(prefix));
        }
        for (path, _) in files {
            if hard {
                match fs::remove_file(repo.abs(&path)) {
                    Err(e) if e.kind() != ErrorKind::NotFound => return Err(e.into()),
                    _ => {}
                }
            }
            repo.ui.log(|| format!("removed {}", display(&path)));
            events.push(Event::File {
                path: path.clone(),
                blob: None,
            });
            gone.push(path);
        }
    }
    let count = events.len() as u64;
    repo.store.append(events, &[])?;
    // Forgetting what was there is what makes a file left on disk the
    // user's own again, rather than a leftover to clean up.
    repo.store.forget_seen(&gone)?;
    Ok(count)
}

/// Moves a tracked file, or every tracked file under a directory.
pub fn mv(repo: &Repo, source: &[u8], destination: &[u8]) -> Result<u64> {
    let files = tracked(repo, source)?;
    if files.is_empty() {
        bail!("source {} does not exist", display(source));
    }
    let moves: Vec<(RelPath, RelPath, BlobId)> = files
        .into_iter()
        .map(|(from, blob)| {
            let to = [destination, &from[source.len()..]].concat();
            (from, to, blob)
        })
        .collect();

    let targets: Vec<&[u8]> = moves.iter().map(|(_, to, _)| to.as_slice()).collect();
    for (target, state) in targets.iter().zip(repo.store.get_files(&targets)?) {
        if state.is_some_and(|s| s.blob.is_some()) || repo.abs(target).exists() {
            bail!("destination {} does already exist", display(target));
        }
    }

    let sources: Vec<&[u8]> = moves.iter().map(|(from, _, _)| from.as_slice()).collect();
    let seen = repo.store.get_seen(&sources)?;
    let mut events = Vec::new();
    let mut carried = Vec::new();
    let mut left = Vec::new();
    for ((from, to, blob), seen) in moves.iter().zip(seen) {
        let target = repo.abs(to);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        match fs::rename(repo.abs(from), &target) {
            // A rename keeps the modification time, so what was known about
            // the file is still true of it at its new place.
            Ok(()) => carried.extend(seen.map(|s| (to.clone(), s))),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        repo.ui
            .log(|| format!("moved {} to {}", display(from), display(to)));
        events.push(Event::File {
            path: from.clone(),
            blob: None,
        });
        events.push(Event::File {
            path: to.clone(),
            blob: Some(*blob),
        });
        left.push(from.clone());
    }
    repo.store.append(events, &carried)?;
    repo.store.forget_seen(&left)?;
    Ok(moves.len() as u64)
}

/// Blobs held here that no current file refers to.
pub fn orphaned(repo: &Repo) -> Result<Vec<(BlobId, u64)>> {
    let mut current = HashSet::new();
    for file in repo.store.files(b"") {
        current.extend(file?.1.blob);
    }
    Ok(repo
        .store
        .blobs_of(&repo.id())?
        .into_iter()
        .filter(|(blob, _)| !current.contains(blob))
        .map(|(blob, state)| (blob, state.size))
        .collect())
}

/// Reads every blob in the store and checks it against its name. A blob
/// that is gone or no longer what it claims is recorded as not held - so it
/// shows up as missing and can be fetched again - and what is left of it is
/// moved to quarantine. Returns (checked, lost).
pub fn fsck(repo: &Repo) -> Result<(u64, u64)> {
    let blobs = repo.store.blobs_of(&repo.id())?;
    repo.ui.phase("checking", Unit::Bytes);
    repo.ui.grow(blobs.iter().map(|(_, s)| s.size).sum());

    let lost = Mutex::new(Vec::new());
    parallel(num_cpus::get(), &blobs, |(blob, state)| {
        let sound = match hash_file(&repo.blob_path(blob)) {
            Ok((actual, _)) => actual == *blob,
            Err(_) => false,
        };
        if !sound {
            repo.ui.log(|| format!("blob {blob} is lost"));
            repo.blobs.quarantine(blob)?;
            lost.lock().expect("lost").push(Event::Blob {
                repo: repo.id(),
                blob: *blob,
                size: state.size,
                present: false,
                at: None,
            });
        }
        repo.ui.inc(state.size);
        Ok(())
    })?;
    repo.ui.done();

    let lost = lost.into_inner().expect("lost");
    let count = lost.len() as u64;
    repo.store.append(lost, &[])?;
    Ok((blobs.len() as u64, count))
}
