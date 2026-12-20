//! What can be done to a repository on its own: moving and removing files,
//! and checking that the blob store holds what the records say.

use crate::model::{BlobId, Event, RelPath, Seen, VersionVector};
use crate::remote::under;
use crate::repo::{Repo, display, hash_file, parallel, stat};
use crate::store::CHUNK;
use crate::ui::Unit;
use anyhow::Context;
use anyhow::{Result, bail};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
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

/// A path the user named. `dir` if it can only mean a directory - it was
/// written with a trailing slash.
#[derive(Clone, Debug)]
pub struct Selector {
    pub path: RelPath,
    pub dir: bool,
}

impl Selector {
    fn prefix(&self) -> RelPath {
        let mut prefix = self.path.clone();
        if self.dir && !prefix.is_empty() {
            prefix.push(b'/');
        }
        prefix
    }
}

/// What a command did, as lines to show, and whether any of it went wrong.
#[derive(Default)]
pub struct Report {
    pub lines: Vec<String>,
    pub failed: bool,
}

/// Whether the file at `path` still holds `blob`, as far as can be told
/// without reading it; reads it if not.
fn holds(repo: &Repo, path: &[u8], blob: &BlobId, seen: Option<Seen>) -> Result<bool> {
    let abs = repo.abs(path);
    let (size, mtime_ns) = stat(&fs::symlink_metadata(&abs)?);
    match seen {
        Some(s) if s.size == size && s.mtime_ns == mtime_ns => Ok(s.blob == *blob),
        _ => Ok(hash_file(&abs)?.0 == *blob),
    }
}

/// Stops tracking the files at or under `selectors`. Without `hard` they
/// stay on disk as the user's own files. With it they are deleted - unless
/// a file no longer holds what the repository recorded, which is kept.
/// Nothing is done if any selector matches nothing.
pub fn rm(repo: &Repo, selectors: &[Selector], hard: bool) -> Result<Report> {
    let mut report = Report::default();
    let mut files: Vec<(RelPath, BlobId)> = Vec::new();
    for selector in selectors {
        let found = tracked(repo, &selector.prefix())?;
        if found.is_empty() {
            report.failed = true;
            let path = display(&selector.path);
            report.lines.push(format!("no files match selector {path}"));
        }
        files.extend(found);
    }
    if report.failed {
        return Ok(report);
    }
    files.sort();
    files.dedup();

    let paths: Vec<&[u8]> = files.iter().map(|(p, _)| p.as_slice()).collect();
    let seen = repo.store.get_seen(&paths)?;
    let mut on_disk = 0u64;
    for ((path, blob), seen) in files.iter().zip(seen) {
        let abs = repo.abs(path);
        let shown = display(path);
        let line = if !abs.is_file() {
            format!("removed (not materialised) {shown}")
        } else if !hard {
            repo.blobs.detach(&abs)?;
            format!("removed [soft] {shown}")
        } else if holds(repo, path, blob, seen)? {
            fs::remove_file(&abs)?;
            on_disk += 1;
            format!("removed {shown}")
        } else {
            format!("kept modified file {shown}")
        };
        report.lines.push(line);
    }

    let events = files.iter().map(|(path, _)| Event::File {
        path: path.clone(),
        blob: None,
    });
    repo.store.append(events.collect(), &[])?;
    // Forgetting what was there is what makes a file left on disk the
    // user's own again, rather than a leftover to clean up.
    let gone: Vec<RelPath> = files.into_iter().map(|(p, _)| p).collect();
    repo.store.forget_seen(&gone)?;
    let count = gone.len();
    report
        .lines
        .push(format!("removed {count} files ({on_disk} on disk)"));
    Ok(report)
}

/// Moves a tracked file, or every tracked file under a directory. A file
/// that is not on disk here is moved in the records alone. A file whose
/// destination is taken stays where it is, and the rest are moved.
pub fn mv(repo: &Repo, source: &Selector, destination: &Selector) -> Result<Report> {
    let mut report = Report::default();
    let (src_abs, dst_abs) = (repo.abs(&source.path), repo.abs(&destination.path));
    let (src, dst) = (display(&source.path), display(&destination.path));
    let slash = |s: &Selector| if s.dir { "/" } else { "" };
    if dst_abs.is_file() {
        bail!("destination {dst} does already exist");
    }
    if src_abs.is_file() && (destination.dir || dst_abs.is_dir()) {
        bail!(
            "destination {dst}{} is a folder - expected it to be a file",
            slash(destination)
        );
    }

    // A source that is not on disk is whatever the records say it is.
    let as_file = repo.store.get_files(&[&source.path])?[0]
        .as_ref()
        .and_then(|f| f.blob);
    let files = match as_file {
        Some(blob) if !source.dir && !src_abs.is_dir() => vec![(source.path.clone(), blob)],
        _ => tracked(repo, &[&source.path[..], b"/"].concat())?,
    };
    if files.is_empty() {
        report.failed = true;
        report.lines.push(format!("no files match selector {src}"));
        return Ok(report);
    }
    let moves: Vec<(RelPath, RelPath, BlobId)> = files
        .into_iter()
        .map(|(from, blob)| {
            let to = [&destination.path, &from[source.path.len()..]].concat();
            (from, to, blob)
        })
        .collect();

    let targets: Vec<&[u8]> = moves.iter().map(|(_, to, _)| to.as_slice()).collect();
    let taken = repo.store.get_files(&targets)?;
    let sources: Vec<&[u8]> = moves.iter().map(|(from, _, _)| from.as_slice()).collect();
    let seen = repo.store.get_seen(&sources)?;

    let mut events = Vec::new();
    let mut carried = Vec::new();
    let mut left = Vec::new();
    let (mut moved, mut on_disk) = (0u64, 0u64);
    for (((from, to, blob), taken), seen) in moves.iter().zip(taken).zip(seen) {
        let target = repo.abs(to);
        if taken.is_some_and(|s| s.blob.is_some()) {
            report.failed = true;
            let line = format!("destination already exists {}", display(to));
            report.lines.push(line);
            continue;
        }
        if target.exists() {
            report.failed = true;
            let (to, from) = (display(to), display(from));
            let line = format!("destination {to} already exists {from}");
            report.lines.push(line);
            continue;
        }
        if repo.abs(from).is_file() {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::rename(repo.abs(from), &target)?;
            // A rename keeps the modification time, so what was known
            // about the file is still true of it at its new place.
            carried.extend(seen.map(|s| (to.clone(), s)));
            on_disk += 1;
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
        moved += 1;
    }
    repo.store.append(events, &carried)?;
    repo.store.forget_seen(&left)?;
    report
        .lines
        .push(format!("moved {moved} files ({on_disk} materialised)"));
    Ok(report)
}

/// Blobs held here that no current file refers to, each with the paths that
/// last referred to it.
pub fn orphaned(repo: &Repo) -> Result<Vec<(BlobId, u64, Vec<RelPath>)>> {
    let mut current = HashSet::new();
    for file in repo.store.files(b"") {
        current.extend(file?.1.blob);
    }
    let mut orphaned: BTreeMap<BlobId, (u64, BTreeSet<RelPath>)> = repo
        .store
        .blobs_of(&repo.id())?
        .into_iter()
        .filter(|(blob, _)| !current.contains(blob))
        .map(|(blob, state)| (blob, (state.size, BTreeSet::new())))
        .collect();
    if !orphaned.is_empty() {
        // Only history remembers what a blob no file refers to was called.
        repo.store
            .events_since(&VersionVector::new(), &mut |entries| {
                for entry in entries {
                    let (path, blob) = match entry.event {
                        Event::Add { path, blob, .. } => (path, blob),
                        Event::File {
                            path,
                            blob: Some(blob),
                        } => (path, blob),
                        _ => continue,
                    };
                    if let Some((_, paths)) = orphaned.get_mut(&blob) {
                        paths.insert(path);
                    }
                }
                Ok(())
            })?;
    }
    Ok(orphaned
        .into_iter()
        .map(|(blob, (size, paths))| (blob, size, paths.into_iter().collect()))
        .collect())
}

/// Reads every blob in the store and checks it against its name. A blob
/// that is gone or no longer what it claims is recorded as not held - so it
/// shows up as missing and can be fetched again - and what is left of it is
/// moved to quarantine. Returns how many were checked, and a line for each
/// that was lost.
pub fn fsck(repo: &Repo) -> Result<(u64, Vec<String>)> {
    let blobs = repo.store.blobs_of(&repo.id())?;
    repo.ui.phase("checking", Unit::Bytes);
    repo.ui.grow(blobs.iter().map(|(_, s)| s.size).sum());

    let lost = Mutex::new(Vec::new());
    parallel(num_cpus::get(), &blobs, |(blob, state)| {
        let path = repo.blob_path(blob);
        let problem = match hash_file(&path) {
            Ok((actual, _)) if actual == *blob => None,
            Ok(_) => Some("blob corrupted"),
            Err(_) if !path.exists() => Some("blob missing"),
            Err(e) => return Err(e),
        };
        if let Some(problem) = problem {
            repo.blobs.quarantine(blob)?;
            let event = Event::Blob {
                repo: repo.id(),
                blob: *blob,
                size: state.size,
                present: false,
                at: None,
            };
            let line = format!("{problem} {blob}");
            lost.lock().expect("lost").push((line, event));
        }
        repo.ui.inc(state.size);
        Ok(())
    })?;
    repo.ui.done();

    let mut lost = lost.into_inner().expect("lost");
    lost.sort_by(|a, b| a.0.cmp(&b.0));
    let (lines, events): (Vec<_>, Vec<_>) = lost.into_iter().unzip();
    repo.store.append(events, &[])?;
    Ok((blobs.len() as u64, lines))
}

/// What [`assimilate`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Assimilated {
    /// Blobs taken in, and their bytes.
    pub blobs: u64,
    pub bytes: u64,
    /// Files that were read, and files that did not have to be: nothing the
    /// repository lacks has their size.
    pub read: u64,
    pub passed_over: u64,
    /// Blobs still not here afterwards.
    pub still_missing: u64,
}

struct Wanted {
    blobs: HashSet<BlobId>,
    /// How many wanted blobs have each size. A file of another size cannot
    /// be one of them and is not read.
    sizes: HashMap<u64, u64>,
    /// Wanted blobs nobody recorded a size for; while there are any, every
    /// file has to be read.
    unsized_blobs: u64,
    found: Vec<Event>,
    done: Assimilated,
}

/// Looks through the files under `source` - an old copy of the collection,
/// a backup, anything - for content this repository's files need and does
/// not hold, and takes it into the blob store: by reflink where the
/// filesystem allows, by a verified copy where not. `source` is only read. Nothing is taken on trust: a file is used only if its content
/// hashes to a blob that is wanted.
pub fn assimilate(repo: &Repo, source: &Path) -> Result<Assimilated> {
    let source = source
        .canonicalize()
        .with_context(|| format!("{} does not exist", source.display()))?;
    let own = repo.root().join(crate::repo::DIR);
    if source.starts_with(&own) || own.starts_with(&source) {
        bail!("{} holds this repository itself", source.display());
    }

    // What is wanted: the content of every current file that is not here.
    let me = repo.id();
    let mut current: Vec<BlobId> = Vec::new();
    for file in repo.store.files(b"") {
        current.extend(file?.1.blob);
    }
    current.sort();
    current.dedup();
    let known = repo.store.blob_sizes()?;
    let mut wanted = Wanted {
        blobs: HashSet::new(),
        sizes: HashMap::new(),
        unsized_blobs: 0,
        found: Vec::new(),
        done: Assimilated::default(),
    };
    for chunk in current.chunks(CHUNK) {
        for (blob, held) in chunk.iter().zip(repo.store.held(&me, chunk)?) {
            if held.is_none() {
                wanted.blobs.insert(*blob);
                match known.get(blob) {
                    Some(size) => *wanted.sizes.entry(*size).or_default() += 1,
                    None => wanted.unsized_blobs += 1,
                }
            }
        }
    }
    drop(known);

    // Hard links to one file are one file: read once.
    let mut inodes = HashSet::new();
    let mut files: Vec<(PathBuf, u64)> = Vec::new();
    let walker = ignore::WalkBuilder::new(&source)
        .standard_filters(false)
        .follow_links(false)
        .build();
    for entry in walker {
        let entry = entry?;
        if entry.file_type().is_some_and(|t| t.is_file()) {
            let meta = entry.metadata()?;
            if inodes.insert((meta.dev(), meta.ino())) {
                files.push((entry.into_path(), meta.len()));
            }
        }
    }
    drop(inodes);

    repo.ui.phase("assimilating", Unit::Bytes);
    repo.ui.grow(files.iter().map(|(_, size)| size).sum());
    let wanted = Mutex::new(wanted);
    let record = |found: Vec<Event>| repo.store.append(found, &[]);
    parallel(num_cpus::get(), &files, |(path, size)| {
        let worth_reading = {
            let mut w = wanted.lock().expect("wanted");
            let worth = !w.blobs.is_empty()
                && (w.unsized_blobs > 0 || w.sizes.get(size).is_some_and(|n| *n > 0));
            if worth {
                w.done.read += 1;
            } else {
                w.done.passed_over += 1;
            }
            worth
        };
        if worth_reading {
            let (blob, read) = hash_file(path)?;
            let claimed = {
                let mut w = wanted.lock().expect("wanted");
                let claimed = w.blobs.remove(&blob);
                if claimed {
                    match w.sizes.get_mut(&read) {
                        Some(n) if *n > 0 => *n -= 1,
                        _ => w.unsized_blobs = w.unsized_blobs.saturating_sub(1),
                    }
                }
                claimed
            };
            if claimed {
                repo.blobs.ingest_foreign(&blob, read, path)?;
                repo.ui
                    .log(|| format!("assimilated {blob} from {}", path.display()));
                let batch = {
                    let mut w = wanted.lock().expect("wanted");
                    w.done.blobs += 1;
                    w.done.bytes += read;
                    w.found.push(Event::Blob {
                        repo: me,
                        blob,
                        size: read,
                        present: true,
                        at: None,
                    });
                    // Recorded as it goes, so an interrupted run keeps
                    // what it found.
                    (w.found.len() >= 1024).then(|| std::mem::take(&mut w.found))
                };
                if let Some(batch) = batch {
                    record(batch)?;
                }
            }
        }
        repo.ui.inc(*size);
        Ok(())
    })?;
    repo.ui.done();

    let mut wanted = wanted.into_inner().expect("wanted");
    record(std::mem::take(&mut wanted.found))?;
    wanted.done.still_missing = wanted.blobs.len() as u64;
    Ok(wanted.done)
}
