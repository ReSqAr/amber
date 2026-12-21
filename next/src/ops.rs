//! What can be done to a repository on its own: moving and removing files,
//! and checking that the blob store holds what the records say.
//!
//! Everything here works through its files a chunk at a time. What has to be
//! remembered across chunks goes to the database's working space, so none of
//! it takes memory in proportion to the number of files.

use crate::model::{BlobId, Event, RelPath, Seen, VersionVector};
use crate::remote::under;
use crate::repo::{Repo, display, hash_file, parallel, stat};
use crate::store::CHUNK;
use crate::ui::Unit;
use anyhow::Context;
use anyhow::{Result, bail};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// The tracked files that are `prefix` or lie under it.
fn tracked<'a>(
    repo: &'a Repo,
    prefix: &'a [u8],
) -> impl Iterator<Item = Result<(RelPath, BlobId)>> + 'a {
    repo.store
        .files(prefix)
        .take_while(move |file| file.as_ref().map_or(true, |(p, _)| p.starts_with(prefix)))
        .filter_map(move |file| match file {
            Err(e) => Some(Err(e)),
            Ok((p, state)) => state.blob.filter(|_| under(&p, prefix)).map(|b| Ok((p, b))),
        })
}

/// Hands `items` on a chunk at a time.
fn in_chunks<T>(
    items: impl Iterator<Item = Result<T>>,
    each: &mut dyn FnMut(Vec<T>) -> Result<()>,
) -> Result<()> {
    let mut chunk = Vec::with_capacity(CHUNK);
    for item in items {
        chunk.push(item?);
        if chunk.len() >= CHUNK {
            each(std::mem::replace(&mut chunk, Vec::with_capacity(CHUNK)))?;
        }
    }
    if chunk.is_empty() {
        return Ok(());
    }
    each(chunk)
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

/// What a command did. Its lines are printed as it goes.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// Whether any of it went wrong.
    pub failed: bool,
    /// Files moved or removed in the records, and how many of them on disk.
    pub files: u64,
    pub on_disk: u64,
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
    let prefixes: Vec<RelPath> = selectors.iter().map(Selector::prefix).collect();
    for (selector, prefix) in selectors.iter().zip(&prefixes) {
        if tracked(repo, prefix).next().transpose()?.is_none() {
            report.failed = true;
            let path = display(&selector.path);
            repo.ui.print(&format!("no files match selector {path}"));
        }
    }
    if report.failed {
        return Ok(report);
    }

    // A file two selectors cover is gone from the records by the time the
    // second one is looked at.
    for prefix in &prefixes {
        in_chunks(tracked(repo, prefix), &mut |files| {
            let paths: Vec<&[u8]> = files.iter().map(|(p, _)| p.as_slice()).collect();
            let seen = repo.store.get_seen(&paths)?;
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
                    report.on_disk += 1;
                    format!("removed {shown}")
                } else {
                    format!("kept modified file {shown}")
                };
                repo.ui.print(&line);
            }
            let events = files.iter().map(|(path, _)| Event::File {
                path: path.clone(),
                blob: None,
            });
            repo.store.append(events.collect(), &[])?;
            // Forgetting what was there is what makes a file left on disk
            // the user's own again, rather than a leftover to clean up.
            let gone: Vec<RelPath> = files.into_iter().map(|(p, _)| p).collect();
            report.files += gone.len() as u64;
            repo.store.forget_seen(&gone)
        })?;
    }
    let (count, on_disk) = (report.files, report.on_disk);
    repo.ui
        .print(&format!("removed {count} files ({on_disk} on disk)"));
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
    let prefix = [&source.path[..], b"/"].concat();
    let files: Box<dyn Iterator<Item = Result<(RelPath, BlobId)>>> = match as_file {
        Some(blob) if !source.dir && !src_abs.is_dir() => {
            Box::new(std::iter::once(Ok((source.path.clone(), blob))))
        }
        // The records as they are now: what is moved does not show up again
        // further on, even where the destination lies under the source.
        _ => Box::new(tracked(repo, &prefix)),
    };
    let mut files = files.peekable();
    if files.peek().is_none() {
        report.failed = true;
        repo.ui.print(&format!("no files match selector {src}"));
        return Ok(report);
    }

    in_chunks(files, &mut |files| {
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
        for (((from, to, blob), taken), seen) in moves.iter().zip(taken).zip(seen) {
            let target = repo.abs(to);
            if taken.is_some_and(|s| s.blob.is_some()) {
                report.failed = true;
                let line = format!("destination already exists {}", display(to));
                repo.ui.print(&line);
                continue;
            }
            if target.exists() {
                report.failed = true;
                let (to, from) = (display(to), display(from));
                repo.ui
                    .print(&format!("destination {to} already exists {from}"));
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
                report.on_disk += 1;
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
            report.files += 1;
        }
        repo.store.append(events, &carried)?;
        repo.store.forget_seen(&left)
    })?;
    let (moved, on_disk) = (report.files, report.on_disk);
    repo.ui
        .print(&format!("moved {moved} files ({on_disk} materialised)"));
    Ok(report)
}

/// Is told of an orphaned blob: its id, its size, the paths it went by.
pub type Orphan<'a> = dyn FnMut(&BlobId, u64, &[RelPath]) -> Result<()> + 'a;

/// Blobs held here that no current file refers to, in order, each with its
/// size and the paths that last referred to it.
pub fn orphaned(repo: &Repo, each: &mut Orphan) -> Result<()> {
    let key = |tag: u8, blob: &BlobId| [&[tag][..], &blob.0[..]].concat();
    repo.store.scratch_clear()?;
    let mut any = false;
    repo.store.blobs_of(&repo.id(), &mut |held| {
        let blobs: Vec<BlobId> = held.iter().map(|(blob, _)| *blob).collect();
        let referenced = repo.store.referenced(&blobs)?;
        let orphans: Vec<(Vec<u8>, Vec<u8>)> = held
            .iter()
            .zip(referenced)
            .filter(|(_, referenced)| !referenced)
            .map(|((blob, state), _)| (key(b'o', blob), state.size.to_be_bytes().to_vec()))
            .collect();
        any |= !orphans.is_empty();
        repo.store.scratch_put(&orphans)
    })?;
    if !any {
        return Ok(());
    }

    // Only history remembers what a blob no file refers to was called.
    repo.store
        .events_since(&VersionVector::new(), &mut |entries| {
            let named: Vec<(BlobId, RelPath)> = entries
                .into_iter()
                .filter_map(|entry| match entry.event {
                    Event::Add { path, blob, .. } => Some((blob, path)),
                    Event::File {
                        path,
                        blob: Some(blob),
                    } => Some((blob, path)),
                    _ => None,
                })
                .collect();
            let keys: Vec<Vec<u8>> = named.iter().map(|(blob, _)| key(b'o', blob)).collect();
            let orphaned = repo.store.scratch_get(&keys)?;
            let names: Vec<(Vec<u8>, Vec<u8>)> = named
                .into_iter()
                .zip(orphaned)
                .filter(|(_, orphaned)| orphaned.is_some())
                .map(|((blob, path), _)| ([key(b'p', &blob), path].concat(), Vec::new()))
                .collect();
            repo.store.scratch_put(&names)
        })?;

    repo.store.scratch_scan(b"o", &mut |orphans| {
        for (blob, size) in orphans {
            let blob = BlobId(blob[..].try_into().context("blob id")?);
            let size = u64::from_be_bytes(size[..].try_into().context("size")?);
            let mut paths = Vec::new();
            repo.store.scratch_scan(&key(b'p', &blob), &mut |names| {
                paths.extend(names.into_iter().map(|(path, _)| path));
                Ok(())
            })?;
            each(&blob, size, &paths)?;
        }
        Ok(())
    })?;
    repo.store.scratch_clear()
}

/// Reads every blob in the store and checks it against its name. A blob
/// that is gone or no longer what it claims is recorded as not held - so it
/// shows up as missing and can be fetched again - and what is left of it is
/// moved to quarantine. Prints a line for each, and returns how many blobs
/// were checked and how many of them were lost.
pub fn fsck(repo: &Repo) -> Result<(u64, u64)> {
    let me = repo.id();
    repo.ui.phase("reading every blob", Unit::Bytes);
    repo.store.blobs_of(&me, &mut |blobs| {
        repo.ui
            .grow(blobs.len() as u64, blobs.iter().map(|(_, s)| s.size).sum());
        Ok(())
    })?;

    let (mut checked, mut lost) = (0u64, 0u64);
    repo.store.blobs_of(&me, &mut |blobs| {
        let found = Mutex::new(Vec::new());
        parallel(num_cpus::get(), &blobs, |(blob, state)| {
            let path = repo.blob_path(blob);
            let _named = repo.ui.named(state.size, || blob.to_string());
            let problem = match hash_file(&path) {
                Ok((actual, _)) if actual == *blob => None,
                Ok(_) => Some("blob corrupted"),
                Err(_) if !path.exists() => Some("blob missing"),
                Err(e) => return Err(e),
            };
            if let Some(problem) = problem {
                repo.blobs.quarantine(blob)?;
                let event = Event::Blob {
                    repo: me,
                    blob: *blob,
                    size: state.size,
                    present: false,
                    at: None,
                };
                let line = format!("{problem} {blob}");
                found.lock().expect("found").push((line, event));
            }
            repo.ui.inc(state.size);
            Ok(())
        })?;
        let mut found = found.into_inner().expect("found");
        found.sort_by(|a, b| a.0.cmp(&b.0));
        checked += blobs.len() as u64;
        lost += found.len() as u64;
        let (lines, events): (Vec<_>, Vec<_>) = found.into_iter().unzip();
        for line in lines {
            repo.ui.print(&line);
        }
        repo.store.append(events, &[])
    })?;
    repo.ui.done();
    Ok((checked, lost))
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

/// What a search still looks for. Which blobs are wanted is asked of the
/// database; how many are wanted at each size sits in its working space.
struct Search {
    /// Wanted blobs not found yet.
    remaining: u64,
    /// Those of them nobody recorded a size for; while there are any, every
    /// file has to be read.
    unsized_blobs: u64,
    /// Found, and not yet recorded as held.
    found: Vec<Event>,
    claimed: HashSet<BlobId>,
    done: Assimilated,
}

fn size_key(size: u64) -> Vec<u8> {
    [b"s", &size.to_be_bytes()[..]].concat()
}

/// How many wanted blobs have each of `sizes`.
fn wanted_at(repo: &Repo, sizes: &[u64]) -> Result<Vec<u64>> {
    let keys: Vec<Vec<u8>> = sizes.iter().map(|size| size_key(*size)).collect();
    repo.store
        .scratch_get(&keys)?
        .into_iter()
        .map(|count| match count {
            Some(bytes) => Ok(u64::from_be_bytes(bytes[..].try_into().context("count")?)),
            None => Ok(0),
        })
        .collect()
}

/// Looks through the files under `source` - an old copy of the collection,
/// a backup, anything - for content this repository's files need and does
/// not hold, and takes it into the blob store: by reflink where the
/// filesystem allows, by a verified copy where not. `source` is only read.
/// Nothing is taken on trust: a file is used only if its content hashes to a
/// blob that is wanted. A file whose size no wanted blob has is not read.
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
    let mut search = Search {
        remaining: 0,
        unsized_blobs: 0,
        found: Vec::new(),
        claimed: HashSet::new(),
        done: Assimilated::default(),
    };
    repo.store.scratch_clear()?;
    repo.store.referenced_blobs(&mut |blobs| {
        let mut sizes: BTreeMap<u64, u64> = BTreeMap::new();
        for (blob, held) in blobs.iter().zip(repo.store.held(&me, &blobs)?) {
            if held.is_none() {
                search.remaining += 1;
                match repo.store.size_of(blob)? {
                    Some(size) => *sizes.entry(size).or_default() += 1,
                    None => search.unsized_blobs += 1,
                }
            }
        }
        let keys: Vec<u64> = sizes.keys().copied().collect();
        let counts: Vec<(Vec<u8>, Vec<u8>)> = wanted_at(repo, &keys)?
            .into_iter()
            .zip(&sizes)
            .map(|(had, (size, more))| (size_key(*size), (had + more).to_be_bytes().to_vec()))
            .collect();
        repo.store.scratch_put(&counts)
    })?;

    repo.ui.phase(
        &format!("taking content from {}", source.display()),
        Unit::Bytes,
    );
    let search = Mutex::new(search);
    let look_at = |(path, size): &(PathBuf, u64)| -> Result<()> {
        let of_this_size = wanted_at(repo, &[*size])?[0];
        let worth_reading = {
            let mut s = search.lock().expect("search");
            let worth = s.remaining > 0 && (s.unsized_blobs > 0 || of_this_size > 0);
            if worth {
                s.done.read += 1;
            } else {
                s.done.passed_over += 1;
            }
            worth
        };
        if worth_reading {
            let _named = repo.ui.named(*size, || path.display().to_string());
            let (blob, read) = hash_file(path)?;
            let claimed = {
                let mut s = search.lock().expect("search");
                let wanted = !s.claimed.contains(&blob)
                    && repo.store.referenced(&[blob])?[0]
                    && repo.store.held(&me, &[blob])?[0].is_none();
                if wanted {
                    s.claimed.insert(blob);
                    s.remaining -= 1;
                    match wanted_at(repo, &[read])?[0] {
                        0 => s.unsized_blobs = s.unsized_blobs.saturating_sub(1),
                        n => repo
                            .store
                            .scratch_put(&[(size_key(read), (n - 1).to_be_bytes().to_vec())])?,
                    }
                }
                wanted
            };
            if claimed {
                repo.blobs.ingest_foreign(&blob, read, path)?;
                repo.ui
                    .log(|| format!("assimilated {blob} from {}", path.display()));
                let mut s = search.lock().expect("search");
                s.done.blobs += 1;
                s.done.bytes += read;
                s.found.push(Event::Blob {
                    repo: me,
                    blob,
                    size: read,
                    present: true,
                    at: None,
                });
                // Recorded as it goes, so an interrupted run keeps what it
                // found.
                if s.found.len() >= 1024 {
                    let found = std::mem::take(&mut s.found);
                    for event in &found {
                        if let Event::Blob { blob, .. } = event {
                            s.claimed.remove(blob);
                        }
                    }
                    repo.store.append(found, &[])?;
                }
            }
        }
        repo.ui.inc(*size);
        Ok(())
    };

    let mut files: Vec<(PathBuf, u64)> = Vec::with_capacity(CHUNK);
    // Which of them have other names, by position, with their inode.
    let mut linked: Vec<(usize, Vec<u8>)> = Vec::new();
    let look_at_these =
        |files: &mut Vec<(PathBuf, u64)>, linked: &mut Vec<(usize, Vec<u8>)>| -> Result<()> {
            // Hard links to one file are one file: read once.
            let inodes: Vec<&Vec<u8>> = linked.iter().map(|(_, inode)| inode).collect();
            let known = repo.store.scratch_get(&inodes)?;
            let mut fresh = HashSet::new();
            let mut again = HashSet::new();
            for ((index, inode), known) in linked.iter().zip(known) {
                if known.is_some() || !fresh.insert(inode.clone()) {
                    again.insert(*index);
                }
            }
            let fresh: Vec<_> = fresh.into_iter().map(|inode| (inode, Vec::new())).collect();
            repo.store.scratch_put(&fresh)?;
            linked.clear();
            let mut index = 0;
            files.retain(|_| {
                index += 1;
                !again.contains(&(index - 1))
            });

            repo.ui
                .grow(files.len() as u64, files.iter().map(|(_, size)| size).sum());
            parallel(num_cpus::get(), files, look_at)?;
            files.clear();
            Ok(())
        };
    let walker = ignore::WalkBuilder::new(&source)
        .standard_filters(false)
        .follow_links(false)
        .build();
    for entry in walker {
        let entry = entry?;
        if !entry.file_type().is_some_and(|t| t.is_file()) {
            continue;
        }
        let meta = entry.metadata()?;
        if meta.nlink() > 1 {
            let inode = [&meta.dev().to_be_bytes()[..], &meta.ino().to_be_bytes()].concat();
            linked.push((files.len(), [&b"i"[..], &inode].concat()));
        }
        files.push((entry.into_path(), meta.len()));
        if files.len() >= CHUNK {
            look_at_these(&mut files, &mut linked)?;
        }
    }
    look_at_these(&mut files, &mut linked)?;
    repo.ui.done();

    let mut search = search.into_inner().expect("search");
    repo.store.append(std::mem::take(&mut search.found), &[])?;
    repo.store.scratch_clear()?;
    search.done.still_missing = search.remaining;
    Ok(search.done)
}
