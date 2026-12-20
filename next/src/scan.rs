//! Compares the tree with what the repository records.
//!
//! One pass, four stages, each on its own threads and joined by bounded
//! channels that carry batches rather than single files:
//!
//! ```text
//! walk ──▶ classify ──▶ hash/store ──▶ collect
//!              └────────────────────────▲
//! ```
//!
//! The walker stats files. The classifier looks a whole batch up in the
//! database at once and settles every file whose content is already known -
//! on an unchanged tree that is all of them, and nothing is written. Only
//! files whose content is not known go on to be hashed. The collector is the
//! single writer: it commits what was learned in batches.

use crate::model::{BlobId, Event, FileState, RelPath, Seen};
use crate::repo::{DIR, Repo, hash_file, stat};
use crate::store::CHUNK;
use anyhow::{Context, Result, anyhow};
use crossbeam_channel::{Receiver, Sender, bounded};
use ignore::overrides::OverrideBuilder;
use ignore::{DirEntry, ParallelVisitor, ParallelVisitorBuilder, WalkBuilder, WalkState};
use std::collections::HashSet;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Mutex;
use std::thread;

const WALK_BATCH: usize = 512;
const CHANNEL: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// On disk, not tracked.
    New,
    /// On disk as tracked.
    Ok,
    /// On disk as tracked, but the blob store does not hold the content.
    Unstored,
    /// Tracked, and on disk with content the blob store does not hold: the
    /// user's own edit, which nothing may overwrite.
    Modified,
    /// On disk with content the blob store holds, but which is no longer what
    /// the path should be: an earlier version, safe to replace or remove.
    Outdated,
    /// Tracked, not on disk. `available` if the blob store holds the content.
    Missing { available: bool },
}

#[derive(Clone, Debug)]
pub struct Item {
    pub path: RelPath,
    pub size: u64,
    pub state: State,
    /// What the repository says the path should be.
    pub target: Option<BlobId>,
    /// Whether this scan took the file into the repository.
    pub added: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Look only.
    Status,
    /// Take in every new file.
    Add,
}

struct Found {
    path: RelPath,
    size: u64,
    mtime_ns: i64,
}

/// A file the classifier could not settle on its own.
struct Job {
    found: Found,
    tracked: Option<FileState>,
    /// The file's content, if the cache knew it.
    disk: Option<BlobId>,
}

struct Done {
    item: Item,
    mtime_ns: i64,
    disk: Option<BlobId>,
    hashed: bool,
}

fn decide(tracked: &Option<FileState>, disk: BlobId, held: bool) -> State {
    match tracked.as_ref().map(|f| f.blob) {
        Some(Some(target)) if target == disk => {
            if held {
                State::Ok
            } else {
                State::Unstored
            }
        }
        Some(Some(_)) => {
            if held {
                State::Outdated
            } else {
                State::Modified
            }
        }
        // Removed from the repository: what is left on disk is ours to clean
        // up only if nothing would be lost with it.
        Some(None) if held => State::Outdated,
        Some(None) | None => State::New,
    }
}

fn path_digest(path: &[u8]) -> [u8; 16] {
    let mut digest = [0u8; 16];
    digest.copy_from_slice(&blake3::hash(path).as_bytes()[..16]);
    digest
}

// ---- walk -----------------------------------------------------------------

struct Visitor<'a> {
    root: &'a Path,
    batch: Vec<Found>,
    tx: Sender<Vec<Found>>,
    error: &'a Mutex<Option<anyhow::Error>>,
}

impl Visitor<'_> {
    fn found(&self, entry: &DirEntry) -> Result<Option<Found>> {
        if !entry.file_type().is_some_and(|t| t.is_file()) {
            return Ok(None);
        }
        let rel = entry.path().strip_prefix(self.root)?;
        let (size, mtime_ns) = stat(&entry.metadata()?);
        Ok(Some(Found {
            path: rel.as_os_str().as_bytes().to_vec(),
            size,
            mtime_ns,
        }))
    }

    fn flush(&mut self) -> bool {
        self.batch.is_empty() || self.tx.send(std::mem::take(&mut self.batch)).is_ok()
    }
}

impl ParallelVisitor for Visitor<'_> {
    fn visit(&mut self, entry: std::result::Result<DirEntry, ignore::Error>) -> WalkState {
        let found = entry.map_err(Into::into).and_then(|e| self.found(&e));
        match found {
            Ok(None) => {}
            Ok(Some(found)) => {
                self.batch.push(found);
                if self.batch.len() >= WALK_BATCH && !self.flush() {
                    return WalkState::Quit;
                }
            }
            Err(e) => {
                self.error.lock().expect("walk error").get_or_insert(e);
                return WalkState::Quit;
            }
        }
        WalkState::Continue
    }
}

impl Drop for Visitor<'_> {
    fn drop(&mut self) {
        self.flush();
    }
}

struct Visitors<'a> {
    root: &'a Path,
    tx: Sender<Vec<Found>>,
    error: &'a Mutex<Option<anyhow::Error>>,
}

impl<'a> ParallelVisitorBuilder<'a> for Visitors<'a> {
    fn build(&mut self) -> Box<dyn ParallelVisitor + 'a> {
        Box::new(Visitor {
            root: self.root,
            batch: Vec::with_capacity(WALK_BATCH),
            tx: self.tx.clone(),
            error: self.error,
        })
    }
}

fn walk(root: &Path, tx: Sender<Vec<Found>>) -> Result<()> {
    let mut overrides = OverrideBuilder::new(root);
    overrides.add(&format!("!{DIR}/"))?;
    overrides.add("!.git/")?;
    let walker = WalkBuilder::new(root)
        .standard_filters(true)
        .hidden(true)
        .follow_links(false)
        .same_file_system(true)
        .overrides(overrides.build()?)
        .build_parallel();

    let error = Mutex::new(None);
    walker.visit(&mut Visitors {
        root,
        tx,
        error: &error,
    });
    match error.into_inner().expect("walk error") {
        Some(e) => Err(e.context("walking the tree")),
        None => Ok(()),
    }
}

// ---- classify -------------------------------------------------------------

/// Settles what it can from the database and passes the rest on. Returns the
/// tracked paths it saw on disk, so that the ones it did not see can be found.
fn classify(
    repo: &Repo,
    mode: Mode,
    rx: Receiver<Vec<Found>>,
    work: Sender<Job>,
    done: Sender<Vec<Done>>,
) -> Result<HashSet<[u8; 16]>> {
    let me = repo.id();
    let mut on_disk = HashSet::new();

    for batch in rx {
        let paths: Vec<&[u8]> = batch.iter().map(|f| f.path.as_slice()).collect();
        let tracked = repo.store.get_files(&paths)?;
        let seen = repo.store.get_seen(&paths)?;

        // What each file holds, where the cache can still be trusted.
        let disk: Vec<Option<BlobId>> = batch
            .iter()
            .zip(seen)
            .map(|(f, s)| {
                s.filter(|s| s.size == f.size && s.mtime_ns == f.mtime_ns)
                    .map(|s| s.blob)
            })
            .collect();
        let known: Vec<BlobId> = disk.iter().flatten().copied().collect();
        let mut held = repo.store.held(&me, &known)?.into_iter();

        let mut settled = Vec::with_capacity(batch.len());
        for ((found, tracked), disk) in batch.into_iter().zip(tracked).zip(disk) {
            let target = tracked.as_ref().and_then(|f| f.blob);
            if target.is_some() {
                on_disk.insert(path_digest(&found.path));
            }

            let state = match disk {
                Some(disk) => Some(decide(&tracked, disk, held.next().flatten().is_some())),
                // A tracked file has to be read to say anything about it; an
                // untracked one is new whatever it holds.
                None if target.is_some() => None,
                None => Some(State::New),
            };
            let wanted = mode == Mode::Add && matches!(state, Some(State::New | State::Unstored));
            match state {
                Some(state) if !wanted => settled.push(Done {
                    item: Item {
                        path: found.path,
                        size: found.size,
                        state,
                        target,
                        added: false,
                    },
                    mtime_ns: found.mtime_ns,
                    disk,
                    hashed: false,
                }),
                _ => {
                    repo.ui.grow(found.size);
                    let job = Job {
                        found,
                        tracked,
                        disk,
                    };
                    if work.send(job).is_err() {
                        return Ok(on_disk);
                    }
                }
            }
        }
        if !settled.is_empty() && done.send(settled).is_err() {
            break;
        }
    }
    Ok(on_disk)
}

// ---- hash and store -------------------------------------------------------

fn work(repo: &Repo, mode: Mode, rx: Receiver<Job>, done: Sender<Vec<Done>>) -> Result<()> {
    let me = repo.id();
    for job in rx {
        let Job {
            found,
            tracked,
            disk,
        } = job;
        let abs = repo.abs(&found.path);

        let (disk, size, hashed) = match disk {
            Some(disk) => (disk, found.size, false),
            None => {
                let (disk, size) = hash_file(&abs)?;
                (disk, size, true)
            }
        };
        let held = repo.store.held(&me, &[disk])?.into_iter().flatten().next();
        let state = decide(&tracked, disk, held.is_some());

        let added = mode == Mode::Add && matches!(state, State::New | State::Unstored);
        if added {
            repo.blobs.store_file(&abs, &disk)?;
            repo.ui.log(|| format!("added {} as {disk}", abs.display()));
        }
        repo.ui.inc(found.size);

        let finished = Done {
            item: Item {
                path: found.path,
                size,
                state,
                target: tracked.and_then(|f| f.blob),
                added,
            },
            mtime_ns: found.mtime_ns,
            disk: Some(disk),
            // A file that changed size under the hasher is still changing;
            // what was read says nothing about what is there now.
            hashed: hashed && size == found.size,
        };
        if done.send(vec![finished]).is_err() {
            break;
        }
    }
    Ok(())
}

// ---- collect --------------------------------------------------------------

fn collect(
    repo: &Repo,
    rx: Receiver<Vec<Done>>,
    on_item: &mut dyn FnMut(Item) -> Result<()>,
) -> Result<()> {
    let me = repo.id();
    let mut events = Vec::new();
    let mut seen = Vec::new();

    for batch in rx {
        for done in batch {
            let Done {
                item,
                mtime_ns,
                disk,
                hashed,
            } = done;
            if let Some(blob) = disk {
                if hashed {
                    let s = Seen {
                        mtime_ns,
                        size: item.size,
                        blob,
                    };
                    seen.push((item.path.clone(), s));
                }
                if item.added {
                    events.push(match item.state {
                        State::New => Event::Add {
                            path: item.path.clone(),
                            blob,
                            size: item.size,
                        },
                        _ => Event::Blob {
                            repo: me,
                            blob,
                            size: item.size,
                            present: true,
                            at: None,
                        },
                    });
                }
            }
            on_item(item)?;
        }
        if events.len() + seen.len() >= CHUNK {
            repo.store.append(std::mem::take(&mut events), &seen)?;
            seen.clear();
        }
    }
    repo.store.append(events, &seen)
}

/// Tracked files the walk did not come across.
fn missing(
    repo: &Repo,
    on_disk: &HashSet<[u8; 16]>,
    on_item: &mut dyn FnMut(Item) -> Result<()>,
) -> Result<()> {
    let me = repo.id();
    let mut pending: Vec<(RelPath, BlobId)> = Vec::new();
    let mut flush = |pending: &mut Vec<(RelPath, BlobId)>| -> Result<()> {
        let blobs: Vec<BlobId> = pending.iter().map(|(_, b)| *b).collect();
        let held = repo.store.held(&me, &blobs)?;
        for ((path, blob), held) in pending.drain(..).zip(held) {
            on_item(Item {
                path,
                size: held.unwrap_or(0),
                state: State::Missing {
                    available: held.is_some(),
                },
                target: Some(blob),
                added: false,
            })?;
        }
        Ok(())
    };

    for file in repo.store.files(b"") {
        let (path, state) = file?;
        if let Some(blob) = state.blob
            && !on_disk.contains(&path_digest(&path))
        {
            pending.push((path, blob));
            if pending.len() >= CHUNK {
                flush(&mut pending)?;
            }
        }
    }
    flush(&mut pending)
}

/// Walks the tree and reports every file that is on disk or should be.
pub fn scan(repo: &Repo, mode: Mode, on_item: &mut dyn FnMut(Item) -> Result<()>) -> Result<()> {
    let (found_tx, found_rx) = bounded::<Vec<Found>>(CHANNEL);
    let (work_tx, work_rx) = bounded::<Job>(CHANNEL * 4);
    let (done_tx, done_rx) = bounded::<Vec<Done>>(CHANNEL);

    let on_disk = thread::scope(|s| {
        let walker = s.spawn(move || walk(repo.root(), found_tx));
        let classifier = {
            let done_tx = done_tx.clone();
            s.spawn(move || classify(repo, mode, found_rx, work_tx, done_tx))
        };
        let workers: Vec<_> = (0..num_cpus::get())
            .map(|_| {
                let (work_rx, done_tx) = (work_rx.clone(), done_tx.clone());
                s.spawn(move || work(repo, mode, work_rx, done_tx))
            })
            .collect();
        drop(work_rx);
        drop(done_tx);

        // Dropping the receiver on the way out of a failed collect is what
        // stops the stages upstream.
        let collected = collect(repo, done_rx, on_item);

        let join =
            |r: thread::Result<Result<()>>| r.map_err(|_| anyhow!("a scan stage panicked"))?;
        let on_disk = classifier
            .join()
            .map_err(|_| anyhow!("a scan stage panicked"))?;
        for worker in workers {
            join(worker.join())?;
        }
        join(walker.join())?;
        collected?;
        on_disk
    })
    .context("scanning")?;

    missing(repo, &on_disk, on_item)
}
