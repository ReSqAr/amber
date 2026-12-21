//! A repository on disk: the tracked tree, and under `.amb` the database, the
//! blob store, a staging area and the logs.

use crate::model::{BlobId, Event, Info, RelPath, RepoId, Seen};
use crate::store::Store;
use crate::ui::Ui;
use anyhow::{Context, Result, bail};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub const DIR: &str = ".amb";
const BUFFER: usize = 1024 * 1024;

pub fn rel_path(bytes: &[u8]) -> &Path {
    Path::new(OsStr::from_bytes(bytes))
}

pub fn display(bytes: &[u8]) -> std::path::Display<'_> {
    rel_path(bytes).display()
}

/// A file's size and modification time, as [`Seen`] records them.
pub fn stat(meta: &fs::Metadata) -> (u64, i64) {
    (meta.len(), meta.mtime() * 1_000_000_000 + meta.mtime_nsec())
}

pub fn hash_file(path: &Path) -> Result<(BlobId, u64)> {
    hash_file_watched(path, &|_| {})
}

/// Hashes a file, telling `read` of the bytes as they are read.
pub fn hash_file_watched(path: &Path, read: &dyn Fn(u64)) -> Result<(BlobId, u64)> {
    let mut file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; BUFFER];
    let mut size = 0u64;
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        size += n as u64;
        read(n as u64);
    }
    Ok((BlobId(*hasher.finalize().as_bytes()), size))
}

fn set_readonly(path: &Path) -> io::Result<()> {
    let mut permissions = fs::metadata(path)?.permissions();
    if !permissions.readonly() {
        permissions.set_readonly(true);
        fs::set_permissions(path, permissions)?;
    }
    Ok(())
}

/// Runs `work` on every item, on up to `threads` threads, stopping at the
/// first failure.
pub fn parallel<T: Sync>(
    threads: usize,
    items: &[T],
    work: impl Fn(&T) -> Result<()> + Sync,
) -> Result<()> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..threads.clamp(1, items.len().max(1)))
            .map(|_| {
                s.spawn(|| {
                    while !failed.load(Ordering::Relaxed) {
                        let Some(item) = items.get(next.fetch_add(1, Ordering::Relaxed)) else {
                            break;
                        };
                        if let Err(e) = work(item) {
                            failed.store(true, Ordering::Relaxed);
                            return Err(e);
                        }
                    }
                    Ok(())
                })
            })
            .collect();
        let mut result = Ok(());
        for handle in handles {
            let joined = handle.join().expect("worker panicked");
            if result.is_ok() {
                result = joined;
            }
        }
        result
    })
}

/// The blob store of a repository: files named by the hash of their content.
/// Needs no database, so several processes may work on it at once.
pub struct Blobs {
    dir: PathBuf,
    /// Cleared the first time the filesystem refuses a reflink, so that it is
    /// asked once rather than once per file.
    reflinks: AtomicBool,
    staged: AtomicU64,
    /// Whether the staging area has been made.
    staging: std::sync::Mutex<bool>,
}

impl Blobs {
    /// The blob store of the repository at `root`.
    pub fn open(root: &Path) -> Result<Self> {
        let dir = root.join(DIR);
        if !dir.is_dir() {
            bail!("the repository is not initialised");
        }
        fs::create_dir_all(dir.join("blobs"))?;
        Ok(Self {
            dir,
            reflinks: AtomicBool::new(true),
            staged: AtomicU64::new(0),
            staging: std::sync::Mutex::new(false),
        })
    }

    pub fn path(&self, blob: &BlobId) -> PathBuf {
        let hex = blob.to_string();
        self.dir
            .join("blobs")
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(&hex[4..])
    }

    /// A name nothing else is using, for a file on its way in.
    pub fn staging_path(&self) -> Result<PathBuf> {
        let dir = self.dir.join("staging");
        // Made on first use, and everyone who arrives meanwhile waits for it.
        let mut made = self.staging.lock().expect("staging");
        if !*made {
            fs::create_dir_all(&dir)?;
            *made = true;
        }
        drop(made);
        let n = self.staged.fetch_add(1, Ordering::Relaxed);
        Ok(dir.join(format!("{}.{n}", std::process::id())))
    }

    /// Removes what an interrupted run left in the staging area, and the
    /// area itself if nothing remains. Only files a day old are taken for
    /// leftovers: another process may be moving blobs in right now.
    pub fn tidy(&self) {
        let dir = self.dir.join("staging");
        let stale = |entry: &fs::DirEntry| {
            let modified = entry.metadata().and_then(|m| m.modified()).ok()?;
            Some(modified.elapsed().ok()? > std::time::Duration::from_secs(24 * 60 * 60))
        };
        for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
            if stale(&entry) == Some(true) {
                let _ = fs::remove_file(entry.path());
            }
        }
        let _ = fs::remove_dir(dir);
    }

    /// Share content between the tree and the store by hard link only,
    /// without trying a reflink first.
    pub fn hard_links_only(&self) {
        self.reflinks.store(false, Ordering::Relaxed);
    }

    /// Makes the file at `path` stand on its own: if it shares its content
    /// with a blob by hard link, it becomes a copy, so that writing to it
    /// later cannot reach into the store.
    pub fn detach(&self, path: &Path) -> Result<()> {
        if fs::symlink_metadata(path)?.nlink() > 1 {
            let staged = self.staging_path()?;
            fs::copy(path, &staged)?;
            fs::rename(&staged, path)?;
        }
        let mut permissions = fs::metadata(path)?.permissions();
        permissions.set_mode(permissions.mode() | 0o200);
        Ok(fs::set_permissions(path, permissions)?)
    }

    /// Makes `to` share `from`'s content without copying it. Fails with
    /// `AlreadyExists` if `to` is taken.
    fn link(&self, from: &Path, to: &Path) -> io::Result<()> {
        if self.reflinks.load(Ordering::Relaxed) {
            match reflink_copy::reflink(from, to) {
                Ok(()) => return Ok(()),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Err(e),
                Err(_) => self.reflinks.store(false, Ordering::Relaxed),
            }
        }
        fs::hard_link(from, to)
    }

    /// Moves a verified, staged file into place.
    fn accept(&self, blob: &BlobId, staged: &Path) -> Result<()> {
        set_readonly(staged)?;
        let path = self.path(blob);
        fs::create_dir_all(path.parent().expect("blob has a parent"))?;
        Ok(fs::rename(staged, &path)?)
    }

    /// Takes the content of a file in the tree into the store. Two files with
    /// the same content may arrive at once; whichever links first wins and
    /// the other finds the blob already there.
    pub fn store_file(&self, path: &Path, blob: &BlobId) -> Result<()> {
        set_readonly(path)?;
        let blob_path = self.path(blob);
        if blob_path.exists() {
            return Ok(());
        }
        fs::create_dir_all(blob_path.parent().expect("blob has a parent"))?;
        match self.link(path, &blob_path) {
            Ok(()) => Ok(set_readonly(&blob_path)?),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) => Err(e).with_context(|| format!("storing {}", path.display())),
        }
    }

    /// Takes a blob in from a stream, keeping it only if it is what it is
    /// said to be.
    pub fn ingest(&self, blob: &BlobId, size: u64, src: &mut dyn Read) -> Result<()> {
        let staged = self.staging_path()?;
        let result = (|| {
            let mut file = File::create(&staged)?;
            let mut hasher = blake3::Hasher::new();
            let mut buffer = vec![0u8; BUFFER.min(size.max(1) as usize)];
            let mut left = size;
            while left > 0 {
                let want = buffer.len().min(left as usize);
                src.read_exact(&mut buffer[..want])?;
                hasher.update(&buffer[..want]);
                file.write_all(&buffer[..want])?;
                left -= want as u64;
            }
            drop(file);
            let actual = BlobId(*hasher.finalize().as_bytes());
            if actual != *blob {
                bail!("blob {blob} failed to be verified: received {actual}");
            }
            self.accept(blob, &staged)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&staged);
        }
        result
    }

    /// Takes in a blob that was downloaded to `staged`, keeping it only if it
    /// is what it is said to be.
    pub fn adopt(&self, blob: &BlobId, staged: &Path) -> Result<()> {
        let (actual, _) = hash_file(staged)?;
        if actual != *blob {
            let _ = fs::remove_file(staged);
            bail!("blob {blob} failed to be verified: received {actual}");
        }
        self.accept(blob, staged)
    }

    /// Takes a blob in from another repository on this machine: shared if the
    /// filesystem allows, copied and verified if not.
    pub fn ingest_path(&self, blob: &BlobId, size: u64, src: &Path) -> Result<()> {
        let blob_path = self.path(blob);
        if blob_path.exists() {
            return Ok(());
        }
        fs::create_dir_all(blob_path.parent().expect("blob has a parent"))?;
        match self.link(src, &blob_path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            Err(_) => self.ingest(blob, size, &mut File::open(src)?),
        }
    }

    /// Takes a blob in from a file that is not amber's: a reflink if the
    /// filesystem can, a verified copy if not. Never a hard link - the file
    /// stays its owner's to change or delete.
    pub fn ingest_foreign(&self, blob: &BlobId, size: u64, src: &Path) -> Result<()> {
        let blob_path = self.path(blob);
        if blob_path.exists() {
            return Ok(());
        }
        if self.reflinks.load(Ordering::Relaxed) {
            let staged = self.staging_path()?;
            match reflink_copy::reflink(src, &staged) {
                Ok(()) => return self.accept(blob, &staged),
                Err(_) => self.reflinks.store(false, Ordering::Relaxed),
            }
        }
        self.ingest(blob, size, &mut File::open(src)?)
    }

    /// Takes a blob that turned out not to be what its name says out of the
    /// store, without destroying what may be the only copy of something.
    pub fn quarantine(&self, blob: &BlobId) -> Result<()> {
        let dir = self.dir.join("quarantine");
        fs::create_dir_all(&dir)?;
        match fs::rename(self.path(blob), dir.join(blob.to_string())) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    }
}

pub struct Repo {
    root: PathBuf,
    pub store: Store,
    pub blobs: Blobs,
    pub ui: Ui,
}

impl Repo {
    pub fn init(root: &Path, name: &str) -> Result<Self> {
        let dir = root.join(DIR);
        if dir.exists() {
            bail!("the repository is already initialised");
        }
        fs::create_dir_all(&dir)?;
        let id = RepoId(*uuid::Uuid::new_v4().as_bytes());
        let store = Store::create(&dir.join("db"), id)?;
        store.append(
            vec![Event::Repo {
                repo: id,
                name: name.to_string(),
            }],
            &[],
        )?;
        Self::with(root, store)
    }

    pub fn open(root: &Path) -> Result<Self> {
        let dir = root.join(DIR);
        if !dir.is_dir() {
            bail!("the repository is not initialised");
        }
        Self::with(root, Store::open(&dir.join("db"))?)
    }

    /// The root of the repository `dir` is in.
    pub fn find_root(dir: &Path) -> Result<PathBuf> {
        let mut at = Some(dir);
        while let Some(candidate) = at {
            if candidate.join(DIR).is_dir() {
                return Ok(candidate.to_path_buf());
            }
            at = candidate.parent();
        }
        bail!("the repository is not initialised");
    }

    fn with(root: &Path, store: Store) -> Result<Self> {
        Ok(Self {
            root: root.to_path_buf(),
            store,
            blobs: Blobs::open(root)?,
            ui: Ui::silent(),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn log_dir(root: &Path) -> PathBuf {
        root.join(DIR).join("logs")
    }

    pub fn id(&self) -> RepoId {
        self.store.id()
    }

    pub fn info(&self) -> Result<Info> {
        let id = self.id();
        let name = self.store.repo_names()?.remove(&id).unwrap_or_default();
        Ok(Info { id, name })
    }

    pub fn abs(&self, path: &[u8]) -> PathBuf {
        self.root.join(rel_path(path))
    }

    /// Turns a path the user typed into one relative to the repository root.
    pub fn rel(&self, cwd: &Path, path: &Path) -> Result<RelPath> {
        let abs = cwd.join(path);
        let mut parts = Vec::new();
        for c in abs.components() {
            match c {
                std::path::Component::ParentDir => {
                    parts.pop();
                }
                std::path::Component::CurDir => {}
                other => parts.push(other),
            }
        }
        let abs: PathBuf = parts.iter().collect();
        let rel = abs
            .strip_prefix(&self.root)
            .with_context(|| format!("{} is not part of the repository", path.display()))?;
        Ok(rel.as_os_str().as_bytes().to_vec())
    }

    pub fn blob_path(&self, blob: &BlobId) -> PathBuf {
        self.blobs.path(blob)
    }

    /// Puts a blob at `path` in the tree, replacing whatever is there in one
    /// step, and reports what a later scan will find there.
    pub fn materialise(&self, blob: &BlobId, path: &[u8]) -> Result<Seen> {
        let target = self.abs(path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let staged = self.blobs.staging_path()?;
        self.blobs
            .link(&self.blobs.path(blob), &staged)
            .with_context(|| format!("materialising {}", display(path)))?;
        fs::rename(&staged, &target)?;
        let (size, mtime_ns) = stat(&fs::symlink_metadata(&target)?);
        Ok(Seen {
            mtime_ns,
            size,
            blob: *blob,
        })
    }
}
