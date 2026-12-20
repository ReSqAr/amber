//! A repository on disk: the tracked tree, and under `.amb` the database, the
//! blob store and a staging area.

use crate::model::{BlobId, Event, Info, RelPath, RepoId, Seen};
use crate::store::Store;
use anyhow::{Context, Result, bail};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub const DIR: &str = ".amb";
const BUFFER: usize = 1024 * 1024;

pub struct Repo {
    root: PathBuf,
    pub store: Store,
    /// Cleared the first time the filesystem refuses a reflink, so that it is
    /// asked once rather than once per file.
    reflinks: AtomicBool,
    staged: AtomicU64,
}

pub fn rel_path(bytes: &[u8]) -> &Path {
    Path::new(OsStr::from_bytes(bytes))
}

pub fn display(bytes: &[u8]) -> std::path::Display<'_> {
    rel_path(bytes).display()
}

/// A file's size and modification time, as [`Seen`] records them.
pub fn stat(meta: &fs::Metadata) -> (u64, i64) {
    (
        meta.len(),
        meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
    )
}

pub fn hash_file(path: &Path) -> Result<(BlobId, u64)> {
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

impl Repo {
    pub fn init(root: &Path, name: &str) -> Result<Self> {
        let dir = root.join(DIR);
        if dir.exists() {
            bail!("the repository is already initialised");
        }
        fs::create_dir_all(dir.join("blobs"))?;
        fs::create_dir_all(dir.join("staging"))?;
        let id = RepoId(*uuid::Uuid::new_v4().as_bytes());
        let store = Store::create(&dir.join("db"), id)?;
        store.append(
            vec![Event::Repo {
                repo: id,
                name: name.to_string(),
            }],
            &[],
        )?;
        Ok(Self::with(root, store))
    }

    pub fn open(root: &Path) -> Result<Self> {
        let dir = root.join(DIR);
        if !dir.is_dir() {
            bail!("the repository is not initialised");
        }
        let store = Store::open(&dir.join("db"))?;
        fs::create_dir_all(dir.join("staging"))?;
        Ok(Self::with(root, store))
    }

    /// Opens the repository `dir` is in.
    pub fn find(dir: &Path) -> Result<Self> {
        let mut at = Some(dir);
        while let Some(candidate) = at {
            if candidate.join(DIR).is_dir() {
                return Self::open(candidate);
            }
            at = candidate.parent();
        }
        bail!("the repository is not initialised");
    }

    fn with(root: &Path, store: Store) -> Self {
        Self {
            root: root.to_path_buf(),
            store,
            reflinks: AtomicBool::new(true),
            staged: AtomicU64::new(0),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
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
        let hex = blob.to_string();
        self.root
            .join(DIR)
            .join("blobs")
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(&hex[4..])
    }

    pub fn staging_path(&self) -> PathBuf {
        let n = self.staged.fetch_add(1, Ordering::Relaxed);
        self.root
            .join(DIR)
            .join("staging")
            .join(format!("{}.{n}", std::process::id()))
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

    /// Takes the content of a file in the tree into the blob store. Two files
    /// with the same content may arrive at once; whichever links first wins
    /// and the other finds the blob already there.
    pub fn store_file(&self, path: &Path, blob: &BlobId) -> Result<()> {
        set_readonly(path)?;
        let blob_path = self.blob_path(blob);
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

    /// Puts a blob at `path` in the tree, replacing whatever is there in one
    /// step, and reports what a later scan will find there.
    pub fn materialise(&self, blob: &BlobId, path: &[u8]) -> Result<Seen> {
        let target = self.abs(path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let staged = self.staging_path();
        self.link(&self.blob_path(blob), &staged)
            .with_context(|| format!("materialising {}", display(path)))?;
        fs::rename(&staged, &target)?;
        let (size, mtime_ns) = stat(&fs::symlink_metadata(&target)?);
        Ok(Seen {
            mtime_ns,
            size,
            blob: *blob,
        })
    }

    /// Takes a blob in from a stream, keeping it only if it is what it is
    /// said to be.
    pub fn ingest(&self, blob: &BlobId, size: u64, src: &mut dyn Read) -> Result<()> {
        let staged = self.staging_path();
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
            set_readonly(&staged)?;
            let blob_path = self.blob_path(blob);
            fs::create_dir_all(blob_path.parent().expect("blob has a parent"))?;
            fs::rename(&staged, &blob_path)?;
            Ok(())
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
        set_readonly(staged)?;
        let blob_path = self.blob_path(blob);
        fs::create_dir_all(blob_path.parent().expect("blob has a parent"))?;
        Ok(fs::rename(staged, &blob_path)?)
    }

    /// Takes a blob in from another repository on this machine: shared if the
    /// filesystem allows, copied and verified if not.
    pub fn ingest_path(&self, blob: &BlobId, size: u64, src: &Path) -> Result<()> {
        let blob_path = self.blob_path(blob);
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
}
