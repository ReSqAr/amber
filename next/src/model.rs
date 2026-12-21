//! What is recorded, and how two records of the same thing are ordered.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RepoId(pub [u8; 16]);

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BlobId(pub [u8; 32]);

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

impl fmt::Display for RepoId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex(&self.0))
    }
}
impl fmt::Debug for RepoId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RepoId({})", &hex(&self.0)[..8])
    }
}
impl fmt::Display for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex(&self.0))
    }
}
impl fmt::Debug for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BlobId({})", &hex(&self.0)[..8])
    }
}

/// A file's path relative to the repository root, as the bytes the filesystem
/// holds - a name need not be UTF-8 to be tracked.
pub type RelPath = Vec<u8>;

/// Orders two writes to the same key, on any two repositories.
///
/// `hlc` is a hybrid logical clock: wall-clock milliseconds in the upper bits
/// and a counter below, never behind anything the writer has seen. Equal
/// clocks are told apart by who wrote, so every repository picks the same
/// winner whatever order the writes reach it in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Stamp {
    pub hlc: u64,
    pub origin: RepoId,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    /// The origin took a file in: `path` is `blob`, and the origin holds it.
    Add {
        path: RelPath,
        blob: BlobId,
        size: u64,
    },
    /// `path` is now `blob`, or gone.
    File { path: RelPath, blob: Option<BlobId> },
    /// Whether `repo` holds `blob` - and, for a store, under which name.
    Blob {
        repo: RepoId,
        blob: BlobId,
        size: u64,
        present: bool,
        at: Option<Place>,
    },
    /// What `repo` is called.
    Repo { repo: RepoId, name: String },
}

/// An event in a repository's log. `(origin, seq)` names it everywhere:
/// `seq` counts the origin's own events from 1 without gaps.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub origin: RepoId,
    pub seq: u64,
    pub hlc: u64,
    pub event: Event,
}

impl Entry {
    pub fn stamp(&self) -> Stamp {
        Stamp {
            hlc: self.hlc,
            origin: self.origin,
        }
    }
}

/// For each origin, how many of its events a repository holds. Because a log
/// has no gaps this one number per origin says exactly which events those are.
pub type VersionVector = BTreeMap<RepoId, u64>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileState {
    pub stamp: Stamp,
    /// `None` is a tombstone: it stays, so that an older write arriving later
    /// cannot bring the file back.
    pub blob: Option<BlobId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobState {
    pub stamp: Stamp,
    pub size: u64,
    pub present: bool,
    /// Where a store keeps the blob. A repository keeps blobs by id and
    /// records nothing here.
    pub at: Option<Place>,
}

/// Where a store keeps a blob.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Place {
    /// The name its file had when it was uploaded.
    pub name: String,
    /// What the store said identifies the object it took - an ETag. If the
    /// object is ever replaced, the store reports another one.
    pub tag: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoState {
    pub stamp: Stamp,
    pub name: String,
}

/// What a path held the last time its content was known. While the file's
/// size and modification time still match, it need not be hashed again.
/// Local to a repository - never synced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen {
    pub mtime_ns: i64,
    pub size: u64,
    pub blob: BlobId,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Info {
    pub id: RepoId,
    pub name: String,
}

pub fn blob_key(blob: &BlobId, repo: &RepoId) -> [u8; 48] {
    let mut key = [0u8; 48];
    key[..32].copy_from_slice(&blob.0);
    key[32..].copy_from_slice(&repo.0);
    key
}

impl AsRef<[u8]> for RepoId {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}
