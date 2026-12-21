//! The one database a repository has.
//!
//! Everything lives in a single RocksDB, one column family per table. A commit
//! is one write batch: the log entries, the state they reduce to and the
//! version vector land together or not at all, so there is nothing to
//! reconcile after a crash and no reducer to catch up on open.

use crate::model::{
    BlobId, BlobState, Entry, Event, FileState, RelPath, RepoId, RepoState, Seen, Stamp,
    VersionVector, blob_key,
};
use anyhow::{Context, Result, bail};
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamily, ColumnFamilyDescriptor, DB, DBCompressionType,
    Direction, IteratorMode, Options, WriteBatch, WriteBufferManager,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

/// The log itself: `origin ++ seq` -> `(hlc, event)`.
const LOG: &str = "log";
/// Reduced: path -> [`FileState`].
const FILES: &str = "files";
/// Reduced: `blob ++ repo` -> [`BlobState`].
const BLOBS: &str = "blobs";
/// Reduced: `repo ++ name` -> the blob a store keeps under that name.
const NAMES: &str = "names";
/// Reduced: repo -> [`RepoState`].
const REPOS: &str = "repos";
/// Local: path -> [`Seen`].
const SEEN: &str = "seen";
/// origin -> the last of its events held here.
const VV: &str = "vv";
/// Local odds and ends: this repository's id, its clock, its remotes.
const META: &str = "meta";

/// Reduced: `blob ++ path` for every current file - who refers to a blob.
const REFS: &str = "refs";
/// Working space for one command: whatever would otherwise have to be held
/// in memory per file. Emptied when the database is opened.
const SCRATCH: &str = "scratch";

const TABLES: [&str; 10] = [
    LOG, FILES, BLOBS, NAMES, REPOS, SEEN, VV, META, REFS, SCRATCH,
];

/// Memory the database may use for reading and for writing, whatever its
/// size: what a command needs does not grow with the number of files.
const BLOCK_CACHE: usize = 48 * 1024 * 1024;
const WRITE_BUFFERS: usize = 48 * 1024 * 1024;

const KEY_ID: &[u8] = b"id";
const KEY_HLC: &[u8] = b"hlc";
const REMOTE_PREFIX: &[u8] = b"remote/";

/// How many log entries travel together when a log is read out.
pub const CHUNK: usize = 4096;

fn enc<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    Ok(postcard::to_stdvec(v)?)
}

fn dec<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(postcard::from_bytes(bytes)?)
}

fn log_key(origin: &RepoId, seq: u64) -> [u8; 24] {
    let mut key = [0u8; 24];
    key[..16].copy_from_slice(&origin.0);
    key[16..].copy_from_slice(&seq.to_be_bytes());
    key
}

/// Names are looked up without regard to case, so that two which differ
/// only in case are never both used.
fn name_key(repo: &RepoId, name: &str) -> Vec<u8> {
    [&repo.0[..], name.to_ascii_lowercase().as_bytes()].concat()
}

fn ref_key(blob: &BlobId, path: &[u8]) -> Vec<u8> {
    [&blob.0[..], path].concat()
}

fn options() -> Options {
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.create_missing_column_families(true);
    opts.increase_parallelism(num_cpus::get().try_into().unwrap_or(4));
    opts.set_max_background_jobs(4);
    opts.set_bytes_per_sync(8 * 1024 * 1024);
    // All tables together, not each - and a writer that gets ahead of the
    // flushing waits for it rather than piling up more.
    let buffers = WriteBufferManager::new_write_buffer_manager(WRITE_BUFFERS, true);
    opts.set_write_buffer_manager(&buffers);
    opts.set_max_open_files(256);
    opts
}

fn table_options(cache: &Cache) -> Options {
    let mut block = BlockBasedOptions::default();
    block.set_bloom_filter(10.0, false);
    block.set_block_cache(cache);
    block.set_cache_index_and_filter_blocks(true);
    block.set_block_size(16 * 1024);

    let mut opts = Options::default();
    opts.set_block_based_table_factory(&block);
    opts.set_compression_type(DBCompressionType::Lz4);
    opts.set_level_compaction_dynamic_level_bytes(true);
    opts.set_write_buffer_size(16 * 1024 * 1024);
    opts
}

/// Keys and values of the working space.
pub type Rows = Vec<(Vec<u8>, Vec<u8>)>;

/// The state only the single writer touches.
struct Writer {
    vv: HashMap<RepoId, u64>,
    hlc: u64,
}

pub struct Store {
    db: DB,
    id: RepoId,
    writer: Mutex<Writer>,
}

impl Drop for Store {
    fn drop(&mut self) {
        // Commits go through the write-ahead log without an fsync each; one
        // at the end makes the whole command durable.
        let _ = self.db.flush_wal(true);
    }
}

impl Store {
    pub fn create(path: &Path, id: RepoId) -> Result<Self> {
        if path.exists() {
            bail!("{} already exists", path.display());
        }
        let store = Self::open_with(path, Some(id))?;
        Ok(store)
    }

    pub fn open(path: &Path) -> Result<Self> {
        if !path.exists() {
            bail!("no repository database at {}", path.display());
        }
        Self::open_with(path, None)
    }

    fn open_with(path: &Path, new_id: Option<RepoId>) -> Result<Self> {
        let cache = Cache::new_lru_cache(BLOCK_CACHE);
        let tables = TABLES
            .iter()
            .map(|name| ColumnFamilyDescriptor::new(*name, table_options(&cache)));
        let db = DB::open_cf_descriptors(&options(), path, tables)
            .with_context(|| format!("opening {}", path.display()))?;

        let meta = db.cf_handle(META).context("meta table")?;
        let id = match (db.get_cf(meta, KEY_ID)?, new_id) {
            (Some(bytes), _) => dec(&bytes)?,
            (None, Some(id)) => {
                db.put_cf(meta, KEY_ID, enc(&id)?)?;
                id
            }
            (None, None) => bail!("{} holds no repository", path.display()),
        };
        let hlc = match db.get_cf(meta, KEY_HLC)? {
            Some(bytes) => dec(&bytes)?,
            None => 0,
        };
        let mut vv = HashMap::new();
        for item in db.iterator_cf(db.cf_handle(VV).context("vv table")?, IteratorMode::Start) {
            let (k, v) = item?;
            vv.insert(dec::<RepoId>(&k)?, dec::<u64>(&v)?);
        }

        let store = Self {
            db,
            id,
            writer: Mutex::new(Writer { vv, hlc }),
        };
        store.scratch_clear()?;
        Ok(store)
    }

    pub fn id(&self) -> RepoId {
        self.id
    }

    fn cf(&self, name: &str) -> &ColumnFamily {
        self.db.cf_handle(name).expect("every table is opened")
    }

    fn lookup<T: DeserializeOwned, K: AsRef<[u8]>>(
        &self,
        table: &str,
        keys: &[K],
    ) -> Result<Vec<Option<T>>> {
        self.db
            .batched_multi_get_cf(self.cf(table), keys.iter(), false)
            .into_iter()
            .map(|r| match r? {
                Some(bytes) => Ok(Some(dec(&bytes)?)),
                None => Ok(None),
            })
            .collect()
    }

    // ---- writing ---------------------------------------------------------

    /// Records events that happened here, together with what was learned
    /// about the files on disk while producing them.
    pub fn append(&self, events: Vec<Event>, seen: &[(RelPath, Seen)]) -> Result<()> {
        let mut w = self.writer.lock().expect("writer lock");
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
            << 16;
        let mut hlc = w.hlc.max(now);
        let mut seq = w.vv.get(&self.id).copied().unwrap_or(0);
        let entries: Vec<Entry> = events
            .into_iter()
            .map(|event| {
                hlc += 1;
                seq += 1;
                Entry {
                    origin: self.id,
                    seq,
                    hlc,
                    event,
                }
            })
            .collect();

        let mut batch = WriteBatch::default();
        for (path, s) in seen {
            batch.put_cf(self.cf(SEEN), path, enc(s)?);
        }
        self.commit(&mut w, &entries, batch)?;
        Ok(())
    }

    /// Takes in entries from another repository's log. Entries already held
    /// are skipped, so the same batch may arrive any number of times; an
    /// entry that would leave a gap in its origin's sequence is refused.
    pub fn apply(&self, entries: &[Entry]) -> Result<usize> {
        let mut w = self.writer.lock().expect("writer lock");
        self.commit(&mut w, entries, WriteBatch::default())
    }

    pub fn put_seen(&self, seen: &[(RelPath, Seen)]) -> Result<()> {
        let mut batch = WriteBatch::default();
        for (path, s) in seen {
            batch.put_cf(self.cf(SEEN), path, enc(s)?);
        }
        Ok(self.db.write(batch)?)
    }

    pub fn forget_seen(&self, paths: &[RelPath]) -> Result<()> {
        let mut batch = WriteBatch::default();
        for path in paths {
            batch.delete_cf(self.cf(SEEN), path);
        }
        Ok(self.db.write(batch)?)
    }

    fn commit(&self, w: &mut Writer, entries: &[Entry], mut batch: WriteBatch) -> Result<usize> {
        // Which entries are new, and do they continue their origin's log?
        let mut vv: HashMap<RepoId, u64> = HashMap::new();
        let mut accepted: Vec<&Entry> = Vec::with_capacity(entries.len());
        let mut hlc = w.hlc;
        for e in entries {
            let have = match vv.get(&e.origin) {
                Some(seq) => *seq,
                None => w.vv.get(&e.origin).copied().unwrap_or(0),
            };
            if e.seq <= have {
                continue;
            }
            if e.seq != have + 1 {
                bail!(
                    "log of {} has a gap: holding {have}, offered {}",
                    e.origin,
                    e.seq
                );
            }
            vv.insert(e.origin, e.seq);
            hlc = hlc.max(e.hlc);
            accepted.push(e);
        }

        // The current state of every key these entries write - one batched
        // read per table instead of a read per entry.
        let mut files: HashMap<&[u8], Option<(Stamp, Option<BlobId>)>> = HashMap::new();
        let mut blobs: HashMap<[u8; 48], Option<Stamp>> = HashMap::new();
        let mut repos: HashMap<RepoId, Option<Stamp>> = HashMap::new();
        for e in &accepted {
            match &e.event {
                Event::Add { path, blob, .. } => {
                    files.insert(path, None);
                    blobs.insert(blob_key(blob, &e.origin), None);
                }
                Event::File { path, .. } => {
                    files.insert(path, None);
                }
                Event::Blob { repo, blob, .. } => {
                    blobs.insert(blob_key(blob, repo), None);
                }
                Event::Repo { repo, .. } => {
                    repos.insert(*repo, None);
                }
            }
        }
        {
            let keys: Vec<&[u8]> = files.keys().copied().collect();
            let found: Vec<Option<FileState>> = self.lookup(FILES, &keys)?;
            for (k, v) in keys.into_iter().zip(found) {
                files.insert(k, v.map(|s| (s.stamp, s.blob)));
            }
            let keys: Vec<[u8; 48]> = blobs.keys().copied().collect();
            let found: Vec<Option<BlobState>> = self.lookup(BLOBS, &keys)?;
            for (k, v) in keys.into_iter().zip(found) {
                blobs.insert(k, v.map(|s| s.stamp));
            }
            let keys: Vec<RepoId> = repos.keys().copied().collect();
            let found: Vec<Option<RepoState>> = self.lookup(REPOS, &keys)?;
            for (k, v) in keys.into_iter().zip(found) {
                repos.insert(k, v.map(|s| s.stamp));
            }
        }

        // Append and reduce. The newest stamp wins a key; everything else
        // only goes to the log.
        fn wins(current: &mut Option<Stamp>, stamp: Stamp) -> bool {
            if current.is_some_and(|c| c >= stamp) {
                return false;
            }
            *current = Some(stamp);
            true
        }
        for e in &accepted {
            let stamp = e.stamp();
            batch.put_cf(
                self.cf(LOG),
                log_key(&e.origin, e.seq),
                enc(&(e.hlc, &e.event))?,
            );
            let (file, blob) = match &e.event {
                Event::Add { path, blob, size } => (
                    Some((path, Some(*blob))),
                    Some((e.origin, *blob, *size, true, &None)),
                ),
                Event::File { path, blob } => (Some((path, *blob)), None),
                Event::Blob {
                    repo,
                    blob,
                    size,
                    present,
                    at,
                } => (None, Some((*repo, *blob, *size, *present, at))),
                Event::Repo { repo, name } => {
                    if wins(repos.get_mut(repo).expect("looked up"), stamp) {
                        let state = RepoState {
                            stamp,
                            name: name.clone(),
                        };
                        batch.put_cf(self.cf(REPOS), repo.0, enc(&state)?);
                    }
                    (None, None)
                }
            };
            if let Some((path, blob)) = file {
                let current = files.get_mut(path.as_slice()).expect("looked up");
                if current.is_none_or(|(c, _)| c < stamp) {
                    // The index of who refers to a blob follows the file.
                    if let Some((_, Some(old))) = current {
                        batch.delete_cf(self.cf(REFS), ref_key(old, path));
                    }
                    if let Some(new) = blob {
                        batch.put_cf(self.cf(REFS), ref_key(&new, path), []);
                    }
                    *current = Some((stamp, blob));
                    batch.put_cf(self.cf(FILES), path, enc(&FileState { stamp, blob })?);
                }
            }
            if let Some((repo, blob, size, present, at)) = blob {
                let key = blob_key(&blob, &repo);
                if wins(blobs.get_mut(&key).expect("looked up"), stamp) {
                    let state = BlobState {
                        stamp,
                        size,
                        present,
                        at: at.clone(),
                    };
                    batch.put_cf(self.cf(BLOBS), key, enc(&state)?);
                }
                // A name, once used, stays used: nothing is ever uploaded
                // over it, whatever became of the blob.
                if let (true, Some(place)) = (present, at) {
                    batch.put_cf(self.cf(NAMES), name_key(&repo, &place.name), blob.0);
                }
            }
        }

        for (origin, seq) in &vv {
            batch.put_cf(self.cf(VV), enc(origin)?, enc(seq)?);
        }
        if hlc != w.hlc {
            batch.put_cf(self.cf(META), KEY_HLC, enc(&hlc)?);
        }
        self.db.write(batch)?;

        // Only now is any of it true.
        w.vv.extend(vv);
        w.hlc = hlc;
        Ok(accepted.len())
    }

    // ---- reading ---------------------------------------------------------

    pub fn version_vector(&self) -> VersionVector {
        let w = self.writer.lock().expect("writer lock");
        w.vv.iter().map(|(k, v)| (*k, *v)).collect()
    }

    /// Every entry held here that a repository at `theirs` lacks, in chunks,
    /// each origin's entries in order.
    pub fn events_since(
        &self,
        theirs: &VersionVector,
        sink: &mut dyn FnMut(Vec<Entry>) -> Result<()>,
    ) -> Result<()> {
        let mut chunk = Vec::new();
        for (origin, have) in self.version_vector() {
            let from = theirs.get(&origin).copied().unwrap_or(0) + 1;
            if from > have {
                continue;
            }
            let start = log_key(&origin, from);
            let mode = IteratorMode::From(&start, Direction::Forward);
            for item in self.db.iterator_cf(self.cf(LOG), mode) {
                let (k, v) = item?;
                if k.len() != 24 || k[..16] != origin.0 {
                    break;
                }
                let seq = u64::from_be_bytes(k[16..].try_into().expect("8 bytes"));
                if seq > have {
                    break;
                }
                let (hlc, event): (u64, Event) = dec(&v)?;
                chunk.push(Entry {
                    origin,
                    seq,
                    hlc,
                    event,
                });
                if chunk.len() >= CHUNK {
                    sink(std::mem::take(&mut chunk))?;
                }
            }
        }
        if !chunk.is_empty() {
            sink(chunk)?;
        }
        Ok(())
    }

    /// The files table from `from` on, tombstones included.
    pub fn files<'a>(
        &'a self,
        from: &[u8],
    ) -> impl Iterator<Item = Result<(RelPath, FileState)>> + 'a {
        self.db
            .iterator_cf(self.cf(FILES), IteratorMode::From(from, Direction::Forward))
            .map(|item| {
                let (k, v) = item?;
                Ok((k.into_vec(), dec(&v)?))
            })
    }

    pub fn get_files<K: AsRef<[u8]>>(&self, paths: &[K]) -> Result<Vec<Option<FileState>>> {
        self.lookup(FILES, paths)
    }

    pub fn get_seen<K: AsRef<[u8]>>(&self, paths: &[K]) -> Result<Vec<Option<Seen>>> {
        self.lookup(SEEN, paths)
    }

    pub fn get_blobs(&self, keys: &[(BlobId, RepoId)]) -> Result<Vec<Option<BlobState>>> {
        let keys: Vec<[u8; 48]> = keys.iter().map(|(b, r)| blob_key(b, r)).collect();
        self.lookup(BLOBS, &keys)
    }

    /// Whether `repo` holds each of `blobs`, and how large each is.
    pub fn held(&self, repo: &RepoId, blobs: &[BlobId]) -> Result<Vec<Option<u64>>> {
        let keys: Vec<[u8; 48]> = blobs.iter().map(|b| blob_key(b, repo)).collect();
        let states: Vec<Option<BlobState>> = self.lookup(BLOBS, &keys)?;
        Ok(states
            .into_iter()
            .map(|s| s.filter(|s| s.present).map(|s| s.size))
            .collect())
    }

    /// The blob `repo`, a store, keeps under each of `names`.
    pub fn named(&self, repo: &RepoId, names: &[String]) -> Result<Vec<Option<BlobId>>> {
        let keys: Vec<Vec<u8>> = names.iter().map(|n| name_key(repo, n)).collect();
        self.db
            .batched_multi_get_cf(self.cf(NAMES), keys.iter(), false)
            .into_iter()
            .map(|r| match r? {
                Some(bytes) => Ok(Some(BlobId(bytes[..].try_into().context("blob id")?))),
                None => Ok(None),
            })
            .collect()
    }

    /// Every blob `repo` is recorded as holding, a chunk at a time.
    pub fn blobs_of(
        &self,
        repo: &RepoId,
        each: &mut dyn FnMut(Vec<(BlobId, BlobState)>) -> Result<()>,
    ) -> Result<()> {
        let mut chunk = Vec::with_capacity(CHUNK);
        for item in self.db.iterator_cf(self.cf(BLOBS), IteratorMode::Start) {
            let (k, v) = item?;
            if k.len() == 48 && k[32..] == repo.0 {
                let state: BlobState = dec(&v)?;
                if state.present {
                    chunk.push((BlobId(k[..32].try_into().expect("32 bytes")), state));
                    if chunk.len() >= CHUNK {
                        each(std::mem::replace(&mut chunk, Vec::with_capacity(CHUNK)))?;
                    }
                }
            }
        }
        each(chunk)
    }

    /// Whether any current file refers to each of `blobs`.
    pub fn referenced(&self, blobs: &[BlobId]) -> Result<Vec<bool>> {
        let mut iter = self.db.raw_iterator_cf(self.cf(REFS));
        blobs
            .iter()
            .map(|blob| {
                iter.seek(blob.0);
                iter.status()?;
                Ok(iter.key().is_some_and(|k| k.starts_with(&blob.0)))
            })
            .collect()
    }

    /// The paths of the current files that refer to `blob`, in order.
    pub fn refs<'a>(&'a self, blob: &BlobId) -> impl Iterator<Item = Result<RelPath>> + 'a {
        let blob = *blob;
        self.db
            .iterator_cf(
                self.cf(REFS),
                IteratorMode::From(&blob.0, Direction::Forward),
            )
            .map(|item| Ok(item?.0))
            .take_while(move |key: &Result<Box<[u8]>>| {
                key.as_ref().map_or(true, |k| k.starts_with(&blob.0))
            })
            .map(|key| Ok(key?[32..].to_vec()))
    }

    /// Every blob a current file refers to, each once, a chunk at a time.
    pub fn referenced_blobs(&self, each: &mut dyn FnMut(Vec<BlobId>) -> Result<()>) -> Result<()> {
        let mut chunk: Vec<BlobId> = Vec::with_capacity(CHUNK);
        let mut last = None;
        for item in self.db.iterator_cf(self.cf(REFS), IteratorMode::Start) {
            let (k, _) = item?;
            let blob = BlobId(k[..32].try_into().context("refs key")?);
            if last != Some(blob) {
                last = Some(blob);
                chunk.push(blob);
                if chunk.len() >= CHUNK {
                    each(std::mem::replace(&mut chunk, Vec::with_capacity(CHUNK)))?;
                }
            }
        }
        each(chunk)
    }

    /// The size of a blob, if anyone was ever recorded as holding it.
    pub fn size_of(&self, blob: &BlobId) -> Result<Option<u64>> {
        let mode = IteratorMode::From(&blob.0, Direction::Forward);
        match self.db.iterator_cf(self.cf(BLOBS), mode).next() {
            Some(item) => {
                let (k, v) = item?;
                let found = k.len() == 48 && k[..32] == blob.0;
                Ok(found
                    .then(|| dec::<BlobState>(&v).map(|s| s.size))
                    .transpose()?)
            }
            None => Ok(None),
        }
    }

    // ---- working space ---------------------------------------------------

    pub fn scratch_clear(&self) -> Result<()> {
        Ok(self
            .db
            .delete_range_cf(self.cf(SCRATCH), &[][..], &[0xff; 9][..])?)
    }

    pub fn scratch_put(&self, items: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        let mut batch = WriteBatch::default();
        for (k, v) in items {
            batch.put_cf(self.cf(SCRATCH), k, v);
        }
        // Nothing here outlives the command, so nothing is logged for it.
        let mut options = rocksdb::WriteOptions::default();
        options.disable_wal(true);
        Ok(self.db.write_opt(batch, &options)?)
    }

    /// Everything in the working space whose key starts with `prefix`, in
    /// key order, a chunk at a time, the prefix taken off.
    pub fn scratch_scan(
        &self,
        prefix: &[u8],
        each: &mut dyn FnMut(Rows) -> Result<()>,
    ) -> Result<()> {
        let mut chunk = Vec::new();
        let mode = IteratorMode::From(prefix, Direction::Forward);
        for item in self.db.iterator_cf(self.cf(SCRATCH), mode) {
            let (k, v) = item?;
            let Some(rest) = k.strip_prefix(prefix) else {
                break;
            };
            chunk.push((rest.to_vec(), v.into_vec()));
            if chunk.len() >= CHUNK {
                each(std::mem::take(&mut chunk))?;
            }
        }
        each(chunk)
    }

    pub fn scratch_get<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<Vec<Option<Vec<u8>>>> {
        self.db
            .batched_multi_get_cf(self.cf(SCRATCH), keys.iter(), false)
            .into_iter()
            .map(|r| Ok(r?.map(|bytes| bytes.to_vec())))
            .collect()
    }

    /// The repositories that hold `blob`.
    pub fn holders(&self, blob: &BlobId) -> Result<Vec<RepoId>> {
        let mut holders = Vec::new();
        let mode = IteratorMode::From(&blob.0, Direction::Forward);
        for item in self.db.iterator_cf(self.cf(BLOBS), mode) {
            let (k, v) = item?;
            if k.len() != 48 || k[..32] != blob.0 {
                break;
            }
            if dec::<BlobState>(&v)?.present {
                holders.push(RepoId(k[32..].try_into().expect("16 bytes")));
            }
        }
        Ok(holders)
    }

    pub fn repo_names(&self) -> Result<HashMap<RepoId, String>> {
        let mut names = HashMap::new();
        for item in self.db.iterator_cf(self.cf(REPOS), IteratorMode::Start) {
            let (k, v) = item?;
            let id = RepoId(k[..].try_into().context("repo key")?);
            names.insert(id, dec::<RepoState>(&v)?.name);
        }
        Ok(names)
    }

    // ---- remotes ---------------------------------------------------------

    pub fn put_remote<T: Serialize>(&self, name: &str, spec: &T) -> Result<()> {
        let key = [REMOTE_PREFIX, name.as_bytes()].concat();
        Ok(self.db.put_cf(self.cf(META), key, enc(spec)?)?)
    }

    pub fn get_remote<T: DeserializeOwned>(&self, name: &str) -> Result<Option<T>> {
        let key = [REMOTE_PREFIX, name.as_bytes()].concat();
        match self.db.get_cf(self.cf(META), key)? {
            Some(bytes) => Ok(Some(dec(&bytes)?)),
            None => Ok(None),
        }
    }

    pub fn remotes<T: DeserializeOwned>(&self) -> Result<Vec<(String, T)>> {
        let mut remotes = Vec::new();
        let mode = IteratorMode::From(REMOTE_PREFIX, Direction::Forward);
        for item in self.db.iterator_cf(self.cf(META), mode) {
            let (k, v) = item?;
            let Some(name) = k.strip_prefix(REMOTE_PREFIX) else {
                break;
            };
            remotes.push((String::from_utf8_lossy(name).into_owned(), dec(&v)?));
        }
        Ok(remotes)
    }
}
