//! A place that keeps named objects and does nothing else: a directory, or a
//! bucket in anything that speaks the S3 protocol.

use crate::credentials::S3Settings;
use crate::model::BlobId;
use crate::remote::TRANSFERS;
use crate::repo::{hash_file_watched, parallel};
use anyhow::{Context, Result, bail};
use futures::future::{self, Either};
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path as Key;
use object_store::{
    BackoffConfig, ClientOptions, MultipartUpload, ObjectStore, ObjectStoreExt, PutMode,
    PutOptions, PutPayload, PutResult, RetryConfig,
};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;

/// A key, the size of its object, and the tag the store gives it.
pub type Listed = (String, u64, Option<String>);
pub type Listing<'a> = dyn FnMut(Vec<Listed>) -> Result<()> + 'a;

/// What became of an upload.
#[derive(Debug, PartialEq, Eq)]
pub enum Put {
    /// The object is there now, under this tag if the store gives one.
    Stored(Option<String>),
    /// Something was there already. It was left alone.
    Exists,
}

/// What a transfer of several files tells its caller as it goes. Files are
/// referred to by their position in what was asked for.
pub enum Step {
    Started(usize),
    Moved(u64),
    Finished(usize),
}
pub type Watch<'a> = dyn Fn(Step) + Sync + 'a;

/// A tag as the store means it, without the dressing: quotes, and the mark
/// of a weak one.
fn tag(raw: Option<String>) -> Option<String> {
    let raw = raw?;
    let bare = raw.trim().trim_start_matches("W/").trim_matches('"');
    (!bare.is_empty()).then(|| bare.to_string())
}

const LIST_BATCH: usize = 1000;

pub trait Objects {
    /// The keys under `prefix`, and the size of each object, a batch at a
    /// time: a bucket can hold more names than should be kept in memory.
    fn list(&mut self, prefix: &str, each: &mut Listing) -> Result<()>;
    fn get(&mut self, key: &str) -> Result<Option<Vec<u8>>>;
    /// Stores `bytes` under `key`, over whatever is there.
    fn put(&mut self, key: &str, bytes: Vec<u8>) -> Result<()>;
    /// The size and tag of the object under `key`, if there is one.
    fn head(&mut self, key: &str) -> Result<Option<(u64, Option<String>)>>;
    /// Stores each file under its key - several at once where that helps -
    /// unless something is under that key already: nothing is ever written
    /// over.
    fn upload(&mut self, files: &[(String, PathBuf)], watch: &Watch) -> Result<Vec<Put>>;
    /// Fetches each key into its file.
    fn download(&mut self, files: &[(String, PathBuf)], watch: &Watch) -> Result<()>;
    /// Reads each object and tells what its content hashes to - nothing for
    /// a key that has no object.
    fn digest(&mut self, keys: &[String], watch: &Watch) -> Result<Vec<Option<BlobId>>>;
    /// Something the user should hear about the store, once.
    fn note(&mut self) -> Option<String> {
        None
    }
}

/// Runs `work` on every item, several at a time, and returns what it made
/// of each, in order.
fn each_of<T: Sync, R: Send>(
    items: &[T],
    watch: &Watch,
    work: impl Fn(&T) -> Result<R> + Sync,
) -> Result<Vec<R>> {
    let numbered: Vec<(usize, &T)> = items.iter().enumerate().collect();
    let made: Vec<Mutex<Option<R>>> = items.iter().map(|_| Mutex::new(None)).collect();
    parallel(TRANSFERS, &numbered, |(index, item)| {
        watch(Step::Started(*index));
        let result = work(item)?;
        *made[*index].lock().expect("made") = Some(result);
        watch(Step::Finished(*index));
        Ok(())
    })?;
    Ok(made
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .expect("made")
                .expect("every item was worked on")
        })
        .collect())
}

// ---- a directory ----------------------------------------------------------

pub struct Dir {
    root: PathBuf,
    staged: AtomicU64,
}

const INCOMING: &str = ".incoming.";

impl Dir {
    pub fn new(root: &Path) -> Result<Self> {
        fs::create_dir_all(root).with_context(|| format!("creating {}", root.display()))?;
        Ok(Self {
            root: root.to_path_buf(),
            staged: AtomicU64::new(0),
        })
    }

    /// Writes through a temporary name, so an object is there whole or not
    /// at all. With `over` it replaces what is there; without, it leaves it.
    fn place(
        &self,
        key: &str,
        over: bool,
        write: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<Put> {
        let target = self.root.join(key);
        if !over && target.symlink_metadata().is_ok() {
            return Ok(Put::Exists);
        }
        fs::create_dir_all(target.parent().expect("key has a parent"))?;
        let n = self.staged.fetch_add(1, Ordering::Relaxed);
        let staged = self
            .root
            .join(format!("{INCOMING}{}.{n}", std::process::id()));
        write(&staged)?;
        if over {
            fs::rename(&staged, &target)?;
            return Ok(Put::Stored(None));
        }
        // A link is made only if the name is free, whoever else is writing.
        let put = match fs::hard_link(&staged, &target) {
            Ok(()) => Put::Stored(None),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Put::Exists,
            // No links on this filesystem: the name was free a moment ago.
            Err(_) => {
                fs::rename(&staged, &target)?;
                return Ok(Put::Stored(None));
            }
        };
        fs::remove_file(&staged)?;
        Ok(put)
    }
}

impl Objects for Dir {
    fn list(&mut self, prefix: &str, each: &mut Listing) -> Result<()> {
        let mut keys = Vec::new();
        let mut dirs = vec![self.root.join(prefix)];
        while let Some(dir) = dirs.pop() {
            let entries = match fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for entry in entries {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    dirs.push(entry.path());
                } else if let Ok(rel) = entry.path().strip_prefix(&self.root)
                    && let Some(key) = rel.to_str()
                    && !key.starts_with(INCOMING)
                {
                    keys.push((key.to_string(), entry.metadata()?.len(), None));
                    if keys.len() >= LIST_BATCH {
                        each(std::mem::take(&mut keys))?;
                    }
                }
            }
        }
        each(keys)
    }

    fn get(&mut self, key: &str) -> Result<Option<Vec<u8>>> {
        match fs::read(self.root.join(key)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn put(&mut self, key: &str, bytes: Vec<u8>) -> Result<()> {
        self.place(key, true, |staged| fs::write(staged, &bytes))?;
        Ok(())
    }

    fn head(&mut self, key: &str) -> Result<Option<(u64, Option<String>)>> {
        match fs::metadata(self.root.join(key)) {
            Ok(meta) => Ok(Some((meta.len(), None))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn upload(&mut self, files: &[(String, PathBuf)], watch: &Watch) -> Result<Vec<Put>> {
        each_of(files, watch, |(key, path)| {
            self.place(key, false, |staged| copy(path, staged, watch))
                .with_context(|| format!("storing {key}"))
        })
    }

    fn download(&mut self, files: &[(String, PathBuf)], watch: &Watch) -> Result<()> {
        each_of(files, watch, |(key, path)| {
            copy(&self.root.join(key), path, watch).with_context(|| format!("fetching {key}"))
        })?;
        Ok(())
    }

    fn digest(&mut self, keys: &[String], watch: &Watch) -> Result<Vec<Option<BlobId>>> {
        each_of(keys, watch, |key| {
            let path = self.root.join(key);
            if !path.is_file() {
                return Ok(None);
            }
            Ok(Some(
                hash_file_watched(&path, &|n| watch(Step::Moved(n)))?.0,
            ))
        })
    }
}

/// Copies a file, telling how it goes.
fn copy(from: &Path, to: &Path, watch: &Watch) -> std::io::Result<()> {
    let mut source = fs::File::open(from)?;
    let mut target = fs::File::create(to)?;
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let n = source.read(&mut buffer)?;
        if n == 0 {
            return Ok(());
        }
        target.write_all(&buffer[..n])?;
        watch(Step::Moved(n as u64));
    }
}

// ---- a bucket -------------------------------------------------------------

/// How many requests are in flight at once. More than for files on a disk:
/// most of a small upload is waiting for the answer.
const REQUESTS: usize = 2 * TRANSFERS;
/// Files up to this size go up in one request; larger ones in parts of it,
/// this many of a file at once.
const PART: usize = 8 * 1024 * 1024;
const PARTS: usize = 4;

/// How long a request that sends data may take at most. Requests carrying
/// data are held to [`REQUESTS`] at once, files and parts together, so each
/// gets its share of the line: 16 parts of 8 MiB in 10 minutes is 1.8 Mbit/s.
const SEND_TIMEOUT: Duration = Duration::from_secs(10 * 60);
/// How long a request that fetches data may go without receiving anything.
/// A download is held to nothing else: a large file on a slow line takes what
/// it takes, and an interrupted one goes on from where it broke off.
const STALL_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a request is tried again for. A store checks a signature's age
/// when a request arrives and refuses one older than 15 minutes, and a
/// request is retried with its first signature. A download that goes on from
/// where it broke off is a new request.
const RETRY_FOR: Duration = Duration::from_secs(12 * 60);

/// Retries that wait out an outage of a few minutes: a router restarting, a
/// line dropping. The time between tries grows to 30 s; the store is not
/// asked more than about 40 times.
fn patient(retry_for: Duration) -> RetryConfig {
    RetryConfig {
        max_retries: 100,
        retry_timeout: retry_for,
        backoff: BackoffConfig {
            init_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            base: 3.,
        },
    }
}

pub struct S3 {
    /// For what sends data, and for what fetches it.
    sender: AmazonS3,
    fetcher: AmazonS3,
    prefix: String,
    runtime: tokio::runtime::Runtime,
    guard: Guard,
    sending: Semaphore,
}

/// Whether uploads are still sent "only if absent", and what there is to
/// tell about it.
struct Guard {
    conditional: AtomicBool,
    note: Mutex<Option<String>>,
}

impl S3 {
    /// `url` is `s3://bucket/prefix`. Endpoint, region and keys come from
    /// `settings` and from nowhere else.
    pub fn new(url: &str, settings: &S3Settings) -> Result<Self> {
        let rest = url
            .strip_prefix("s3://")
            .context("expected s3://bucket/prefix")?;
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        if bucket.is_empty() {
            bail!("expected s3://bucket/prefix");
        }
        let prefix = match prefix.trim_matches('/') {
            "" => String::new(),
            p => format!("{p}/"),
        };
        // Built from the settings alone - never from the environment.
        let client = |options: ClientOptions, retry: RetryConfig| {
            AmazonS3Builder::new()
                .with_bucket_name(bucket)
                .with_endpoint(&settings.endpoint)
                .with_region(&settings.region)
                .with_access_key_id(&settings.access_key_id)
                .with_secret_access_key(&settings.secret_access_key)
                .with_client_options(options.with_connect_timeout(Duration::from_secs(10)))
                .with_retry(retry)
                // After the client options, which would reset it.
                .with_allow_http(settings.endpoint.starts_with("http://"))
                .build()
        };
        // No stall timeout here: the HTTP client counts it from when a
        // request starts, not from when it last moved, so it would end every
        // part that takes longer to send. A connection whose data the store
        // stops taking is ended by the client's TCP user timeout of 30 s.
        let sender = client(
            ClientOptions::new().with_timeout(SEND_TIMEOUT),
            patient(RETRY_FOR),
        )?;
        let fetcher = client(
            ClientOptions::new()
                .with_timeout_disabled()
                .with_read_timeout(STALL_TIMEOUT),
            patient(RETRY_FOR),
        )?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        // The clients above wait out an outage for minutes. A store that
        // cannot be reached at all - a mistyped endpoint, a wrong key - is
        // told at once instead.
        let first = client(
            ClientOptions::new().with_timeout(Duration::from_secs(30)),
            RetryConfig {
                max_retries: 2,
                retry_timeout: Duration::from_secs(30),
                backoff: BackoffConfig::default(),
            },
        )?;
        let id = Key::parse(format!("{prefix}.amb/id"))?;
        match runtime.block_on(first.head(&id)) {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => bail!("cannot use {url} at {}: {e}", settings.endpoint),
        }
        Ok(Self {
            sender,
            fetcher,
            prefix,
            runtime,
            sending: Semaphore::new(REQUESTS),
            guard: Guard {
                conditional: AtomicBool::new(true),
                note: Mutex::new(None),
            },
        })
    }

    fn key(&self, key: &str) -> Result<Key> {
        Ok(Key::parse(format!("{}{key}", self.prefix))?)
    }
}

/// Uploads a file unless its key is taken. The store is asked first, so a
/// name that was taken before is found whatever the store supports. The
/// upload of a file that fits one request is also sent "only if absent"
/// (`If-None-Match: *`): a store that honours that refuses it if someone took
/// the name in the meantime. Not every store does, and none is required to:
/// one that ignores it writes over (rclone's S3 server), and one that refuses
/// the request outright is sent uploads without it from then on. A larger
/// file has no such guard. What is left is the moment between asking and
/// writing, and `fsck` of the store notices by the tag if anything was
/// written over in it.
async fn upload_one(
    store: &AmazonS3,
    key: Key,
    path: &Path,
    guard: &Guard,
    sending: &Semaphore,
    watch: &Watch<'_>,
) -> Result<Put> {
    if exists(store, &key).await? {
        return Ok(Put::Exists);
    }
    let mut file = tokio::fs::File::open(path).await?;
    let size = file.metadata().await?.len() as usize;
    if size <= PART {
        // Read only once it may be sent, so that waiting holds no memory.
        let _turn = sending.acquire().await?;
        let mut bytes = Vec::with_capacity(size);
        file.read_to_end(&mut bytes).await?;
        let bytes = PutPayload::from(bytes);
        if guard.conditional.load(Ordering::Relaxed) {
            let options = PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            };
            let refused = match store.put_opts(&key, bytes.clone(), options).await {
                Ok(put) => {
                    watch(Step::Moved(size as u64));
                    return Ok(Put::Stored(tag(put.e_tag)));
                }
                // Taken, the store says - if it is right about that.
                Err(object_store::Error::AlreadyExists { source, .. }) => {
                    if exists(store, &key).await? {
                        return Ok(Put::Exists);
                    }
                    format!("it answered that {key} is taken, and it is not: {source}")
                }
                Err(e) => e.to_string(),
            };
            // Without the condition, which is what a store that ignores it
            // does anyway. If that fails too, the condition was not the
            // trouble.
            let put = store.put(&key, bytes).await?;
            if guard.conditional.swap(false, Ordering::Relaxed) {
                *guard.note.lock().expect("note") = Some(format!(
                    "the store refuses uploads sent only if the name is free ({refused}); \
                     sending them without - every name is still asked about first"
                ));
            }
            watch(Step::Moved(size as u64));
            return Ok(Put::Stored(tag(put.e_tag)));
        }
        let put = store.put(&key, bytes).await?;
        watch(Step::Moved(size as u64));
        return Ok(Put::Stored(tag(put.e_tag)));
    }
    let mut upload = store.put_multipart(&key).await?;
    match upload_parts(upload.as_mut(), &mut file, sending, watch).await {
        Ok(put) => Ok(Put::Stored(tag(put.e_tag))),
        Err(e) => {
            // Parts left behind take space a store charges for and that
            // nothing would ever free.
            if let Err(abort) = upload.abort().await {
                return Err(e.context(format!("and abandoning the upload failed: {abort}")));
            }
            Err(e)
        }
    }
}

/// Uploads a file in parts of [`PART`] bytes - all the same size but the
/// last, as some stores require - up to [`PARTS`] at once. A part counts as
/// moved once the store has confirmed it.
async fn upload_parts(
    upload: &mut dyn MultipartUpload,
    file: &mut tokio::fs::File,
    sending: &Semaphore,
    watch: &Watch<'_>,
) -> Result<PutResult> {
    let mut in_flight = FuturesUnordered::new();
    loop {
        while in_flight.len() >= PARTS {
            let sent: u64 = in_flight.next().await.expect("parts in flight")?;
            watch(Step::Moved(sent));
        }
        // Read only once it may be sent, so that waiting holds no memory.
        // The parts already sent are only carried forward while they are
        // polled, so they are waited on together with the turn: otherwise
        // files waiting for a turn would hold every turn with parts that
        // never go out.
        let turn = loop {
            if in_flight.is_empty() {
                break sending.acquire().await?;
            }
            let turn = std::pin::pin!(sending.acquire());
            match future::select(turn, in_flight.next()).await {
                Either::Left((turn, _)) => break turn?,
                Either::Right((sent, _)) => watch(Step::Moved(sent.expect("parts in flight")?)),
            }
        };
        let mut part = Vec::with_capacity(PART);
        while part.len() < PART {
            let n = (&mut *file)
                .take((PART - part.len()) as u64)
                .read_to_end(&mut part)
                .await?;
            if n == 0 {
                break;
            }
        }
        if part.is_empty() {
            break;
        }
        let size = part.len() as u64;
        let put = upload.put_part(PutPayload::from(part));
        in_flight.push(async move {
            let _turn = turn;
            put.await.map(|()| size)
        });
    }
    while let Some(sent) = in_flight.next().await {
        watch(Step::Moved(sent?));
    }
    Ok(upload.complete().await?)
}

async fn exists(store: &AmazonS3, key: &Key) -> Result<bool> {
    match store.head(key).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

async fn download_one(store: &AmazonS3, key: Key, path: &Path, watch: &Watch<'_>) -> Result<()> {
    let mut body = store.get(&key).await?.into_stream();
    let mut file = tokio::fs::File::create(path).await?;
    while let Some(chunk) = body.try_next().await? {
        file.write_all(&chunk).await?;
        watch(Step::Moved(chunk.len() as u64));
    }
    file.flush().await?;
    Ok(())
}

async fn digest_one(store: &AmazonS3, key: Key, watch: &Watch<'_>) -> Result<Option<BlobId>> {
    let mut body = match store.get(&key).await {
        Ok(found) => found.into_stream(),
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut hasher = blake3::Hasher::new();
    while let Some(chunk) = body.try_next().await? {
        hasher.update(&chunk);
        watch(Step::Moved(chunk.len() as u64));
    }
    Ok(Some(BlobId(*hasher.finalize().as_bytes())))
}

impl Objects for S3 {
    fn list(&mut self, prefix: &str, each: &mut Listing) -> Result<()> {
        let full = format!("{}{prefix}", self.prefix);
        let at = match full.trim_end_matches('/') {
            "" => None,
            p => Some(Key::parse(p)?),
        };
        let strip = self.prefix.len();
        self.runtime.block_on(async {
            let mut found = self.fetcher.list(at.as_ref()).try_chunks(LIST_BATCH);
            while let Some(metas) = found.next().await {
                let metas = metas.map_err(|e| e.1)?;
                each(
                    metas
                        .into_iter()
                        .map(|m| {
                            (
                                m.location.as_ref()[strip..].to_string(),
                                m.size,
                                tag(m.e_tag),
                            )
                        })
                        .collect(),
                )?;
            }
            Ok(())
        })
    }

    fn get(&mut self, key: &str) -> Result<Option<Vec<u8>>> {
        let key = self.key(key)?;
        self.runtime.block_on(async {
            match self.fetcher.get(&key).await {
                Ok(found) => Ok(Some(found.bytes().await?.to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
    }

    fn put(&mut self, key: &str, bytes: Vec<u8>) -> Result<()> {
        let key = self.key(key)?;
        self.runtime.block_on(async {
            self.sender.put(&key, bytes.into()).await?;
            Ok(())
        })
    }

    fn head(&mut self, key: &str) -> Result<Option<(u64, Option<String>)>> {
        let key = self.key(key)?;
        self.runtime.block_on(async {
            match self.fetcher.head(&key).await {
                Ok(meta) => Ok(Some((meta.size, tag(meta.e_tag)))),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
    }

    fn upload(&mut self, files: &[(String, PathBuf)], watch: &Watch) -> Result<Vec<Put>> {
        let store = &self.sender;
        let (guard, sending) = (&self.guard, &self.sending);
        let jobs: Vec<_> = files
            .iter()
            .enumerate()
            .map(|(index, (key, path))| Ok((index, self.key(key)?, path)))
            .collect::<Result<_>>()?;
        let mut puts: Vec<(usize, Put)> = self.runtime.block_on(
            stream::iter(jobs)
                .map(|(index, key, path)| async move {
                    watch(Step::Started(index));
                    let put = upload_one(store, key, path, guard, sending, watch)
                        .await
                        .with_context(|| format!("uploading {}", path.display()))?;
                    watch(Step::Finished(index));
                    Ok::<_, anyhow::Error>((index, put))
                })
                .buffer_unordered(REQUESTS)
                .try_collect(),
        )?;
        puts.sort_by_key(|(index, _)| *index);
        Ok(puts.into_iter().map(|(_, put)| put).collect())
    }

    fn download(&mut self, files: &[(String, PathBuf)], watch: &Watch) -> Result<()> {
        let store = &self.fetcher;
        let jobs: Vec<_> = files
            .iter()
            .enumerate()
            .map(|(index, (key, path))| Ok((index, self.key(key)?, path, key)))
            .collect::<Result<_>>()?;
        self.runtime.block_on(
            stream::iter(jobs)
                .map(|(index, key, path, name)| async move {
                    watch(Step::Started(index));
                    download_one(store, key, path, watch)
                        .await
                        .with_context(|| format!("fetching {name}"))?;
                    watch(Step::Finished(index));
                    Ok::<_, anyhow::Error>(())
                })
                .buffer_unordered(REQUESTS)
                .try_collect::<()>(),
        )
    }

    fn note(&mut self) -> Option<String> {
        self.guard.note.lock().expect("note").take()
    }

    fn digest(&mut self, keys: &[String], watch: &Watch) -> Result<Vec<Option<BlobId>>> {
        let store = &self.fetcher;
        let jobs: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(index, key)| Ok((index, self.key(key)?, key)))
            .collect::<Result<_>>()?;
        let mut found: Vec<(usize, Option<BlobId>)> = self.runtime.block_on(
            stream::iter(jobs)
                .map(|(index, key, name)| async move {
                    watch(Step::Started(index));
                    let blob = digest_one(store, key, watch)
                        .await
                        .with_context(|| format!("reading {name}"))?;
                    watch(Step::Finished(index));
                    Ok::<_, anyhow::Error>((index, blob))
                })
                .buffer_unordered(REQUESTS)
                .try_collect(),
        )?;
        found.sort_by_key(|(index, _)| *index);
        Ok(found.into_iter().map(|(_, blob)| blob).collect())
    }
}
