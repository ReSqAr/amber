//! A place that keeps named objects and does nothing else: a directory, or a
//! bucket in anything that speaks the S3 protocol.

use crate::credentials::S3Settings;
use crate::remote::TRANSFERS;
use crate::repo::parallel;
use anyhow::{Context, Result, bail};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path as Key;
use object_store::{ObjectStore, ObjectStoreExt, WriteMultipart};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub type Listing<'a> = dyn FnMut(Vec<(String, u64)>) -> Result<()> + 'a;

const LIST_BATCH: usize = 1000;

pub trait Objects {
    /// The keys under `prefix`, and the size of each object, a batch at a
    /// time: a bucket can hold more names than should be kept in memory.
    fn list(&mut self, prefix: &str, each: &mut Listing) -> Result<()>;
    fn get(&mut self, key: &str) -> Result<Option<Vec<u8>>>;
    fn put(&mut self, key: &str, bytes: Vec<u8>) -> Result<()>;
    /// Stores each file under its key - several at once where that helps.
    fn upload(&mut self, files: &[(String, PathBuf)]) -> Result<()>;
    /// Fetches each key into its file.
    fn download(&mut self, files: &[(String, PathBuf)]) -> Result<()>;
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
    /// at all.
    fn place(&self, key: &str, write: impl FnOnce(&Path) -> std::io::Result<()>) -> Result<()> {
        let target = self.root.join(key);
        fs::create_dir_all(target.parent().expect("key has a parent"))?;
        let n = self.staged.fetch_add(1, Ordering::Relaxed);
        let staged = self
            .root
            .join(format!("{INCOMING}{}.{n}", std::process::id()));
        write(&staged)?;
        Ok(fs::rename(&staged, &target)?)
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
                    keys.push((key.to_string(), entry.metadata()?.len()));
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
        self.place(key, |staged| fs::write(staged, &bytes))
    }

    fn upload(&mut self, files: &[(String, PathBuf)]) -> Result<()> {
        parallel(TRANSFERS, files, |(key, path)| {
            self.place(key, |staged| fs::copy(path, staged).map(|_| ()))
        })
    }

    fn download(&mut self, files: &[(String, PathBuf)]) -> Result<()> {
        parallel(TRANSFERS, files, |(key, path)| {
            fs::copy(self.root.join(key), path).with_context(|| format!("fetching {key}"))?;
            Ok(())
        })
    }
}

// ---- a bucket -------------------------------------------------------------

/// How many requests are in flight at once. More than for files on a disk:
/// most of a small upload is waiting for the answer.
const REQUESTS: usize = 2 * TRANSFERS;
/// Files up to this size go up in one request; larger ones in parts of it.
const PART: usize = 8 * 1024 * 1024;

pub struct S3 {
    store: AmazonS3,
    prefix: String,
    runtime: tokio::runtime::Runtime,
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
        let builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_endpoint(&settings.endpoint)
            .with_allow_http(settings.endpoint.starts_with("http://"))
            .with_region(&settings.region)
            .with_access_key_id(&settings.access_key_id)
            .with_secret_access_key(&settings.secret_access_key);
        let store = builder.build()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        Ok(Self {
            store,
            prefix,
            runtime,
        })
    }

    fn key(&self, key: &str) -> Result<Key> {
        Ok(Key::parse(format!("{}{key}", self.prefix))?)
    }
}

async fn upload_one(store: &AmazonS3, key: Key, path: &Path) -> Result<()> {
    let mut file = tokio::fs::File::open(path).await?;
    let size = file.metadata().await?.len() as usize;
    if size <= PART {
        let mut bytes = Vec::with_capacity(size);
        file.read_to_end(&mut bytes).await?;
        store.put(&key, bytes.into()).await?;
        return Ok(());
    }
    let mut upload = WriteMultipart::new_with_chunk_size(store.put_multipart(&key).await?, PART);
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let n = file.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        upload.wait_for_capacity(4).await?;
        upload.write(&buffer[..n]);
    }
    upload.finish().await?;
    Ok(())
}

async fn download_one(store: &AmazonS3, key: Key, path: &Path) -> Result<()> {
    let mut body = store.get(&key).await?.into_stream();
    let mut file = tokio::fs::File::create(path).await?;
    while let Some(chunk) = body.try_next().await? {
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    Ok(())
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
            let mut found = self.store.list(at.as_ref()).try_chunks(LIST_BATCH);
            while let Some(metas) = found.next().await {
                let metas = metas.map_err(|e| e.1)?;
                each(
                    metas
                        .into_iter()
                        .map(|m| (m.location.as_ref()[strip..].to_string(), m.size))
                        .collect(),
                )?;
            }
            Ok(())
        })
    }

    fn get(&mut self, key: &str) -> Result<Option<Vec<u8>>> {
        let key = self.key(key)?;
        self.runtime.block_on(async {
            match self.store.get(&key).await {
                Ok(found) => Ok(Some(found.bytes().await?.to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
    }

    fn put(&mut self, key: &str, bytes: Vec<u8>) -> Result<()> {
        let key = self.key(key)?;
        self.runtime.block_on(async {
            self.store.put(&key, bytes.into()).await?;
            Ok(())
        })
    }

    fn upload(&mut self, files: &[(String, PathBuf)]) -> Result<()> {
        let store = &self.store;
        let jobs: Vec<_> = files
            .iter()
            .map(|(key, path)| Ok((self.key(key)?, path)))
            .collect::<Result<_>>()?;
        self.runtime.block_on(
            stream::iter(jobs)
                .map(|(key, path)| async move {
                    upload_one(store, key, path)
                        .await
                        .with_context(|| format!("uploading {}", path.display()))
                })
                .buffer_unordered(REQUESTS)
                .try_collect::<()>(),
        )
    }

    fn download(&mut self, files: &[(String, PathBuf)]) -> Result<()> {
        let store = &self.store;
        let jobs: Vec<_> = files
            .iter()
            .map(|(key, path)| Ok((self.key(key)?, path, key)))
            .collect::<Result<_>>()?;
        self.runtime.block_on(
            stream::iter(jobs)
                .map(|(key, path, name)| async move {
                    download_one(store, key, path)
                        .await
                        .with_context(|| format!("fetching {name}"))
                })
                .buffer_unordered(REQUESTS)
                .try_collect::<()>(),
        )
    }
}
