//! A remote that is nothing but storage.
//!
//! Nothing runs at the other end, so the repositories using it keep its
//! books: the log is uploaded as immutable segments, one object per run of
//! one origin's entries, and blobs go under their id. A segment is never
//! rewritten and two writers uploading overlapping runs only duplicate
//! entries a reader skips anyway - no lock is needed and none is taken.
//!
//! ```text
//! id                              who this store is
//! log/<origin>/<first>-<last>     entries first..=last of that origin
//! blobs/<aa>/<bb>/<rest>          a blob
//! ```

use crate::model::{BlobId, Entry, Event, Info, RepoId, VersionVector};
use crate::objects::Objects;
use crate::remote::Remote;
use crate::repo::Repo;
use crate::store::CHUNK;
use anyhow::{Context, Result, bail};
use std::collections::BTreeMap;

/// Blobs are recorded as held once this many have arrived, so an interrupted
/// transfer repeats little.
const BATCH: usize = 256;
/// The most entries in one segment.
const SEGMENT: usize = 100_000;

struct Segment {
    first: u64,
    last: u64,
    key: String,
}

pub struct Bucket {
    objects: Box<dyn Objects>,
    info: Info,
    /// The segments per origin, in order - listed once, then kept current.
    segments: Option<BTreeMap<RepoId, Vec<Segment>>>,
    /// Entries handed over and not yet written.
    pending: BTreeMap<RepoId, Vec<Entry>>,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex<const N: usize>(s: &str) -> Option<[u8; N]> {
    let mut out = [0u8; N];
    if s.len() != 2 * N {
        return None;
    }
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

fn blob_key(blob: &BlobId) -> String {
    let hex = hex(&blob.0);
    format!("blobs/{}/{}/{}", &hex[0..2], &hex[2..4], &hex[4..])
}

/// How far a run of segments reaches without a gap, starting above `have`.
fn reach(segments: &[Segment], mut have: u64) -> u64 {
    for s in segments {
        if s.first <= have + 1 && s.last > have {
            have = s.last;
        }
    }
    have
}

impl Bucket {
    /// Opens the store, making it one if the place is empty.
    pub fn open(mut objects: Box<dyn Objects>, name: &str) -> Result<Self> {
        let info = match objects.get("id")? {
            Some(bytes) => postcard::from_bytes(&bytes).context("reading the store's id")?,
            None => {
                let info = Info {
                    id: RepoId(*uuid::Uuid::new_v4().as_bytes()),
                    name: name.to_string(),
                };
                objects.put("id", postcard::to_stdvec(&info)?)?;
                info
            }
        };
        Ok(Self {
            objects,
            info,
            segments: None,
            pending: BTreeMap::new(),
        })
    }

    fn segments(&mut self) -> Result<&mut BTreeMap<RepoId, Vec<Segment>>> {
        if self.segments.is_none() {
            let mut segments: BTreeMap<RepoId, Vec<Segment>> = BTreeMap::new();
            for key in self.objects.list("log/")? {
                let parsed = (|| {
                    let mut parts = key.strip_prefix("log/")?.split('/');
                    let origin = RepoId(unhex(parts.next()?)?);
                    let (first, last) = parts.next()?.split_once('-')?;
                    Some((origin, first.parse().ok()?, last.parse().ok()?))
                })();
                if let Some((origin, first, last)) = parsed {
                    segments
                        .entry(origin)
                        .or_default()
                        .push(Segment { first, last, key });
                }
            }
            for run in segments.values_mut() {
                run.sort_by_key(|s| (s.first, s.last));
            }
            self.segments = Some(segments);
        }
        Ok(self.segments.as_mut().expect("just listed"))
    }

    /// Tells `from` that this store exists and what it now holds.
    fn record(&self, from: &Repo, blobs: &[(BlobId, u64)]) -> Result<()> {
        let mut events = Vec::with_capacity(blobs.len() + 1);
        if !from.store.repo_names()?.contains_key(&self.info.id) {
            events.push(Event::Repo {
                repo: self.info.id,
                name: self.info.name.clone(),
            });
        }
        events.extend(blobs.iter().map(|(blob, size)| Event::Blob {
            repo: self.info.id,
            blob: *blob,
            size: *size,
            present: true,
        }));
        from.store.append(events, &[])
    }
}

impl Remote for Bucket {
    fn info(&mut self) -> Result<Info> {
        Ok(self.info.clone())
    }

    fn version_vector(&mut self) -> Result<VersionVector> {
        Ok(self
            .segments()?
            .iter()
            .map(|(origin, run)| (*origin, reach(run, 0)))
            .collect())
    }

    fn events_since(
        &mut self,
        theirs: &VersionVector,
        sink: &mut dyn FnMut(Vec<Entry>) -> Result<()>,
    ) -> Result<()> {
        let mut wanted = Vec::new();
        for (origin, run) in self.segments()?.iter() {
            let mut have = theirs.get(origin).copied().unwrap_or(0);
            for s in run {
                if s.first <= have + 1 && s.last > have {
                    wanted.push((s.key.clone(), have));
                    have = s.last;
                }
            }
        }
        for (key, have) in wanted {
            let bytes = self
                .objects
                .get(&key)?
                .with_context(|| format!("{key} is gone"))?;
            let entries: Vec<Entry> = postcard::from_bytes(&bytes)?;
            let fresh: Vec<Entry> = entries.into_iter().filter(|e| e.seq > have).collect();
            for chunk in fresh.chunks(CHUNK) {
                sink(chunk.to_vec())?;
            }
        }
        Ok(())
    }

    fn apply(&mut self, entries: Vec<Entry>) -> Result<()> {
        for entry in entries {
            self.pending.entry(entry.origin).or_default().push(entry);
        }
        Ok(())
    }

    fn settle(&mut self) -> Result<()> {
        for (origin, entries) in std::mem::take(&mut self.pending) {
            let mut have = reach(self.segments()?.entry(origin).or_default(), 0);
            let fresh: Vec<Entry> = entries.into_iter().filter(|e| e.seq > have).collect();
            for run in fresh.chunks(SEGMENT) {
                let (first, last) = (run[0].seq, run[run.len() - 1].seq);
                if first != have + 1 || last - first + 1 != run.len() as u64 {
                    bail!("log of {origin} has a gap: the store holds {have}, offered {first}");
                }
                let key = format!("log/{}/{first:020}-{last:020}", hex(&origin.0));
                self.objects.put(&key, postcard::to_stdvec(run)?)?;
                let segment = Segment { first, last, key };
                self.segments()?.entry(origin).or_default().push(segment);
                have = last;
            }
        }
        Ok(())
    }

    fn send_blobs(&mut self, from: &Repo, blobs: &[(BlobId, u64)]) -> Result<()> {
        for batch in blobs.chunks(BATCH) {
            let files: Vec<_> = batch
                .iter()
                .map(|(blob, _)| (blob_key(blob), from.blob_path(blob)))
                .collect();
            self.objects.upload(&files)?;
            self.record(from, batch)?;
        }
        Ok(())
    }

    fn fetch_blobs(&mut self, into: &Repo, blobs: &[(BlobId, u64)]) -> Result<()> {
        for batch in blobs.chunks(BATCH) {
            let files: Vec<_> = batch
                .iter()
                .map(|(blob, _)| (blob_key(blob), into.staging_path()))
                .collect();
            self.objects.download(&files)?;
            for ((blob, _), (_, staged)) in batch.iter().zip(&files) {
                into.adopt(blob, staged)?;
            }
        }
        Ok(())
    }
}
