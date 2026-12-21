//! A remote that is nothing but storage.
//!
//! Nothing runs at the other end, so the repositories using it keep its
//! books. Files are stored under their own names, so the store can be
//! browsed, served or read by anything - an image viewer, a web server,
//! `aws s3 cp` - without amber. Amber's own records sit beside them under
//! `.amb/`:
//!
//! ```text
//! 2019/05/IMG_0042.jpg                 a file, as it was named when uploaded
//! .amb/id                              who this store is
//! .amb/log/<origin>/<first>-<last>     entries first..=last of that origin
//! ```
//!
//! The log is uploaded as immutable segments. A segment is never rewritten,
//! and two writers uploading overlapping runs only duplicate entries a reader
//! skips anyway - no lock is needed and none is taken.
//!
//! Where a blob went is recorded with the fact that the store holds it, and
//! it is always fetched from there: renaming a file later neither moves nor
//! re-uploads it. A name is used once. When a path gets new content, the new
//! blob goes beside the old one with part of its id in the name
//! (`Photo.3f2a91c0.jpg`) rather than over it.

use crate::model::{BlobId, Entry, Event, Info, Place, RepoId, VersionVector};
use crate::objects::{Objects, Put, Step};
use crate::remote::{Remote, Wanted};
use crate::repo::{Repo, display};
use crate::store::CHUNK;
use crate::ui::{Named, Ui, Unit};
use anyhow::{Context, Result, bail};
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

const ID: &str = ".amb/id";
const LOG: &str = ".amb/log/";

/// Blobs are recorded as held once this many have arrived, so an interrupted
/// transfer repeats little.
const BATCH: usize = 512;
/// The most entries in one segment. Entries handed over are written out
/// whenever this many have gathered, and a segment is read back whole, so
/// this bounds what a log of any length takes in memory.
const SEGMENT: usize = 16_384;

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
    /// Entries handed over and not yet written, and how many.
    pending: BTreeMap<RepoId, Vec<Entry>>,
    gathered: usize,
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

/// The name a file gets in a store. Almost always its path. A path segment
/// that some place a store may live could not hold, or would read
/// differently - anything outside a conservative set of ASCII characters, a
/// trailing dot or space, a leading `-`, a top-level `.amb` - is escaped: it
/// gets a leading `-`, and `-` and every byte in the way become `-` and two
/// hex digits. Names are therefore plain ASCII, and two names differ in more
/// than case (see [`crate::store`]) - a bucket, a FAT disk and a
/// case-insensitive share all hold the same layout.
pub fn store_name(path: &[u8]) -> String {
    fn safe(b: u8) -> bool {
        b.is_ascii_alphanumeric() || b" _-.,+=()[]!@&'".contains(&b)
    }
    let mut name = String::with_capacity(path.len());
    for (i, segment) in path.split(|b| *b == b'/').enumerate() {
        if i > 0 {
            name.push('/');
        }
        let last = segment.len().wrapping_sub(1);
        let ends_badly = |j: usize, b: u8| j == last && (b == b'.' || b == b' ');
        let plain = segment.first() != Some(&b'-')
            && !(i == 0 && segment == b".amb")
            && segment
                .iter()
                .enumerate()
                .all(|(j, b)| safe(*b) && !ends_badly(j, *b));
        if plain {
            name.extend(segment.iter().map(|b| *b as char));
            continue;
        }
        name.push('-');
        for (j, b) in segment.iter().enumerate() {
            if safe(*b) && *b != b'-' && !ends_badly(j, *b) {
                name.push(*b as char);
            } else {
                name.push_str(&format!("-{b:02x}"));
            }
        }
    }
    name
}

/// `name` with part of the blob's id before its extensions.
fn distinct_name(name: &str, blob: &BlobId) -> String {
    let id = &hex(&blob.0)[..8];
    let file = name.rfind('/').map_or(0, |i| i + 1);
    match name[file..].char_indices().skip(1).find(|(_, c)| *c == '.') {
        Some((dot, _)) => format!("{}.{id}{}", &name[..file + dot], &name[file + dot..]),
        None => format!("{name}.{id}"),
    }
}

/// `key` read as URL-encoded, if that reads differently.
fn url_decoded(key: &str) -> Option<String> {
    if !key.contains(['%', '+']) {
        return None;
    }
    let bytes = key.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let escaped = (bytes[i] == b'%')
            .then(|| key.get(i + 1..i + 3))
            .flatten()
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match (escaped, bytes[i]) {
            (Some(byte), _) => {
                out.push(byte);
                i += 2;
            }
            (None, b'+') => out.push(b' '),
            (None, other) => out.push(other),
        }
        i += 1;
    }
    String::from_utf8(out).ok()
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
        let info = match objects.get(ID)? {
            Some(bytes) => postcard::from_bytes(&bytes).context("reading the store's id")?,
            None => {
                let info = Info {
                    id: RepoId(*uuid::Uuid::new_v4().as_bytes()),
                    name: name.to_string(),
                };
                objects.put(ID, postcard::to_stdvec(&info)?)?;
                info
            }
        };
        Ok(Self {
            objects,
            info,
            segments: None,
            pending: BTreeMap::new(),
            gathered: 0,
        })
    }

    fn segments(&mut self) -> Result<&mut BTreeMap<RepoId, Vec<Segment>>> {
        if self.segments.is_none() {
            let mut segments: BTreeMap<RepoId, Vec<Segment>> = BTreeMap::new();
            self.objects.list(LOG, &mut |keys| {
                for (key, _, _) in keys {
                    let parsed = (|| {
                        let mut parts = key.strip_prefix(LOG)?.split('/');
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
                Ok(())
            })?;
            for run in segments.values_mut() {
                run.sort_by_key(|s| (s.first, s.last));
            }
            self.segments = Some(segments);
        }
        Ok(self.segments.as_mut().expect("just listed"))
    }

    /// Picks the name each blob is uploaded under: its file's, unless that
    /// name has been used for something else.
    fn names(&self, from: &Repo, batch: &[Wanted]) -> Result<Vec<String>> {
        let wished: Vec<String> = batch.iter().map(|w| store_name(&w.path)).collect();
        let used = from.store.named(&self.info.id, &wished)?;
        // Names differing only in case count as one: some places a store
        // lives would hold them as one file.
        let mut taken: HashMap<String, BlobId> = HashMap::new();
        Ok(batch
            .iter()
            .zip(wished)
            .zip(used)
            .map(|((w, name), used)| {
                let free = used.is_none_or(|b| b == w.blob)
                    && taken
                        .get(&name.to_ascii_lowercase())
                        .is_none_or(|b| *b == w.blob);
                let name = if free {
                    name
                } else {
                    distinct_name(&name, &w.blob)
                };
                taken.insert(name.to_ascii_lowercase(), w.blob);
                name
            })
            .collect())
    }

    /// A blob was to go up as `name`, and something is there that nobody
    /// has told this repository about: another repository got there first,
    /// an earlier upload was cut short before it was recorded, or a file was
    /// put there by hand. If it is this very content, it is taken as the
    /// upload. If not, it is left alone and the blob goes beside it under a
    /// name of its own.
    fn settle_name(&mut self, from: &Repo, w: &Wanted, name: String) -> Result<Place> {
        if let Some(place) = self.holds(w, &name)? {
            let blob = w.blob;
            from.ui
                .log(|| format!("{name} was in the store already and is {blob}"));
            return Ok(place);
        }
        let beside = distinct_name(&name, &w.blob);
        from.ui.print(&format!(
            "{name} is taken in the store by other content; storing {} as {beside}",
            display(&w.path)
        ));
        let file = [(beside.clone(), from.blob_path(&w.blob))];
        match self.objects.upload(&file, &|_| {})?.remove(0) {
            Put::Stored(tag) => Ok(Place { name: beside, tag }),
            Put::Exists => self.holds(w, &beside)?.with_context(|| {
                format!("{name} and {beside} are both taken in the store by other content")
            }),
        }
    }

    /// Where `name` is, if what is there is the content of `w` - read back
    /// and hashed, not taken on anyone's word.
    fn holds(&mut self, w: &Wanted, name: &str) -> Result<Option<Place>> {
        let Some((size, tag)) = self.objects.head(name)? else {
            return Ok(None);
        };
        if size != w.size || self.objects.digest(&[name.to_string()], &|_| {})?[0] != Some(w.blob) {
            return Ok(None);
        }
        Ok(Some(Place {
            name: name.to_string(),
            tag,
        }))
    }

    /// The first thing a repository records about a store is its name.
    fn introduce(&self, to: &Repo, events: &mut Vec<Event>) -> Result<()> {
        if !to.store.repo_names()?.contains_key(&self.info.id) {
            events.push(Event::Repo {
                repo: self.info.id,
                name: self.info.name.clone(),
            });
        }
        Ok(())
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
        self.gathered += entries.len();
        for entry in entries {
            self.pending.entry(entry.origin).or_default().push(entry);
        }
        if self.gathered >= SEGMENT {
            self.settle()?;
        }
        Ok(())
    }

    fn settle(&mut self) -> Result<()> {
        self.gathered = 0;
        for (origin, entries) in std::mem::take(&mut self.pending) {
            let mut have = reach(self.segments()?.entry(origin).or_default(), 0);
            let fresh: Vec<Entry> = entries.into_iter().filter(|e| e.seq > have).collect();
            for run in fresh.chunks(SEGMENT) {
                let (first, last) = (run[0].seq, run[run.len() - 1].seq);
                if first != have + 1 || last - first + 1 != run.len() as u64 {
                    bail!("log of {origin} has a gap: the store holds {have}, offered {first}");
                }
                let key = format!("{LOG}{}/{first:020}-{last:020}", hex(&origin.0));
                self.objects.put(&key, postcard::to_stdvec(run)?)?;
                let segment = Segment { first, last, key };
                self.segments()?.entry(origin).or_default().push(segment);
                have = last;
            }
        }
        Ok(())
    }

    fn send_blobs(&mut self, from: &Repo, blobs: &[Wanted]) -> Result<()> {
        for batch in blobs.chunks(BATCH) {
            let names = self.names(from, batch)?;
            let files: Vec<_> = batch
                .iter()
                .zip(&names)
                .map(|(w, name)| (name.clone(), from.blob_path(&w.blob)))
                .collect();
            let puts = self.objects.upload(&files, &watching(&from.ui, batch))?;
            if let Some(note) = self.objects.note() {
                from.ui.print(&format!("{}: {note}", self.info.name));
            }

            let mut events = Vec::with_capacity(batch.len() + 1);
            self.introduce(from, &mut events)?;
            for ((w, name), put) in batch.iter().zip(names).zip(puts) {
                let place = match put {
                    Put::Stored(tag) => Place { name, tag },
                    Put::Exists => self.settle_name(from, w, name)?,
                };
                events.push(Event::Blob {
                    repo: self.info.id,
                    blob: w.blob,
                    size: w.size,
                    present: true,
                    at: Some(place),
                });
            }
            from.store.append(events, &[])?;
        }
        Ok(())
    }

    fn fetch_blobs(&mut self, into: &Repo, blobs: &[Wanted]) -> Result<()> {
        for batch in blobs.chunks(BATCH) {
            let keys: Vec<_> = batch.iter().map(|w| (w.blob, self.info.id)).collect();
            let files: Vec<_> = batch
                .iter()
                .zip(into.store.get_blobs(&keys)?)
                .map(|(w, state)| {
                    let name = state
                        .and_then(|s| s.at)
                        .map(|at| at.name)
                        .with_context(|| {
                            format!("the store does not record where it keeps blob {}", w.blob)
                        })?;
                    Ok((name, into.blobs.staging_path()?))
                })
                .collect::<Result<_>>()?;
            self.objects.download(&files, &watching(&into.ui, batch))?;
            crate::repo::parallel(
                num_cpus::get(),
                &batch.iter().zip(&files).collect::<Vec<_>>(),
                |(w, (_, staged))| into.blobs.adopt(&w.blob, staged),
            )?;
        }
        Ok(())
    }

    /// Compares what is recorded with what is listed: every blob has to be
    /// there under its name, at its size, and - where the store gave one when
    /// the blob went up - under the same tag, which a store changes when an
    /// object is replaced. With `deep` every object is read as well and has
    /// to hash to its blob. The listing is laid out in the repository's
    /// working space, not in memory.
    fn verify(&mut self, local: &Repo, deep: bool) -> Result<(u64, u64)> {
        let key = |name: &str| [b"l", name.as_bytes()].concat();
        let row = |size: u64, tag: &Option<String>| {
            [
                &size.to_be_bytes()[..],
                tag.as_deref().unwrap_or("").as_bytes(),
            ]
            .concat()
        };
        local.store.scratch_clear()?;
        self.objects.list("", &mut |listed| {
            let mut rows = Vec::with_capacity(listed.len());
            for (name, size, tag) in listed {
                // Some S3-compatible servers list keys URL-encoded whether
                // asked to or not. A name is looked for under both readings.
                if let Some(decoded) = url_decoded(&name) {
                    rows.push((key(&decoded), row(size, &tag)));
                }
                rows.push((key(&name), row(size, &tag)));
            }
            local.store.scratch_put(&rows)
        })?;

        let (mut checked, mut lost) = (0u64, 0u64);
        let me = self.info.id;
        if deep {
            let name = &self.info.name;
            local.ui.phase(&format!("reading {name}"), Unit::Bytes);
            local.store.blobs_of(&me, &mut |recorded| {
                let bytes = recorded.iter().map(|(_, state)| state.size).sum();
                local.ui.grow(recorded.len() as u64, bytes);
                Ok(())
            })?;
        }
        let objects = &mut self.objects;
        let mut retagged = 0u64;
        local.store.blobs_of(&me, &mut |recorded| {
            let names: Vec<Vec<u8>> = recorded
                .iter()
                .map(|(_, state)| key(state.at.as_ref().map_or("", |at| &at.name)))
                .collect();
            let listed = local.store.scratch_get(&names)?;
            let mut verdicts: Vec<Verdict> = recorded
                .iter()
                .zip(listed)
                .map(|((_, state), listed)| {
                    let (Some(at), Some(listed)) = (&state.at, listed) else {
                        return Verdict::Missing;
                    };
                    let (size, tag) = listed.split_at(8);
                    if size != state.size.to_be_bytes() {
                        return Verdict::Altered;
                    }
                    let tag = String::from_utf8_lossy(tag).into_owned();
                    match &at.tag {
                        Some(recorded) if !tag.is_empty() && *recorded != tag => {
                            Verdict::Retagged(tag)
                        }
                        _ => Verdict::Sound,
                    }
                })
                .collect();

            // A new tag means the object may have been replaced - or that the
            // store words its tags differently from one answer to the next.
            // Only its content can tell, so it is read; so is everything,
            // with `deep`.
            let read: Vec<usize> = (0..recorded.len())
                .filter(|i| match verdicts[*i] {
                    Verdict::Retagged(_) => true,
                    Verdict::Sound => deep,
                    _ => false,
                })
                .collect();
            let sizes: Vec<u64> = read.iter().map(|i| recorded[*i].1.size).collect();
            let keys: Vec<String> = read
                .iter()
                .map(|i| {
                    recorded[*i]
                        .1
                        .at
                        .as_ref()
                        .map_or(String::new(), |at| at.name.clone())
                })
                .collect();
            let watch = watching_named(&local.ui, &keys, &sizes);
            let found = objects.digest(&keys, &watch)?;

            let mut events = Vec::new();
            for (i, found) in read.into_iter().zip(found) {
                let (blob, state) = &recorded[i];
                let intact = found == Some(*blob);
                match std::mem::replace(&mut verdicts[i], Verdict::Sound) {
                    Verdict::Retagged(tag) if intact => {
                        let at = state.at.as_ref().expect("listed under its name");
                        local.ui.log(|| {
                            format!("{} has a new tag, {tag}, and is still {blob}", at.name)
                        });
                        retagged += 1;
                        events.push(Event::Blob {
                            repo: me,
                            blob: *blob,
                            size: state.size,
                            present: true,
                            at: Some(Place {
                                name: at.name.clone(),
                                tag: Some(tag),
                            }),
                        });
                    }
                    Verdict::Retagged(_) => verdicts[i] = Verdict::Altered,
                    _ if !intact => verdicts[i] = Verdict::Corrupted,
                    _ => {}
                }
            }
            for ((blob, state), verdict) in recorded.iter().zip(&verdicts) {
                let wrong = match verdict {
                    Verdict::Missing => "missing",
                    Verdict::Altered => "altered",
                    Verdict::Corrupted => "corrupted",
                    Verdict::Sound | Verdict::Retagged(_) => continue,
                };
                let name = state.at.as_ref().map_or("", |at| &at.name);
                local.ui.print(&format!("blob {wrong} {blob} {name}"));
                lost += 1;
                events.push(Event::Blob {
                    repo: me,
                    blob: *blob,
                    size: state.size,
                    present: false,
                    at: state.at.clone(),
                });
            }
            checked += recorded.len() as u64;
            local.store.append(events, &[])
        })?;
        match retagged {
            0 => {}
            1 => local
                .ui
                .print("1 object had a new tag but unchanged content; its tag was updated"),
            n => local.ui.print(&format!(
                "{n} objects had a new tag but unchanged content; their tags were updated"
            )),
        }
        local.ui.done();
        local.store.scratch_clear()?;
        Ok((checked, lost))
    }
}

/// What a check of a store makes of a blob.
enum Verdict {
    Sound,
    /// Not listed under its name.
    Missing,
    /// Listed at another size, or read back as other content.
    Altered,
    /// Read back as content that is not the blob.
    Corrupted,
    /// Listed under another tag than it went up with: to be read back.
    Retagged(String),
}

/// Shows a transfer of `batch` as it goes: bytes as they move, a line for
/// each larger file while it is in flight, files as they finish.
fn watching<'a>(ui: &'a Ui, batch: &'a [Wanted]) -> impl Fn(Step) + Sync + 'a {
    let named: Mutex<HashMap<usize, Named<'a>>> = Mutex::new(HashMap::new());
    move |step| match step {
        Step::Started(index) => {
            let w = &batch[index];
            if let Some(line) = ui.named(w.size, || display(&w.path).to_string()) {
                named.lock().expect("named").insert(index, line);
            }
        }
        Step::Moved(bytes) => ui.advance(bytes),
        Step::Finished(index) => {
            named.lock().expect("named").remove(&index);
            ui.file();
        }
    }
}

/// The same for objects known by their names alone.
fn watching_named<'a>(
    ui: &'a Ui,
    names: &'a [String],
    sizes: &'a [u64],
) -> impl Fn(Step) + Sync + 'a {
    let named: Mutex<HashMap<usize, Named<'a>>> = Mutex::new(HashMap::new());
    move |step| match step {
        Step::Started(index) => {
            if let Some(line) = ui.named(sizes[index], || names[index].clone()) {
                named.lock().expect("named").insert(index, line);
            }
        }
        Step::Moved(bytes) => ui.advance(bytes),
        Step::Finished(index) => {
            named.lock().expect("named").remove(&index);
            ui.file();
        }
    }
}
