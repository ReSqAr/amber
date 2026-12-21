//! A repository at the other end of a pipe.
//!
//! The client starts a command - `ssh host amber-next serve /path`, say - and
//! talks to its stdin and stdout. There is no port to find or forward and no
//! key to exchange: whoever may run the command may use the repository, and
//! the transport's own authentication decides who that is.
//!
//! A message is a length and a postcard-encoded [`Request`] or [`Response`];
//! a blob follows its message as raw bytes. Every request is answered, in
//! order. Writes are not waited for one by one: the client keeps sending and
//! collects the answers a window at a time.
//!
//! Blobs travel on connections of their own, several at once. A data
//! connection is the same command with `--data`: it reads and writes the
//! blob store and never opens the database, so any number can run beside the
//! one connection that does.

use crate::model::{BlobId, Entry, Info, VersionVector};
use crate::remote::{Remote, TRANSFERS, Wanted, present};
use crate::repo::{Blobs, Repo, display};
use anyhow::{Context, Result, anyhow, bail};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

/// How many answers may be outstanding. They are a few bytes each, so the
/// pipe holding them can never fill up and stall the server.
const WINDOW: usize = 64;
/// How many blobs a data connection asks for at a time.
const FETCH: usize = 16;
const MAX_MESSAGE: u32 = 64 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
enum Request {
    Info,
    VersionVector,
    /// Answered with any number of `Events`, then `Done`.
    EventsSince(VersionVector),
    Apply(Vec<Entry>),
    /// Followed by `size` bytes.
    PutBlob {
        blob: BlobId,
        size: u64,
    },
    /// Answered with `Blob` and that many bytes.
    GetBlob {
        blob: BlobId,
    },
    /// Records those of the blobs that data connections delivered.
    Record(Vec<(BlobId, u64)>),
    /// Answered with `Checked`.
    Fsck,
}

#[derive(Serialize, Deserialize)]
enum Response {
    Info(Info),
    VersionVector(VersionVector),
    Events(Vec<Entry>),
    Blob { size: u64 },
    Checked { checked: u64, lost: u64 },
    Done,
    Error(String),
}

fn write_message<T: Serialize>(w: &mut impl Write, message: &T) -> Result<()> {
    let bytes = postcard::to_stdvec(message)?;
    w.write_all(&(bytes.len() as u32).to_le_bytes())?;
    w.write_all(&bytes)?;
    Ok(())
}

/// `None` once the other side has hung up between messages.
fn read_message<T: DeserializeOwned>(r: &mut impl Read) -> Result<Option<T>> {
    let mut len = [0u8; 4];
    match r.read_exact(&mut len) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_le_bytes(len);
    if len > MAX_MESSAGE {
        bail!("message of {len} bytes - is the other end speaking this protocol?");
    }
    let mut bytes = vec![0u8; len as usize];
    r.read_exact(&mut bytes)?;
    Ok(Some(postcard::from_bytes(&bytes)?))
}

/// Reads a blob's bytes off the stream, all of them, whatever becomes of
/// them - the next message starts right behind.
fn read_blob(blobs: &Blobs, blob: &BlobId, size: u64, r: &mut impl Read) -> Result<()> {
    let mut body = r.take(size);
    let result = blobs.ingest(blob, size, &mut body);
    io::copy(&mut body, &mut io::sink())?;
    result
}

// ---- client ---------------------------------------------------------------

/// One running command and the pipes to it.
struct Connection {
    child: Child,
    tx: Option<BufWriter<ChildStdin>>,
    rx: BufReader<ChildStdout>,
    /// Requests sent whose answers have not been read.
    outstanding: usize,
    /// The first thing an unread answer complained about.
    failed: Option<anyhow::Error>,
}

impl Connection {
    fn spawn(command: &str) -> Result<Self> {
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(command)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .with_context(|| format!("starting `{command}`"))?;
        let tx = BufWriter::new(child.stdin.take().expect("piped stdin"));
        let rx = BufReader::new(child.stdout.take().expect("piped stdout"));
        Ok(Self {
            child,
            tx: Some(tx),
            rx,
            outstanding: 0,
            failed: None,
        })
    }

    fn tx(&mut self) -> &mut BufWriter<ChildStdin> {
        self.tx.as_mut().expect("open until dropped")
    }

    fn read(&mut self) -> Result<Response> {
        self.tx().flush()?;
        read_message(&mut self.rx)?.ok_or_else(|| anyhow!("the remote hung up"))
    }

    /// Sends a request whose answer says only whether it worked, without
    /// waiting for it.
    fn post(&mut self, request: &Request) -> Result<()> {
        if self.outstanding >= WINDOW {
            self.drain()?;
        }
        write_message(self.tx(), request)?;
        self.outstanding += 1;
        Ok(())
    }

    fn drain(&mut self) -> Result<()> {
        while self.outstanding > 0 {
            let response = self.read()?;
            self.outstanding -= 1;
            if let Response::Error(e) = response {
                self.failed.get_or_insert_with(|| anyhow!("remote: {e}"));
            }
        }
        Ok(())
    }

    fn settle(&mut self) -> Result<()> {
        self.drain()?;
        match self.failed.take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Sends a request and reads the first message of its answer.
    fn call(&mut self, request: &Request) -> Result<Response> {
        self.settle()?;
        write_message(self.tx(), request)?;
        match self.read()? {
            Response::Error(e) => bail!("remote: {e}"),
            response => Ok(response),
        }
    }

    /// Sends the blobs `next` hands out until there are none left.
    fn send(&mut self, from: &Repo, blobs: &[Wanted], next: &AtomicUsize) -> Result<()> {
        while let Some(w) = blobs.get(next.fetch_add(1, Ordering::Relaxed)) {
            let _named = from.ui.named(w.size, || display(&w.path).to_string());
            let mut file = File::open(from.blob_path(&w.blob))?;
            self.post(&Request::PutBlob {
                blob: w.blob,
                size: w.size,
            })?;
            let sent = io::copy(&mut (&mut file).take(w.size), self.tx())?;
            if sent != w.size {
                bail!(
                    "blob {} is {sent} bytes on disk, {} on record",
                    w.blob,
                    w.size
                );
            }
            from.ui.inc(w.size);
        }
        self.settle()
    }

    /// Fetches the blobs `next` hands out until there are none left.
    fn fetch(&mut self, into: &Repo, blobs: &[Wanted], next: &AtomicUsize) -> Result<()> {
        loop {
            let start = next.fetch_add(FETCH, Ordering::Relaxed);
            let Some(batch) = blobs.get(start..(start + FETCH).min(blobs.len())) else {
                return Ok(());
            };
            if batch.is_empty() {
                return Ok(());
            }
            for w in batch {
                write_message(self.tx(), &Request::GetBlob { blob: w.blob })?;
            }
            let mut failed = None;
            for w in batch {
                let _named = into.ui.named(w.size, || display(&w.path).to_string());
                let result = match self.read()? {
                    Response::Blob { size } => read_blob(&into.blobs, &w.blob, size, &mut self.rx),
                    Response::Error(e) => Err(anyhow!("remote: {e}")),
                    _ => bail!("unexpected answer to GetBlob"),
                };
                match result {
                    Ok(()) => into.ui.inc(w.size),
                    Err(e) => {
                        failed.get_or_insert(e);
                    }
                }
            }
            if let Some(e) = failed {
                return Err(e);
            }
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Closing its stdin is how the server learns it is done.
        drop(self.tx.take());
        let _ = self.child.wait();
    }
}

pub struct Client {
    command: String,
    control: Connection,
    /// Opened when the first blob needs to travel.
    data: Vec<Connection>,
}

impl Client {
    pub fn spawn(command: &str) -> Result<Self> {
        Ok(Self {
            command: command.to_string(),
            control: Connection::spawn(command)?,
            data: Vec::new(),
        })
    }

    /// Runs `work` on every data connection at once.
    fn transfer(
        &mut self,
        count: usize,
        work: impl Fn(&mut Connection) -> Result<()> + Sync,
    ) -> Result<()> {
        while self.data.len() < TRANSFERS.min(count) {
            let command = format!("{} --data", self.command);
            self.data.push(Connection::spawn(&command)?);
        }
        std::thread::scope(|s| {
            let handles: Vec<_> = self
                .data
                .iter_mut()
                .map(|connection| s.spawn(|| work(connection)))
                .collect();
            let mut result = Ok(());
            for handle in handles {
                let joined = handle.join().expect("transfer panicked");
                if result.is_ok() {
                    result = joined;
                }
            }
            result
        })
    }
}

impl Remote for Client {
    fn info(&mut self) -> Result<Info> {
        match self.control.call(&Request::Info)? {
            Response::Info(info) => Ok(info),
            _ => bail!("unexpected answer to Info"),
        }
    }

    fn version_vector(&mut self) -> Result<VersionVector> {
        match self.control.call(&Request::VersionVector)? {
            Response::VersionVector(vv) => Ok(vv),
            _ => bail!("unexpected answer to VersionVector"),
        }
    }

    fn events_since(
        &mut self,
        theirs: &VersionVector,
        sink: &mut dyn FnMut(Vec<Entry>) -> Result<()>,
    ) -> Result<()> {
        let mut response = self.control.call(&Request::EventsSince(theirs.clone()))?;
        loop {
            match response {
                Response::Events(entries) => sink(entries)?,
                Response::Done => return Ok(()),
                Response::Error(e) => bail!("remote: {e}"),
                _ => bail!("unexpected answer to EventsSince"),
            }
            response = self.control.read()?;
        }
    }

    fn apply(&mut self, entries: Vec<Entry>) -> Result<()> {
        self.control.post(&Request::Apply(entries))
    }

    fn settle(&mut self) -> Result<()> {
        self.control.settle()
    }

    fn send_blobs(&mut self, from: &Repo, blobs: &[Wanted]) -> Result<()> {
        let next = AtomicUsize::new(0);
        let sent = self.transfer(blobs.len(), |connection| {
            connection.send(from, blobs, &next)
        });
        // Whatever went wrong, what did arrive is recorded, so that trying
        // again sends only the rest.
        let delivered = blobs.iter().map(|w| (w.blob, w.size)).collect();
        self.control.call(&Request::Record(delivered))?;
        sent
    }

    fn fetch_blobs(&mut self, into: &Repo, blobs: &[Wanted]) -> Result<()> {
        let next = AtomicUsize::new(0);
        self.transfer(blobs.len(), |connection| {
            connection.fetch(into, blobs, &next)
        })
    }

    fn verify(&mut self, _local: &Repo, _deep: bool) -> Result<(u64, u64)> {
        match self.control.call(&Request::Fsck)? {
            Response::Checked { checked, lost } => Ok((checked, lost)),
            _ => bail!("unexpected answer to Fsck"),
        }
    }
}

// ---- server ---------------------------------------------------------------

/// Answers requests until the client hangs up. Without a `repo` this is a
/// data connection: blobs come and go, and nothing else is answered.
pub fn serve(blobs: &Blobs, mut repo: Option<Repo>, rx: impl Read, tx: impl Write) -> Result<()> {
    let mut rx = BufReader::new(rx);
    let mut tx = BufWriter::new(tx);

    while let Some(request) = read_message::<Request>(&mut rx)? {
        let answer = |r: Result<()>| match r {
            Ok(()) => Response::Done,
            Err(e) => Response::Error(format!("{e:#}")),
        };
        let response = match (request, repo.as_mut()) {
            (Request::PutBlob { blob, size }, _) => answer(read_blob(blobs, &blob, size, &mut rx)),
            (Request::GetBlob { blob }, _) => {
                let opened = File::open(blobs.path(&blob))
                    .and_then(|file| Ok((file.metadata()?.len(), file)));
                match opened {
                    Ok((size, mut file)) => {
                        // Once the size is announced the bytes have to follow.
                        write_message(&mut tx, &Response::Blob { size })?;
                        if io::copy(&mut file, &mut tx)? != size {
                            bail!("blob {blob} changed size while it was being sent");
                        }
                    }
                    Err(e) => write_message(&mut tx, &answer(Err(e.into())))?,
                }
                flush_if_idle(&rx, &mut tx)?;
                continue;
            }
            (_, None) => answer(Err(anyhow!("a data connection only moves blobs"))),
            (Request::Info, Some(repo)) => match repo.info() {
                Ok(info) => Response::Info(info),
                Err(e) => answer(Err(e)),
            },
            (Request::VersionVector, Some(repo)) => {
                Response::VersionVector(repo.store.version_vector())
            }
            (Request::EventsSince(theirs), Some(repo)) => {
                answer(repo.store.events_since(&theirs, &mut |entries| {
                    write_message(&mut tx, &Response::Events(entries))
                }))
            }
            (Request::Apply(entries), Some(repo)) => answer(repo.apply(entries)),
            (Request::Record(delivered), Some(repo)) => {
                // Only what really arrived: a blob a data connection refused
                // was reported there, and must not be claimed here.
                let wanted: Vec<Wanted> = delivered
                    .into_iter()
                    .filter(|(blob, _)| blobs.path(blob).exists())
                    .map(|(blob, size)| Wanted {
                        blob,
                        size,
                        path: Vec::new(),
                    })
                    .collect();
                answer(repo.store.append(present(repo.id(), &wanted), &[]))
            }
            (Request::Fsck, Some(repo)) => match crate::ops::fsck(repo) {
                Ok((checked, lost)) => Response::Checked { checked, lost },
                Err(e) => answer(Err(e)),
            },
        };
        write_message(&mut tx, &response)?;
        flush_if_idle(&rx, &mut tx)?;
    }
    tx.flush()?;
    Ok(())
}

/// Before waiting on the client, lets it have what was written for it. While
/// more requests are already buffered the answers keep accumulating instead.
fn flush_if_idle<R: Read>(rx: &BufReader<R>, tx: &mut impl Write) -> Result<()> {
    if rx.buffer().is_empty() {
        tx.flush()?;
    }
    Ok(())
}
