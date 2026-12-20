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

use crate::model::{BlobId, Entry, Event, Info, VersionVector};
use crate::remote::Remote;
use crate::repo::Repo;
use anyhow::{Context, Result, anyhow, bail};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

/// How many answers may be outstanding. They are a few bytes each, so the
/// pipe holding them can never fill up and stall the server.
const WINDOW: usize = 64;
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
    /// Records the blobs put since the last one.
    PutBlobsEnd,
    /// Answered with `Blob` and that many bytes.
    GetBlob {
        blob: BlobId,
    },
}

#[derive(Serialize, Deserialize)]
enum Response {
    Info(Info),
    VersionVector(VersionVector),
    Events(Vec<Entry>),
    Blob { size: u64 },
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
fn read_blob(repo: &Repo, blob: &BlobId, size: u64, r: &mut impl Read) -> Result<()> {
    let mut body = r.take(size);
    let result = repo.ingest(blob, size, &mut body);
    io::copy(&mut body, &mut io::sink())?;
    result
}

// ---- client ---------------------------------------------------------------

pub struct Client {
    child: Child,
    tx: Option<BufWriter<ChildStdin>>,
    rx: BufReader<ChildStdout>,
    /// Requests sent whose answers have not been read.
    outstanding: usize,
    /// The first thing an unread answer complained about.
    failed: Option<anyhow::Error>,
}

impl Client {
    pub fn spawn(command: &str) -> Result<Self> {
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

    /// Sends a request and reads the first message of its answer.
    fn call(&mut self, request: &Request) -> Result<Response> {
        self.settle()?;
        write_message(self.tx(), request)?;
        match self.read()? {
            Response::Error(e) => bail!("remote: {e}"),
            response => Ok(response),
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        // Closing its stdin is how the server learns it is done.
        drop(self.tx.take());
        let _ = self.child.wait();
    }
}

impl Remote for Client {
    fn info(&mut self) -> Result<Info> {
        match self.call(&Request::Info)? {
            Response::Info(info) => Ok(info),
            _ => bail!("unexpected answer to Info"),
        }
    }

    fn version_vector(&mut self) -> Result<VersionVector> {
        match self.call(&Request::VersionVector)? {
            Response::VersionVector(vv) => Ok(vv),
            _ => bail!("unexpected answer to VersionVector"),
        }
    }

    fn events_since(
        &mut self,
        theirs: &VersionVector,
        sink: &mut dyn FnMut(Vec<Entry>) -> Result<()>,
    ) -> Result<()> {
        let mut response = self.call(&Request::EventsSince(theirs.clone()))?;
        loop {
            match response {
                Response::Events(entries) => sink(entries)?,
                Response::Done => return Ok(()),
                Response::Error(e) => bail!("remote: {e}"),
                _ => bail!("unexpected answer to EventsSince"),
            }
            response = self.read()?;
        }
    }

    fn apply(&mut self, entries: Vec<Entry>) -> Result<()> {
        self.post(&Request::Apply(entries))
    }

    fn settle(&mut self) -> Result<()> {
        self.drain()?;
        match self.failed.take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn send_blobs(&mut self, from: &Repo, blobs: &[(BlobId, u64)]) -> Result<()> {
        for (blob, size) in blobs {
            let mut file = File::open(from.blob_path(blob))?;
            self.post(&Request::PutBlob {
                blob: *blob,
                size: *size,
            })?;
            let sent = io::copy(&mut (&mut file).take(*size), self.tx())?;
            if sent != *size {
                bail!("blob {blob} is {sent} bytes on disk, {size} on record");
            }
        }
        self.post(&Request::PutBlobsEnd)
    }

    fn fetch_blobs(&mut self, into: &Repo, blobs: &[(BlobId, u64)]) -> Result<()> {
        self.settle()?;
        for window in blobs.chunks(WINDOW) {
            for (blob, _) in window {
                write_message(self.tx(), &Request::GetBlob { blob: *blob })?;
            }
            let mut failed = None;
            for (blob, _) in window {
                let result = match self.read()? {
                    Response::Blob { size } => read_blob(into, blob, size, &mut self.rx),
                    Response::Error(e) => Err(anyhow!("remote: {e}")),
                    _ => bail!("unexpected answer to GetBlob"),
                };
                if let Err(e) = result {
                    failed.get_or_insert(e);
                }
            }
            if let Some(e) = failed {
                return Err(e);
            }
        }
        Ok(())
    }
}

// ---- server ---------------------------------------------------------------

/// Answers requests about `repo` until the client hangs up.
pub fn serve(mut repo: Repo, rx: impl Read, tx: impl Write) -> Result<()> {
    let mut rx = BufReader::new(rx);
    let mut tx = BufWriter::new(tx);
    let mut received: Vec<(BlobId, u64)> = Vec::new();

    while let Some(request) = read_message::<Request>(&mut rx)? {
        let answer = |r: Result<()>| match r {
            Ok(()) => Response::Done,
            Err(e) => Response::Error(format!("{e:#}")),
        };
        let response = match request {
            Request::Info => match repo.info() {
                Ok(info) => Response::Info(info),
                Err(e) => answer(Err(e)),
            },
            Request::VersionVector => Response::VersionVector(repo.store.version_vector()),
            Request::EventsSince(theirs) => {
                answer(repo.store.events_since(&theirs, &mut |entries| {
                    write_message(&mut tx, &Response::Events(entries))
                }))
            }
            Request::Apply(entries) => answer(repo.apply(entries)),
            Request::PutBlob { blob, size } => {
                let result = read_blob(&repo, &blob, size, &mut rx);
                if result.is_ok() {
                    received.push((blob, size));
                }
                answer(result)
            }
            Request::PutBlobsEnd => {
                let events = received
                    .drain(..)
                    .map(|(blob, size)| Event::Blob {
                        repo: repo.id(),
                        blob,
                        size,
                        present: true,
                    })
                    .collect();
                answer(repo.store.append(events, &[]))
            }
            Request::GetBlob { blob } => {
                let opened = File::open(repo.blob_path(&blob))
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
