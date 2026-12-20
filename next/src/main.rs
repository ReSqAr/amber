use amber_next::model::Event;
use amber_next::remote::{self, Spec};
use amber_next::repo::{Repo, display};
use amber_next::scan::{Mode, State, scan};
use amber_next::wire;
use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
#[command(name = "amber-next", about = "amber, as an experiment")]
struct Cli {
    /// Run as if started in this directory.
    #[arg(short = 'C', long, global = true)]
    path: Option<PathBuf>,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create a repository here.
    Init { name: String },
    /// Take every new file into the repository.
    Add {
        #[arg(short, long)]
        verbose: bool,
    },
    /// Compare the tree with the repository.
    Status {
        #[arg(short, long)]
        verbose: bool,
    },
    /// List files whose content is not here, and who has it.
    Missing,
    /// Stop tracking files and delete them.
    Rm { paths: Vec<PathBuf> },
    /// Exchange history with a remote and bring the tree up to date.
    Sync { remote: Option<String> },
    /// Send a remote the files it lacks.
    Push { remote: String, paths: Vec<PathBuf> },
    /// Fetch the files this repository lacks from a remote.
    Pull { remote: String, paths: Vec<PathBuf> },
    Remote {
        #[command(subcommand)]
        command: RemoteCmd,
    },
    /// Serve the repository at PATH on stdin and stdout.
    Serve { path: PathBuf },
}

#[derive(Subcommand)]
enum RemoteCmd {
    /// KIND is `local` (a repository at a path), `ssh` (user@host:/path),
    /// `command`, `dir` (a store in a directory) or `s3` (s3://bucket/prefix).
    Add {
        name: String,
        kind: String,
        parameter: String,
    },
    List,
}

fn connect(repo: &Repo, name: &str) -> Result<Box<dyn remote::Remote>> {
    let spec: Spec = repo
        .store
        .get_remote(name)?
        .with_context(|| format!("connection {name} not found"))?;
    remote::connect(&spec)
}

fn label(state: State) -> &'static str {
    match state {
        State::New => "new",
        State::Ok => "ok",
        State::Unstored => "unstored",
        State::Modified => "modified",
        State::Outdated => "outdated",
        State::Missing { available: true } => "missing",
        State::Missing { available: false } => "missing (not here)",
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let cwd = match cli.path {
        Some(path) => path.canonicalize()?,
        None => std::env::current_dir()?,
    };
    let start = Instant::now();
    let out = std::io::stdout();
    let mut out = std::io::BufWriter::new(out.lock());

    match cli.command {
        Cmd::Init { name } => {
            Repo::init(&cwd, &name)?;
            writeln!(out, "initialised repository {name}")?;
        }
        Cmd::Add { verbose } => {
            let repo = Repo::find(&cwd)?;
            let mut added = 0u64;
            scan(&repo, Mode::Add, &mut |item| {
                if item.added {
                    added += 1;
                    if verbose {
                        writeln!(out, "added {}", display(&item.path))?;
                    }
                }
                Ok(())
            })?;
            writeln!(out, "added {added} files in {:.2?}", start.elapsed())?;
        }
        Cmd::Status { verbose } => {
            let repo = Repo::find(&cwd)?;
            let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
            scan(&repo, Mode::Status, &mut |item| {
                *counts.entry(label(item.state)).or_default() += 1;
                if verbose || item.state != State::Ok {
                    writeln!(out, "{} {}", label(item.state), display(&item.path))?;
                }
                Ok(())
            })?;
            let summary: Vec<String> = counts.iter().map(|(k, v)| format!("{v} {k}")).collect();
            writeln!(out, "{} in {:.2?}", summary.join(", "), start.elapsed())?;
        }
        Cmd::Missing => {
            let repo = Repo::find(&cwd)?;
            let names = repo.store.repo_names()?;
            let mut count = 0u64;
            let mut pending = Vec::new();
            for file in repo.store.files(b"") {
                let (path, state) = file?;
                if let Some(blob) = state.blob {
                    pending.push((path, blob));
                }
            }
            for chunk in pending.chunks(4096) {
                let blobs: Vec<_> = chunk.iter().map(|(_, b)| *b).collect();
                let held = repo.store.held(&repo.id(), &blobs)?;
                for ((path, blob), held) in chunk.iter().zip(held) {
                    if held.is_none() {
                        count += 1;
                        let holders: Vec<String> = repo
                            .store
                            .holders(blob)?
                            .iter()
                            .map(|r| names.get(r).cloned().unwrap_or_else(|| r.to_string()))
                            .collect();
                        writeln!(
                            out,
                            "missing {} (exists in: {})",
                            display(path),
                            holders.join(", ")
                        )?;
                    }
                }
            }
            writeln!(out, "{count} files missing")?;
        }
        Cmd::Rm { paths } => {
            let repo = Repo::find(&cwd)?;
            let mut events = Vec::new();
            let mut gone = Vec::new();
            for path in &paths {
                let prefix = repo.rel(&cwd, path)?;
                for file in repo.store.files(&prefix) {
                    let (path, state) = file?;
                    if !path.starts_with(&prefix) {
                        break;
                    }
                    let rest = &path[prefix.len()..];
                    if state.blob.is_some() && (rest.is_empty() || rest[0] == b'/') {
                        match std::fs::remove_file(repo.abs(&path)) {
                            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                                return Err(e.into());
                            }
                            _ => {}
                        }
                        events.push(Event::File {
                            path: path.clone(),
                            blob: None,
                        });
                        gone.push(path);
                    }
                }
            }
            if events.is_empty() {
                bail!("no tracked files under the given paths");
            }
            writeln!(out, "deleted {} files", events.len())?;
            repo.store.append(events, &[])?;
            repo.store.forget_seen(&gone)?;
        }
        Cmd::Sync { remote: name } => {
            let repo = Repo::find(&cwd)?;
            if let Some(name) = name {
                let mut remote = connect(&repo, &name)?;
                remote::sync(&repo, remote.as_mut())?;
                writeln!(out, "synchronised with {name} in {:.2?}", start.elapsed())?;
            }
            let changed = remote::materialise(&repo)?;
            writeln!(
                out,
                "materialised {changed} files in {:.2?}",
                start.elapsed()
            )?;
        }
        Cmd::Push {
            remote: name,
            paths,
        } => {
            let repo = Repo::find(&cwd)?;
            let paths = paths
                .iter()
                .map(|p| repo.rel(&cwd, p))
                .collect::<Result<Vec<_>>>()?;
            let mut remote = connect(&repo, &name)?;
            let count = remote::push(&repo, remote.as_mut(), &paths)?;
            writeln!(
                out,
                "pushed {count} blobs via {name} in {:.2?}",
                start.elapsed()
            )?;
        }
        Cmd::Pull {
            remote: name,
            paths,
        } => {
            let repo = Repo::find(&cwd)?;
            let paths = paths
                .iter()
                .map(|p| repo.rel(&cwd, p))
                .collect::<Result<Vec<_>>>()?;
            let mut remote = connect(&repo, &name)?;
            let count = remote::pull(&repo, remote.as_mut(), &paths)?;
            writeln!(
                out,
                "pulled {count} blobs via {name} in {:.2?}",
                start.elapsed()
            )?;
        }
        Cmd::Remote {
            command:
                RemoteCmd::Add {
                    name,
                    kind,
                    parameter,
                },
        } => {
            let repo = Repo::find(&cwd)?;
            let spec = match kind.as_str() {
                "local" => Spec::Local(parameter),
                "command" => Spec::Command(parameter),
                "dir" => Spec::Dir(parameter),
                "s3" => Spec::S3(parameter),
                "ssh" => {
                    let (host, path) = parameter
                        .split_once(':')
                        .context("expected user@host:/path")?;
                    Spec::Command(format!("ssh {host} amber-next serve '{path}'"))
                }
                other => bail!("unknown kind of remote: {other}"),
            };
            // Make sure it answers before writing it down.
            let info = remote::connect(&spec)?.info()?;
            repo.store.put_remote(&name, &spec)?;
            writeln!(out, "added remote {name}: repository {}", info.name)?;
        }
        Cmd::Remote {
            command: RemoteCmd::List,
        } => {
            let repo = Repo::find(&cwd)?;
            for (name, spec) in repo.store.remotes::<Spec>()? {
                writeln!(out, "{name}: {spec:?}")?;
            }
        }
        Cmd::Serve { path } => {
            drop(out);
            let repo = Repo::open(&path)?;
            wire::serve(repo, std::io::stdin().lock(), std::io::stdout().lock())?;
        }
    }
    Ok(())
}
