use amber_next::model::Event;
use amber_next::remote::{self, Spec};
use amber_next::repo::{Blobs, Repo, display};
use amber_next::scan::{Mode, State, scan};
use amber_next::ui::{Ui, Unit};
use amber_next::{ops, wire};
use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use std::collections::BTreeMap;
use std::io::{IsTerminal, Write};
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
    /// List blobs held here that no file refers to any more.
    Orphaned,
    /// Stop tracking files.
    #[command(visible_alias = "rm")]
    Remove {
        paths: Vec<PathBuf>,
        /// Also delete the files from disk.
        #[arg(long)]
        hard: bool,
    },
    /// Move a tracked file or directory within the repository.
    #[command(visible_alias = "mv")]
    Move {
        source: PathBuf,
        destination: PathBuf,
    },
    /// Check that every blob is still what it should be - here, or at a remote.
    Fsck { remote: Option<String> },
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
    Config {
        #[command(subcommand)]
        command: ConfigCmd,
    },
    /// Serve the repository at PATH on stdin and stdout.
    Serve {
        path: PathBuf,
        /// Move blobs only, without opening the database.
        #[arg(long)]
        data: bool,
    },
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

#[derive(Subcommand)]
enum ConfigCmd {
    /// Rename this repository.
    SetName { name: String },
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

    // The two commands that do not work on an existing repository here.
    match cli.command {
        Cmd::Init { name } => {
            Repo::init(&cwd, &name)?;
            println!("initialised repository {name}");
            return Ok(());
        }
        Cmd::Serve { path, data } => {
            let blobs = Blobs::open(&path)?;
            let repo = if data { None } else { Some(Repo::open(&path)?) };
            return wire::serve(
                &blobs,
                repo,
                std::io::stdin().lock(),
                std::io::stdout().lock(),
            );
        }
        _ => {}
    }

    let root = Repo::find_root(&cwd)?;
    let mut repo = Repo::open(&root)?;
    repo.ui = Ui::new(&Repo::log_dir(&root), std::io::stderr().is_terminal());
    let args: Vec<String> = std::env::args().skip(1).collect();
    repo.ui.log(|| format!("amber-next {}", args.join(" ")));
    let rel =
        |paths: &[PathBuf]| -> Result<Vec<_>> { paths.iter().map(|p| repo.rel(&cwd, p)).collect() };

    // Lines are collected while a progress bar may be up and printed after.
    let mut out: Vec<String> = Vec::new();
    match cli.command {
        Cmd::Init { .. } | Cmd::Serve { .. } => unreachable!("handled above"),
        Cmd::Add { verbose } => {
            let mut added = 0u64;
            repo.ui.phase("adding", Unit::Bytes);
            scan(&repo, Mode::Add, &mut |item| {
                if item.added {
                    added += 1;
                    if verbose {
                        out.push(format!("added {}", display(&item.path)));
                    }
                }
                Ok(())
            })?;
            out.push(format!("added {added} files in {:.2?}", start.elapsed()));
        }
        Cmd::Status { verbose } => {
            let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
            repo.ui.phase("checking", Unit::Bytes);
            scan(&repo, Mode::Status, &mut |item| {
                *counts.entry(label(item.state)).or_default() += 1;
                if verbose || item.state != State::Ok {
                    out.push(format!("{} {}", label(item.state), display(&item.path)));
                }
                Ok(())
            })?;
            let summary: Vec<String> = counts.iter().map(|(k, v)| format!("{v} {k}")).collect();
            out.push(format!("{} in {:.2?}", summary.join(", "), start.elapsed()));
        }
        Cmd::Missing => {
            let names = repo.store.repo_names()?;
            let mut tracked = Vec::new();
            for file in repo.store.files(b"") {
                let (path, state) = file?;
                tracked.extend(state.blob.map(|blob| (path, blob)));
            }
            let mut count = 0u64;
            for chunk in tracked.chunks(4096) {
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
                        let holders = holders.join(", ");
                        out.push(format!("missing {} (exists in: {holders})", display(path)));
                    }
                }
            }
            out.push(format!("{count} files missing"));
        }
        Cmd::Orphaned => {
            let orphaned = ops::orphaned(&repo)?;
            let bytes: u64 = orphaned.iter().map(|(_, size)| size).sum();
            out.extend(orphaned.iter().map(|(blob, _)| format!("orphaned {blob}")));
            out.push(format!("{} orphaned blobs, {bytes} bytes", orphaned.len()));
        }
        Cmd::Remove { paths, hard } => {
            let count = ops::rm(&repo, &rel(&paths)?, hard)?;
            out.push(format!("removed {count} files"));
        }
        Cmd::Move {
            source,
            destination,
        } => {
            let count = ops::mv(&repo, &rel(&[source])?[0], &rel(&[destination])?[0])?;
            out.push(format!("moved {count} files"));
        }
        Cmd::Fsck { remote: name } => {
            let (checked, lost) = match &name {
                None => ops::fsck(&repo)?,
                Some(name) => {
                    let mut remote = connect(&repo, name)?;
                    remote::sync(&repo, remote.as_mut())?;
                    let result = remote.verify(&repo)?;
                    remote::sync(&repo, remote.as_mut())?;
                    result
                }
            };
            out.push(format!(
                "checked {checked} blobs in {:.2?}: {lost} lost",
                start.elapsed()
            ));
        }
        Cmd::Sync { remote: name } => {
            if let Some(name) = name {
                let mut remote = connect(&repo, &name)?;
                remote::sync(&repo, remote.as_mut())?;
                out.push(format!(
                    "synchronised with {name} in {:.2?}",
                    start.elapsed()
                ));
            }
            let changed = remote::materialise(&repo)?;
            out.push(format!(
                "materialised {changed} files in {:.2?}",
                start.elapsed()
            ));
        }
        Cmd::Push {
            remote: name,
            paths,
        } => {
            let mut remote = connect(&repo, &name)?;
            let count = remote::push(&repo, remote.as_mut(), &rel(&paths)?)?;
            out.push(format!(
                "pushed {count} blobs via {name} in {:.2?}",
                start.elapsed()
            ));
        }
        Cmd::Pull {
            remote: name,
            paths,
        } => {
            let mut remote = connect(&repo, &name)?;
            let count = remote::pull(&repo, remote.as_mut(), &rel(&paths)?)?;
            out.push(format!(
                "pulled {count} blobs via {name} in {:.2?}",
                start.elapsed()
            ));
        }
        Cmd::Remote {
            command:
                RemoteCmd::Add {
                    name,
                    kind,
                    parameter,
                },
        } => {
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
            out.push(format!("added remote {name}: repository {}", info.name));
        }
        Cmd::Remote {
            command: RemoteCmd::List,
        } => {
            for (name, spec) in repo.store.remotes::<Spec>()? {
                out.push(format!("{name}: {spec:?}"));
            }
        }
        Cmd::Config {
            command: ConfigCmd::SetName { name },
        } => {
            let event = Event::Repo {
                repo: repo.id(),
                name: name.clone(),
            };
            repo.store.append(vec![event], &[])?;
            out.push(format!("renamed repository to {name}"));
        }
    }

    repo.ui.flush();
    let stdout = std::io::stdout();
    let mut stdout = std::io::BufWriter::new(stdout.lock());
    for line in &out {
        writeln!(stdout, "{line}")?;
        repo.ui.log(|| line.clone());
    }
    Ok(())
}
