use amber_next::model::{Event, RepoId};
use amber_next::ops::{self, Selector};
use amber_next::remote::{self, Spec};
use amber_next::repo::{Blobs, Repo, display};
use amber_next::scan::{Mode, State, scan};
use amber_next::ui::{Ui, Unit};
use amber_next::wire;
use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use std::collections::BTreeMap;
use std::io::IsTerminal;
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
#[command(name = "amber-next", about = "amber, as an experiment")]
struct Cli {
    /// Run as if started in this directory.
    #[arg(short = 'C', long, global = true)]
    path: Option<PathBuf>,
    /// Share content between the tree and the blob store by reflink where
    /// the filesystem can, by hard link where it cannot. The default.
    #[arg(long, global = true, conflicts_with = "prefer_hard_links")]
    prefer_ref_links: bool,
    /// Share content between the tree and the blob store by hard link.
    #[arg(long, global = true)]
    prefer_hard_links: bool,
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
    /// List files whose content is not here - or not at a remote - and who
    /// has it.
    Missing {
        remote: Option<String>,
        /// Count per directory, to this depth, instead of listing files.
        #[arg(short, long, num_args = 0..=1, default_missing_value = "0")]
        summary: Option<usize>,
    },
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
    /// Search a directory outside the repository - an old copy, a backup -
    /// for content the repository lacks, and take it in without copying
    /// where the filesystem allows. The directory is only read.
    Assimilate { source: PathBuf },
    /// Check that every blob is still what it should be - here, or at a remote.
    Fsck {
        remote: Option<String>,
        /// Read every object of a store and check its content, rather than
        /// compare names, sizes and tags with what it lists. A repository
        /// always reads everything.
        #[arg(long)]
        deep: bool,
    },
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
    remote::connect(&spec, name, &repo.id())
}

fn label(state: State) -> &'static str {
    match state {
        State::New => "new",
        State::Ok => "verified",
        // The content is in the tree or in the blob store, but not both.
        State::Unstored | State::Missing { available: true } => "incomplete",
        State::Modified => "altered",
        State::Outdated => "outdated",
        State::Missing { available: false } => "missing",
    }
}

/// What a status scan says about each file.
#[derive(PartialEq)]
enum Show {
    Nothing,
    Changes,
    Everything,
}

/// Runs a status scan, printing a line per file worth mentioning as it is
/// come across, and returns how many files are in each state.
fn status(repo: &Repo, show: Show) -> Result<BTreeMap<&'static str, u64>> {
    let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
    repo.ui
        .phase("comparing the tree with the repository", Unit::Bytes);
    scan(repo, Mode::Status, &mut |item| {
        *counts.entry(label(item.state)).or_default() += 1;
        if show == Show::Everything || (show == Show::Changes && item.state != State::Ok) {
            repo.ui
                .print(&format!("{} {}", label(item.state), display(&item.path)));
        }
        Ok(())
    })?;
    repo.ui.done();
    Ok(counts)
}

/// A remote may be added if history can be shared with it without mixing
/// up two unrelated collections: one side has nothing yet, or they already
/// have a repository in common.
fn related(repo: &Repo, remote: &mut dyn remote::Remote) -> Result<bool> {
    let ours = repo.store.version_vector();
    let theirs = remote.version_vector()?;
    if repo.store.files(b"").next().is_none() || theirs.keys().any(|k| ours.contains_key(k)) {
        return Ok(true);
    }
    // A repository that has only ever been named has nothing to mix up.
    if theirs.values().sum::<u64>() > 16 {
        return Ok(false);
    }
    let mut only_names = true;
    remote.events_since(&Default::default(), &mut |entries| {
        only_names &= entries
            .iter()
            .all(|e| matches!(e.event, Event::Repo { .. }));
        Ok(())
    })?;
    Ok(only_names)
}

/// The files whose content `holder` lacks, listed or counted per directory.
fn missing(repo: &Repo, holder: RepoId, summary: Option<usize>) -> Result<()> {
    let say = |line: String| repo.ui.print(&line);
    let start = Instant::now();
    let names = repo.store.repo_names()?;
    let mut count = 0u64;
    let mut dirs: BTreeMap<Vec<u8>, (u64, u64)> = BTreeMap::new();
    let mut files = repo.store.files(b"");
    loop {
        let mut chunk = Vec::with_capacity(4096);
        for file in files.by_ref() {
            let (path, state) = file?;
            chunk.extend(state.blob.map(|blob| (path, blob)));
            if chunk.len() >= 4096 {
                break;
            }
        }
        if chunk.is_empty() {
            break;
        }
        let blobs: Vec<_> = chunk.iter().map(|(_, b)| *b).collect();
        let held = repo.store.held(&holder, &blobs)?;
        for ((path, blob), held) in chunk.iter().zip(held) {
            let lacking = held.is_none();
            count += u64::from(lacking);
            match summary {
                Some(depth) => {
                    let mut parts: Vec<&[u8]> = path.split(|b| *b == b'/').collect();
                    parts.pop();
                    parts.truncate(depth);
                    for n in 0..=parts.len() {
                        let tally = dirs.entry(parts[..n].join(&b'/')).or_default();
                        tally.0 += u64::from(lacking);
                        tally.1 += 1;
                    }
                }
                None if lacking => {
                    let mut holders: Vec<String> = repo
                        .store
                        .holders(blob)?
                        .iter()
                        .map(|r| names.get(r).cloned().unwrap_or_else(|| r.to_string()))
                        .collect();
                    holders.sort();
                    holders.dedup();
                    let detail = if holders.is_empty() {
                        "(lost - no known location)".to_string()
                    } else {
                        format!("(exists in: {})", holders.join(", "))
                    };
                    say(format!("missing {} {detail}", display(path)));
                }
                None => {}
            }
        }
    }
    let took = start.elapsed();
    match summary {
        None if count == 0 => say("no files missing".into()),
        None => say(format!(
            "detected {count} missing files and {count} missing blobs in {took:.2?}"
        )),
        Some(_) => {
            let total = dirs.remove(&Vec::new());
            for (dir, (lacking, total)) in dirs {
                if lacking > 0 {
                    let dir = display(&dir);
                    say(format!("{dir}/ {lacking} missing ({total} total)"));
                }
            }
            say(match total {
                Some((lacking, total)) => {
                    format!("detected {lacking} missing files out of {total} files in {took:.2?}.")
                }
                None => format!("no files detected in {took:.2?}."),
            });
        }
    }
    Ok(())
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
            let repo = Repo::init(&cwd, &name)?;
            println!("initialised repository {name} ({})", repo.id());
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
    if cli.prefer_hard_links {
        repo.blobs.hard_links_only();
    }
    repo.ui = Ui::new(&Repo::log_dir(&root), std::io::stderr().is_terminal());
    let args: Vec<String> = std::env::args().skip(1).collect();
    repo.ui.log(|| format!("amber-next {}", args.join(" ")));
    let rel =
        |paths: &[PathBuf]| -> Result<Vec<_>> { paths.iter().map(|p| repo.rel(&cwd, p)).collect() };
    let select = |path: &PathBuf| -> Result<Selector> {
        Ok(Selector {
            path: repo.rel(&cwd, path)?,
            dir: path.as_os_str().as_bytes().ends_with(b"/"),
        })
    };

    // Lines go out as they come, above the progress bar if one is up.
    let say = |line: String| repo.ui.print(&line);
    let mut failure: Option<&str> = None;
    match cli.command {
        Cmd::Init { .. } | Cmd::Serve { .. } => unreachable!("handled above"),
        Cmd::Add { verbose } => {
            let mut added = 0u64;
            repo.ui.phase("adding new files", Unit::Bytes);
            scan(&repo, Mode::Add, &mut |item| {
                if item.added {
                    added += 1;
                    if verbose {
                        say(format!("added {}", display(&item.path)));
                    }
                }
                Ok(())
            })?;
            say(format!("added {added} files in {:.2?}", start.elapsed()));
        }
        Cmd::Status { verbose } => {
            let show = if verbose {
                Show::Everything
            } else {
                Show::Changes
            };
            let counts = status(&repo, show)?;
            let order = [
                ("altered", "altered"),
                ("new", "new"),
                ("missing", "missing"),
                ("outdated", "outdated"),
                ("incomplete", "incomplete"),
                ("verified", "materialised"),
            ];
            let parts: Vec<String> = order
                .iter()
                .filter_map(|(key, name)| counts.get(key).map(|n| format!("{n} {name} files")))
                .collect();
            say(if parts.is_empty() {
                "no files detected".into()
            } else {
                format!("detected {} in {:.2?}", parts.join(", "), start.elapsed())
            });
        }
        Cmd::Missing {
            remote: name,
            summary,
        } => {
            let holder = match &name {
                None => repo.id(),
                Some(name) => connect(&repo, name)?.info()?.id,
            };
            missing(&repo, holder, summary)?;
        }
        Cmd::Orphaned => {
            let (mut count, mut bytes) = (0u64, 0u64);
            ops::orphaned(&repo, &mut |blob, size, paths| {
                if paths.is_empty() {
                    say(format!("{blob} (no known file)"));
                }
                for path in paths {
                    say(format!("{blob} {}", display(path)));
                }
                count += 1;
                bytes += size;
                Ok(())
            })?;
            say(format!(
                "{count} orphaned blobs ({bytes} bytes) in {:.2?}",
                start.elapsed()
            ));
        }
        Cmd::Remove { paths, hard } => {
            let selectors = paths.iter().map(select).collect::<Result<Vec<_>>>()?;
            let report = ops::rm(&repo, &selectors, hard)?;
            failure = report.failed.then_some("remove encountered errors");
        }
        Cmd::Move {
            source,
            destination,
        } => {
            let report = ops::mv(&repo, &select(&source)?, &select(&destination)?)?;
            failure = report.failed.then_some("move encountered errors");
        }
        Cmd::Assimilate { source } => {
            let done = ops::assimilate(&repo, &cwd.join(source))?;
            say(format!(
                "assimilated {} blobs ({} bytes) in {:.2?}: read {} files, passed over {} \
                 that could not be needed, {} blobs still missing",
                done.blobs,
                done.bytes,
                start.elapsed(),
                done.read,
                done.passed_over,
                done.still_missing
            ));
            let changed = remote::materialise(&repo)?;
            say(format!("materialised {changed} files"));
        }
        Cmd::Fsck { remote: None, .. } => {
            let (checked, _) = ops::fsck(&repo)?;
            say(format!(
                "checked {checked} blobs in {:.2?}",
                start.elapsed()
            ));
            // What that means for the tree.
            let counts = status(&repo, Show::Nothing)?;
            let count = |key| counts.get(key).copied().unwrap_or(0);
            say(match (count("altered"), count("incomplete")) {
                (0, 0) => "found no altered and no incomplete files".into(),
                (altered, incomplete) => {
                    format!("detected {altered} altered files and {incomplete} incomplete files")
                }
            });
        }
        Cmd::Fsck {
            remote: Some(name),
            deep,
        } => {
            let mut remote = connect(&repo, &name)?;
            remote::sync(&repo, remote.as_mut())?;
            let (checked, lost) = remote.verify(&repo, deep)?;
            remote::sync(&repo, remote.as_mut())?;
            say(format!(
                "checked {checked} blobs at {name} in {:.2?}: {lost} lost",
                start.elapsed()
            ));
        }
        Cmd::Sync { remote: name } => {
            if let Some(name) = name {
                let mut remote = connect(&repo, &name)?;
                remote::sync(&repo, remote.as_mut())?;
                say(format!(
                    "synchronised with {name} in {:.2?}",
                    start.elapsed()
                ));
            }
            let changed = remote::materialise(&repo)?;
            say(format!(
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
            say(format!(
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
            say(format!(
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
            // Make sure it answers, and is no stranger, before writing it down.
            let mut remote = remote::connect(&spec, &name, &repo.id())?;
            let info = remote.info()?;
            if !related(&repo, remote.as_mut())? {
                bail!(
                    "repository {} shares no history with this repository",
                    info.name
                );
            }
            repo.store.put_remote(&name, &spec)?;
            say(format!("added remote {name}: repository {}", info.name));
        }
        Cmd::Remote {
            command: RemoteCmd::List,
        } => {
            for (name, spec) in repo.store.remotes::<Spec>()? {
                say(format!("{name}: {spec:?}"));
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
            say(format!("renamed repository to {name}"));
        }
    }

    repo.blobs.tidy();
    repo.ui.flush();
    match failure {
        Some(failure) => bail!("{failure}"),
        None => Ok(()),
    }
}
