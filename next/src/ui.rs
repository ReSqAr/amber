//! What the user sees while a command runs, and what is kept afterwards.
//!
//! On a terminal a phase shows what it is doing and to whom, a bar over the
//! bytes with the files counted beside it, speed, time taken and time left,
//! and under it a line for each larger file in flight. All of it goes away
//! when the phase ends. Whatever the terminal, every run writes a log file,
//! with a line on how far the phase has come every half minute.

use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

/// How many runs' logs are kept.
const KEEP: usize = 50;
/// A file gets a line of its own while it is worked on if it is at least
/// this large, and no more than this many have one.
const NAMED_FROM: u64 = 1024 * 1024;
const NAMED: usize = 8;
/// How often the log is told how far a phase has come, in seconds.
const NOTE_EVERY: u64 = 30;

#[derive(Clone, Copy, PartialEq)]
pub enum Unit {
    Files,
    Bytes,
}

struct Phase {
    name: String,
    unit: Unit,
    bar: ProgressBar,
    started: Instant,
}

pub struct Ui {
    visible: bool,
    lines: MultiProgress,
    phase: RwLock<Option<Phase>>,
    files_done: AtomicU64,
    files_expected: AtomicU64,
    bytes_done: AtomicU64,
    bytes_expected: AtomicU64,
    /// When the log last heard of the phase, in seconds since it began.
    noted: AtomicU64,
    named: AtomicUsize,
    log: Mutex<Option<BufWriter<File>>>,
    /// Where output lines go. Nowhere, for a silent one: the far end of a
    /// connection speaks its protocol on stdout.
    out: Mutex<Option<BufWriter<std::io::Stdout>>>,
}

impl Default for Ui {
    fn default() -> Self {
        Self::silent()
    }
}

/// A file that has a line of its own for as long as this is kept.
pub struct Named<'a> {
    ui: &'a Ui,
    line: ProgressBar,
}

impl Drop for Named<'_> {
    fn drop(&mut self) {
        self.line.finish_and_clear();
        self.ui.lines.remove(&self.line);
        self.ui.named.fetch_sub(1, Ordering::Relaxed);
    }
}

fn human(bytes: u64) -> String {
    indicatif::HumanBytes(bytes).to_string()
}

impl Ui {
    fn with(
        visible: bool,
        log: Option<BufWriter<File>>,
        out: Option<BufWriter<std::io::Stdout>>,
    ) -> Self {
        let target = if visible {
            ProgressDrawTarget::stderr_with_hz(8)
        } else {
            ProgressDrawTarget::hidden()
        };
        Self {
            visible,
            lines: MultiProgress::with_draw_target(target),
            phase: RwLock::new(None),
            files_done: AtomicU64::new(0),
            files_expected: AtomicU64::new(0),
            bytes_done: AtomicU64::new(0),
            bytes_expected: AtomicU64::new(0),
            noted: AtomicU64::new(0),
            named: AtomicUsize::new(0),
            log: Mutex::new(log),
            out: Mutex::new(out),
        }
    }

    /// Shows nothing and keeps nothing - for the far end of a connection and
    /// for tests.
    pub fn silent() -> Self {
        Self::with(false, None, None)
    }

    /// Logs to a new file in `log_dir`; shows progress if `visible`.
    pub fn new(log_dir: &Path, visible: bool) -> Self {
        let log = (|| {
            fs::create_dir_all(log_dir).ok()?;
            let mut old: Vec<_> = fs::read_dir(log_dir)
                .ok()?
                .filter_map(|e| Some(e.ok()?.path()))
                .collect();
            old.sort();
            for path in old.iter().rev().skip(KEEP - 1) {
                let _ = fs::remove_file(path);
            }
            let name = chrono::Utc::now().format("%Y%m%dT%H%M%S%.3fZ.log");
            Some(BufWriter::new(
                File::create(log_dir.join(name.to_string())).ok()?,
            ))
        })();
        Self::with(visible, log, Some(BufWriter::new(std::io::stdout())))
    }

    /// Writes a line to the log file. The line is only built if there is one.
    pub fn log(&self, line: impl FnOnce() -> String) {
        if let Some(log) = self.log.lock().expect("log").as_mut() {
            let now = chrono::Utc::now().format("%H:%M:%S%.3f");
            let _ = writeln!(log, "{now} {}", line());
        }
    }

    /// Prints a line of the command's output, and logs it. Lines go out as
    /// they come - a command reporting on every file holds none of them.
    pub fn print(&self, line: &str) {
        self.log(|| line.to_string());
        let mut guard = self.out.lock().expect("out");
        let Some(out) = guard.as_mut() else { return };
        if self.visible {
            // Above the progress display, without tearing it.
            self.lines.suspend(|| {
                let _ = writeln!(out, "{line}");
                let _ = out.flush();
            });
        } else {
            let _ = writeln!(out, "{line}");
        }
    }

    /// Starts a phase, ending the one before. `name` says what is done and
    /// to whom: "sending to hetzner". Its length is not known yet:
    /// [`Ui::grow`] extends it as the work is discovered.
    pub fn phase(&self, name: &str, unit: Unit) {
        self.done();
        self.log(|| format!("-- {name}"));
        for counter in [
            &self.files_done,
            &self.files_expected,
            &self.bytes_done,
            &self.bytes_expected,
            &self.noted,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
        let template = match unit {
            Unit::Files => {
                "{msg}\n{bar:40.cyan/blue} {human_pos}/{human_len} files  {per_sec}  \
                 {elapsed} gone, {eta} left"
            }
            Unit::Bytes => {
                "{msg}\n{bar:40.cyan/blue} {bytes}/{total_bytes}  {prefix}  {bytes_per_sec}  \
                 {elapsed} gone, {eta} left"
            }
        };
        let bar = ProgressBar::new(0)
            .with_style(ProgressStyle::with_template(template).expect("valid template"))
            .with_message(name.to_string())
            .with_prefix("0/0 files");
        let bar = self.lines.add(bar);
        if self.visible {
            bar.enable_steady_tick(Duration::from_millis(250));
        }
        *self.phase.write().expect("phase") = Some(Phase {
            name: name.to_string(),
            unit,
            bar,
            started: Instant::now(),
        });
    }

    fn files(&self, phase: &Phase) {
        if self.visible && phase.unit == Unit::Bytes {
            let done = indicatif::HumanCount(self.files_done.load(Ordering::Relaxed));
            let expected = indicatif::HumanCount(self.files_expected.load(Ordering::Relaxed));
            phase.bar.set_prefix(format!("{done}/{expected} files"));
        }
    }

    /// Tells the log how far the phase is, if it has not heard for a while.
    fn note(&self, phase: &Phase) {
        let now = phase.started.elapsed().as_secs();
        let last = self.noted.load(Ordering::Relaxed);
        if now >= last + NOTE_EVERY
            && self
                .noted
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            self.log(|| self.standing(phase));
        }
    }

    fn standing(&self, phase: &Phase) -> String {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let (files, of_files) = (load(&self.files_done), load(&self.files_expected));
        let bytes = match phase.unit {
            Unit::Files => String::new(),
            Unit::Bytes => format!(
                ", {} of {}",
                human(load(&self.bytes_done)),
                human(load(&self.bytes_expected))
            ),
        };
        let took = phase.started.elapsed().as_secs();
        format!(
            "{}: {files} of {of_files} files{bytes} after {took} s",
            phase.name
        )
    }

    /// There is more to do than was known: this many files, of this size.
    pub fn grow(&self, files: u64, bytes: u64) {
        self.files_expected.fetch_add(files, Ordering::Relaxed);
        self.bytes_expected.fetch_add(bytes, Ordering::Relaxed);
        if let Some(phase) = self.phase.read().expect("phase").as_ref() {
            phase.bar.inc_length(match phase.unit {
                Unit::Files => files,
                Unit::Bytes => bytes,
            });
            self.files(phase);
        }
    }

    /// This much of a file has been dealt with.
    pub fn advance(&self, bytes: u64) {
        self.bytes_done.fetch_add(bytes, Ordering::Relaxed);
        if let Some(phase) = self.phase.read().expect("phase").as_ref() {
            if phase.unit == Unit::Bytes {
                phase.bar.inc(bytes);
            }
            self.note(phase);
        }
    }

    /// A file has been dealt with. Its bytes are counted by [`Ui::advance`].
    pub fn file(&self) {
        self.files_done.fetch_add(1, Ordering::Relaxed);
        if let Some(phase) = self.phase.read().expect("phase").as_ref() {
            if phase.unit == Unit::Files {
                phase.bar.inc(1);
            }
            self.files(phase);
            self.note(phase);
        }
    }

    /// A file of this size has been dealt with, all at once.
    pub fn inc(&self, bytes: u64) {
        self.advance(bytes);
        self.file();
    }

    /// Gives a file that is being worked on a line of its own, if it is
    /// large enough to be seen and there is room. The name is only built if
    /// it is shown.
    pub fn named(&self, size: u64, name: impl FnOnce() -> String) -> Option<Named<'_>> {
        if !self.visible || size < NAMED_FROM {
            return None;
        }
        if self.named.fetch_add(1, Ordering::Relaxed) >= NAMED {
            self.named.fetch_sub(1, Ordering::Relaxed);
            return None;
        }
        let style = ProgressStyle::with_template("  {spinner} {msg}").expect("valid template");
        let line = ProgressBar::new_spinner()
            .with_style(style)
            .with_message(format!("{}  ({})", name(), human(size)));
        let line = self.lines.add(line);
        line.enable_steady_tick(Duration::from_millis(250));
        Some(Named { ui: self, line })
    }

    /// Ends the phase and clears what it showed.
    pub fn done(&self) {
        if let Some(phase) = self.phase.write().expect("phase").take() {
            self.log(|| self.standing(&phase));
            phase.bar.finish_and_clear();
            self.lines.remove(&phase.bar);
        }
    }

    pub fn flush(&self) {
        self.done();
        if let Some(log) = self.log.lock().expect("log").as_mut() {
            let _ = log.flush();
        }
        if let Some(out) = self.out.lock().expect("out").as_mut() {
            let _ = out.flush();
        }
    }
}

impl Drop for Ui {
    fn drop(&mut self) {
        self.flush();
    }
}
