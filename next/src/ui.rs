//! What the user sees while a command runs, and what is kept afterwards: one
//! progress bar for the phase in hand, and a log file per run.

use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::{Mutex, RwLock};
use std::time::Duration;

/// How many runs' logs are kept.
const KEEP: usize = 50;

#[derive(Clone, Copy)]
pub enum Unit {
    Files,
    Bytes,
}

pub struct Ui {
    visible: bool,
    bar: RwLock<ProgressBar>,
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

impl Ui {
    /// Shows nothing and keeps nothing - for the far end of a connection and
    /// for tests.
    pub fn silent() -> Self {
        Self {
            visible: false,
            bar: RwLock::new(ProgressBar::hidden()),
            log: Mutex::new(None),
            out: Mutex::new(None),
        }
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
        Self {
            visible,
            bar: RwLock::new(ProgressBar::hidden()),
            log: Mutex::new(log),
            out: Mutex::new(Some(BufWriter::new(std::io::stdout()))),
        }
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
            // Above the progress bar, without tearing it.
            self.bar.read().expect("bar").suspend(|| {
                let _ = writeln!(out, "{line}");
                let _ = out.flush();
            });
        } else {
            let _ = writeln!(out, "{line}");
        }
    }

    /// Starts a phase, ending the one before. Its length is not known yet:
    /// [`Ui::grow`] extends it as the work is discovered.
    pub fn phase(&self, name: &str, unit: Unit) {
        self.done();
        self.log(|| format!("-- {name}"));
        if !self.visible {
            return;
        }
        let template = match unit {
            Unit::Files => "{msg:14} {bar:30} {human_pos}/{human_len} files  {per_sec}  eta {eta}",
            Unit::Bytes => "{msg:14} {bar:30} {bytes}/{total_bytes}  {bytes_per_sec}  eta {eta}",
        };
        let bar = ProgressBar::with_draw_target(Some(0), ProgressDrawTarget::stderr_with_hz(8))
            .with_style(ProgressStyle::with_template(template).expect("valid template"))
            .with_message(name.to_string());
        bar.enable_steady_tick(Duration::from_millis(250));
        *self.bar.write().expect("bar") = bar;
    }

    pub fn grow(&self, n: u64) {
        self.bar.read().expect("bar").inc_length(n);
    }

    pub fn inc(&self, n: u64) {
        self.bar.read().expect("bar").inc(n);
    }

    /// Ends the phase and clears its bar.
    pub fn done(&self) {
        self.bar.read().expect("bar").finish_and_clear();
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
