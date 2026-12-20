//! Where the keys to a bucket come from.
//!
//! Not from the repository: its records travel to every other repository
//! and into the bucket itself. They are read from a file in the user's
//! configuration directory - `$XDG_CONFIG_HOME/amber/remotes.toml`, which is
//! `~/.config/amber/remotes.toml` unless set otherwise - with one section
//! per repository and remote:
//!
//! ```toml
//! [9f3ac1d2e4b54c0f8a6d7e1b2c3d4e5f.offsite]
//! endpoint = "https://fsn1.your-objectstorage.com"
//! region = "fsn1"
//! access_key_id = "..."
//! secret_access_key = "..."
//! ```
//!
//! Whatever a section leaves out is taken from the usual `AWS_*` environment
//! variables, which are also all there is to go on without a section.

use crate::model::RepoId;
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

#[derive(Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct S3Settings {
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
}

// The secret stays out of logs and error messages.
impl std::fmt::Debug for S3Settings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Settings")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .finish_non_exhaustive()
    }
}

/// The file the settings are read from.
pub fn path() -> Option<PathBuf> {
    let base = match std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        Some(dir) => PathBuf::from(dir),
        None => PathBuf::from(std::env::var_os("HOME")?).join(".config"),
    };
    Some(base.join("amber").join("remotes.toml"))
}

/// The section to write for a remote, as shown to someone who has none.
pub fn template(repo: &RepoId, remote: &str) -> String {
    let remote = toml::Value::String(remote.to_string());
    format!(
        "[{repo}.{remote}]\nendpoint = \"https://...\"\nregion = \"...\"\n\
         access_key_id = \"...\"\nsecret_access_key = \"...\"\n"
    )
}

/// What `file` says about `remote` of the repository `repo`, if anything.
pub fn read(file: &Path, repo: &RepoId, remote: &str) -> Result<Option<S3Settings>> {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("reading {}", file.display())),
    };
    if std::fs::metadata(file)?.permissions().mode() & 0o077 != 0 {
        bail!(
            "{} holds secrets and can be read by others - run: chmod 600 {}",
            file.display(),
            file.display()
        );
    }
    let mut all: HashMap<String, HashMap<String, S3Settings>> =
        toml::from_str(&text).with_context(|| format!("reading {}", file.display()))?;
    Ok(all
        .remove(&repo.to_string())
        .and_then(|mut remotes| remotes.remove(remote)))
}

/// The settings for `remote` of the repository `repo`. Fails, saying what
/// to write where, if neither the file nor the environment holds a key.
pub fn lookup(repo: &RepoId, remote: &str) -> Result<S3Settings> {
    let file = path();
    let found = match &file {
        Some(file) => read(file, repo, remote)?,
        None => None,
    };
    let in_environment = std::env::var_os("AWS_ACCESS_KEY_ID").is_some();
    match found {
        Some(settings) => Ok(settings),
        None if in_environment => Ok(S3Settings::default()),
        None => {
            let file = file.map_or("~/.config/amber/remotes.toml".into(), |f| {
                f.display().to_string()
            });
            bail!(
                "no credentials for remote {remote}. Add this to {file} (and chmod 600 it):\n\n{}",
                template(repo, remote)
            )
        }
    }
}
