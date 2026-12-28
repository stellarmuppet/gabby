// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby home directory layout and private directory creation.
//!
//! Layout (design §4.2):
//!
//! ```text
//! $GABBY_HOME/
//!   config.toml
//!   logs/gabbyd.jsonl
//!   run/gabbyd.sock, run/gabbyd.pid
//!   personas/<persona_id>/
//!     persona.db
//!     artifacts/audio/<utterance_id>.wav
//!     sessions/<session_id>/
//!       system.txt, turn_suffix.txt, history.jsonl, log.jsonl
//!       history-snapshots/<context_rev>.jsonl
//!       history-archive/<context_rev>.jsonl
//! ```

use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use thiserror::Error;

use crate::config::DEFAULT_HOME_DIR_NAME;

/// Managed Gabby directories are created/kept private.
pub const PRIVATE_DIR_MODE: u32 = 0o700;
/// Managed Gabby files are created private.
pub const PRIVATE_FILE_MODE: u32 = 0o600;

#[derive(Debug, Error)]
pub enum HomeError {
    #[error("cannot determine Gabby home: HOME is not set and GABBY_HOME was not provided")]
    HomeNotSet,
    #[error("invalid {kind} id {id:?}: {reason}")]
    InvalidId {
        kind: &'static str,
        id: String,
        reason: &'static str,
    },
    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

fn io_err(path: &Path) -> impl FnOnce(std::io::Error) -> HomeError + '_ {
    move |source| HomeError::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Resolve the Gabby home directory.
///
/// Precedence: explicit flag/path, then non-empty `GABBY_HOME`, then
/// `$HOME/.gabby`.
pub fn resolve_home_with(
    explicit: Option<&Path>,
    gabby_home_env: Option<&str>,
    home_env: Option<&str>,
) -> Result<PathBuf, HomeError> {
    if let Some(path) = explicit {
        if path.as_os_str().is_empty() {
            return Err(HomeError::HomeNotSet);
        }
        return Ok(path.to_path_buf());
    }
    if let Some(value) = gabby_home_env {
        if !value.is_empty() {
            return Ok(PathBuf::from(value));
        }
    }
    if let Some(home) = home_env {
        if !home.is_empty() {
            return Ok(PathBuf::from(home).join(DEFAULT_HOME_DIR_NAME));
        }
    }
    Err(HomeError::HomeNotSet)
}

/// Resolve the Gabby home directory from process environment variables.
pub fn resolve_home_from_env(explicit: Option<&Path>) -> Result<PathBuf, HomeError> {
    let gabby_home = std::env::var("GABBY_HOME").ok();
    let home = std::env::var("HOME").ok();
    resolve_home_with(explicit, gabby_home.as_deref(), home.as_deref())
}

fn validate_id(kind: &'static str, id: &str) -> Result<(), HomeError> {
    if id.is_empty() {
        return Err(HomeError::InvalidId {
            kind,
            id: id.to_string(),
            reason: "must not be empty",
        });
    }
    if id.len() > 64 {
        return Err(HomeError::InvalidId {
            kind,
            id: id.to_string(),
            reason: "must be at most 64 characters",
        });
    }
    let mut chars = id.chars();
    let first = chars.next().expect("non-empty checked above");
    if !first.is_ascii_alphanumeric() {
        return Err(HomeError::InvalidId {
            kind,
            id: id.to_string(),
            reason: "must start with an ASCII letter or digit",
        });
    }
    if !id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(HomeError::InvalidId {
            kind,
            id: id.to_string(),
            reason: "must contain only ASCII letters, digits, '-' or '_'",
        });
    }
    Ok(())
}

/// Validate a persona id (filesystem-safe slug).
pub fn validate_persona_id(id: &str) -> Result<(), HomeError> {
    validate_id("persona", id)
}

/// Validate a session id (filesystem-safe slug).
pub fn validate_session_id(id: &str) -> Result<(), HomeError> {
    validate_id("session", id)
}

/// Paths rooted at a Gabby home directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GabbyPaths {
    home: PathBuf,
}

impl GabbyPaths {
    pub fn new(home: impl Into<PathBuf>) -> Self {
        Self { home: home.into() }
    }

    pub fn home(&self) -> &Path {
        &self.home
    }

    pub fn config_file(&self) -> PathBuf {
        self.home.join("config.toml")
    }

    pub fn logs_dir(&self) -> PathBuf {
        self.home.join("logs")
    }

    pub fn daemon_log(&self) -> PathBuf {
        self.logs_dir().join("gabbyd.jsonl")
    }

    pub fn run_dir(&self) -> PathBuf {
        self.home.join("run")
    }

    pub fn socket_path(&self) -> PathBuf {
        self.run_dir().join("gabbyd.sock")
    }

    pub fn pid_file(&self) -> PathBuf {
        self.run_dir().join("gabbyd.pid")
    }

    pub fn personas_dir(&self) -> PathBuf {
        self.home.join("personas")
    }

    pub fn persona_dir(&self, persona_id: &str) -> PathBuf {
        self.personas_dir().join(persona_id)
    }

    pub fn persona_db(&self, persona_id: &str) -> PathBuf {
        self.persona_dir(persona_id).join("persona.db")
    }

    pub fn persona_artifacts_dir(&self, persona_id: &str) -> PathBuf {
        self.persona_dir(persona_id).join("artifacts")
    }

    pub fn persona_audio_dir(&self, persona_id: &str) -> PathBuf {
        self.persona_artifacts_dir(persona_id).join("audio")
    }

    pub fn persona_sessions_dir(&self, persona_id: &str) -> PathBuf {
        self.persona_dir(persona_id).join("sessions")
    }

    pub fn session_dir(&self, persona_id: &str, session_id: &str) -> PathBuf {
        self.persona_sessions_dir(persona_id).join(session_id)
    }

    pub fn session_system_path(&self, persona_id: &str, session_id: &str) -> PathBuf {
        self.session_dir(persona_id, session_id).join("system.txt")
    }

    pub fn session_turn_suffix_path(&self, persona_id: &str, session_id: &str) -> PathBuf {
        self.session_dir(persona_id, session_id).join("turn_suffix.txt")
    }

    pub fn session_history_path(&self, persona_id: &str, session_id: &str) -> PathBuf {
        self.session_dir(persona_id, session_id).join("history.jsonl")
    }

    pub fn session_log_path(&self, persona_id: &str, session_id: &str) -> PathBuf {
        self.session_dir(persona_id, session_id).join("log.jsonl")
    }

    pub fn session_snapshots_dir(&self, persona_id: &str, session_id: &str) -> PathBuf {
        self.session_dir(persona_id, session_id)
            .join("history-snapshots")
    }

    pub fn session_archive_dir(&self, persona_id: &str, session_id: &str) -> PathBuf {
        self.session_dir(persona_id, session_id)
            .join("history-archive")
    }

    pub fn session_snapshot_path(
        &self,
        persona_id: &str,
        session_id: &str,
        context_rev: u64,
    ) -> PathBuf {
        self.session_snapshots_dir(persona_id, session_id)
            .join(format!("{context_rev}.jsonl"))
    }

    pub fn session_archive_path(
        &self,
        persona_id: &str,
        session_id: &str,
        context_rev: u64,
    ) -> PathBuf {
        self.session_archive_dir(persona_id, session_id)
            .join(format!("{context_rev}.jsonl"))
    }

    /// Create the base Gabby home layout with 0700 directory permissions.
    pub fn ensure_layout(&self) -> Result<(), HomeError> {
        for dir in [
            self.home.clone(),
            self.logs_dir(),
            self.run_dir(),
            self.personas_dir(),
        ] {
            ensure_private_dir(&dir)?;
        }
        Ok(())
    }

    /// Create a persona's directory tree with 0700 directory permissions.
    pub fn ensure_persona_dirs(&self, persona_id: &str) -> Result<(), HomeError> {
        validate_persona_id(persona_id)?;
        self.ensure_layout()?;
        for dir in [
            self.persona_dir(persona_id),
            self.persona_artifacts_dir(persona_id),
            self.persona_audio_dir(persona_id),
            self.persona_sessions_dir(persona_id),
        ] {
            ensure_private_dir(&dir)?;
        }
        Ok(())
    }

    /// Create a session's directory tree with 0700 directory permissions.
    pub fn ensure_session_dirs(
        &self,
        persona_id: &str,
        session_id: &str,
    ) -> Result<(), HomeError> {
        validate_persona_id(persona_id)?;
        validate_session_id(session_id)?;
        self.ensure_persona_dirs(persona_id)?;
        for dir in [
            self.session_dir(persona_id, session_id),
            self.session_snapshots_dir(persona_id, session_id),
            self.session_archive_dir(persona_id, session_id),
        ] {
            ensure_private_dir(&dir)?;
        }
        Ok(())
    }
}

/// Create a directory (and parents) and force its mode to 0700.
pub fn ensure_private_dir(path: &Path) -> Result<(), HomeError> {
    if !path.exists() {
        DirBuilder::new()
            .recursive(true)
            .mode(PRIVATE_DIR_MODE)
            .create(path)
            .map_err(io_err(path))?;
    }
    let metadata = fs::metadata(path).map_err(io_err(path))?;
    if !metadata.is_dir() {
        return Err(HomeError::Io {
            path: path.to_path_buf(),
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "path exists and is not a directory",
            ),
        });
    }
    fs::set_permissions(path, fs::Permissions::from_mode(PRIVATE_DIR_MODE))
        .map_err(io_err(path))?;
    Ok(())
}

/// Open (creating if needed) a private 0600 file for append.
pub fn open_private_append(path: &Path) -> Result<fs::File, HomeError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            ensure_private_dir(parent)?;
        }
    }
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(PRIVATE_FILE_MODE)
        .open(path)
        .map_err(io_err(path))?;
    fs::set_permissions(path, fs::Permissions::from_mode(PRIVATE_FILE_MODE))
        .map_err(io_err(path))?;
    Ok(file)
}

/// Write a complete private 0600 file using temp + fsync + rename.
pub fn write_private_atomic(path: &Path, bytes: &[u8]) -> Result<(), HomeError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    ensure_private_dir(parent)?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("gabby-file");
    let tmp = parent.join(format!(".{file_name}.tmp.{}", std::process::id()));
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(PRIVATE_FILE_MODE)
            .open(&tmp)
            .map_err(io_err(&tmp))?;
        file.write_all(bytes).map_err(io_err(&tmp))?;
        file.sync_all().map_err(io_err(&tmp))?;
    }
    fs::rename(&tmp, path).map_err(io_err(path))?;
    if let Ok(dir) = std::fs::File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}
