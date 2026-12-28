// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Canonical JSONL structured logging.
//!
//! Canonical logs live at `$GABBY_HOME/logs/gabbyd.jsonl` (design §4.2/§9):
//! one JSON object per line with `v`, RFC3339 timestamp, level, component,
//! event type, optional correlation ids (persona/session/turn/utterance/
//! request), and structured fields. Writes are append-only (O_APPEND) and
//! serialized in-process; no rotation in v0. Records are also mirrored to
//! `tracing` so systemd journal/stderr gets structured diagnostics.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::config::home::{PRIVATE_FILE_MODE, ensure_private_dir};

pub const LOG_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum LogError {
    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to serialize log record: {0}")]
    Serialize(#[source] serde_json::Error),
    #[error("failed to parse log record at {path}:{line}: {source}")]
    Parse {
        path: PathBuf,
        line: usize,
        #[source]
        source: serde_json::Error,
    },
    #[error("log writer mutex poisoned")]
    Poisoned,
    #[error("failed to initialize tracing subscriber: {0}")]
    TracingInit(String),
}

impl From<serde_json::Error> for LogError {
    fn from(source: serde_json::Error) -> Self {
        LogError::Serialize(source)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

impl LogLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            LogLevel::Debug => "debug",
            LogLevel::Info => "info",
            LogLevel::Warn => "warn",
            LogLevel::Error => "error",
        }
    }
}

/// Correlation ids carried by logs and events.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CorrelationIds {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persona_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub utterance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LogRecord {
    pub v: u32,
    pub ts: String,
    pub level: LogLevel,
    pub component: String,
    pub event: String,
    #[serde(flatten)]
    pub ids: CorrelationIds,
    #[serde(default)]
    pub fields: BTreeMap<String, Value>,
}

/// Current UTC time formatted as RFC3339.
pub fn now_rfc3339() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

impl LogRecord {
    pub fn new(
        level: LogLevel,
        component: impl Into<String>,
        event: impl Into<String>,
    ) -> Self {
        Self {
            v: LOG_SCHEMA_VERSION,
            ts: now_rfc3339(),
            level,
            component: component.into(),
            event: event.into(),
            ids: CorrelationIds::default(),
            fields: BTreeMap::new(),
        }
    }

    pub fn with_ids(mut self, ids: CorrelationIds) -> Self {
        self.ids = ids;
        self
    }

    pub fn with_persona(mut self, id: impl Into<String>) -> Self {
        self.ids.persona_id = Some(id.into());
        self
    }

    pub fn with_session(mut self, id: impl Into<String>) -> Self {
        self.ids.session_id = Some(id.into());
        self
    }

    pub fn with_turn(mut self, id: impl Into<String>) -> Self {
        self.ids.turn_id = Some(id.into());
        self
    }

    pub fn with_utterance(mut self, id: impl Into<String>) -> Self {
        self.ids.utterance_id = Some(id.into());
        self
    }

    pub fn with_request(mut self, id: impl Into<String>) -> Self {
        self.ids.request_id = Some(id.into());
        self
    }

    pub fn with_field(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.fields.insert(key.into(), value.into());
        self
    }
}

/// Append-only JSONL log writer. Cloning handles are intentionally not
/// provided; share via `Arc<JsonlLogger>` and log records are serialized by an
/// internal mutex.
pub struct JsonlLogger {
    path: PathBuf,
    file: Mutex<File>,
}

impl JsonlLogger {
    pub fn open(path: &Path) -> Result<Self, LogError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                ensure_private_dir(parent).map_err(|e| LogError::Io {
                    path: parent.to_path_buf(),
                    source: match e {
                        crate::config::HomeError::Io { source, .. } => source,
                        other => std::io::Error::new(std::io::ErrorKind::Other, other.to_string()),
                    },
                })?;
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode_private()
            .open(path)
            .map_err(|source| LogError::Io {
                path: path.to_path_buf(),
                source,
            })?;
        // Keep managed log files private even if they pre-existed.
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(
            path,
            std::fs::Permissions::from_mode(PRIVATE_FILE_MODE),
        );
        Ok(Self {
            path: path.to_path_buf(),
            file: Mutex::new(file),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn log(&self, record: &LogRecord) -> Result<(), LogError> {
        let mut line = serde_json::to_vec(record)?;
        line.push(b'\n');
        let mut guard = self.file.lock().map_err(|_| LogError::Poisoned)?;
        guard.write_all(&line).map_err(|source| LogError::Io {
            path: self.path.clone(),
            source,
        })?;
        guard.flush().map_err(|source| LogError::Io {
            path: self.path.clone(),
            source,
        })?;
        drop(guard);
        emit_tracing(record);
        Ok(())
    }
}

trait PrivateOpenOptions {
    fn mode_private(&mut self) -> &mut Self;
}

impl PrivateOpenOptions for OpenOptions {
    fn mode_private(&mut self) -> &mut Self {
        use std::os::unix::fs::OpenOptionsExt;
        self.mode(PRIVATE_FILE_MODE)
    }
}

fn emit_tracing(record: &LogRecord) {
    let ids = serde_json::to_string(&record.ids).unwrap_or_else(|_| "{}".to_string());
    let fields = serde_json::to_string(&record.fields).unwrap_or_else(|_| "{}".to_string());
    match record.level {
        LogLevel::Debug => tracing::debug!(
            target: "gabby",
            component = %record.component,
            event = %record.event,
            ids = %ids,
            fields = %fields,
            "{}",
            record.event
        ),
        LogLevel::Info => tracing::info!(
            target: "gabby",
            component = %record.component,
            event = %record.event,
            ids = %ids,
            fields = %fields,
            "{}",
            record.event
        ),
        LogLevel::Warn => tracing::warn!(
            target: "gabby",
            component = %record.component,
            event = %record.event,
            ids = %ids,
            fields = %fields,
            "{}",
            record.event
        ),
        LogLevel::Error => tracing::error!(
            target: "gabby",
            component = %record.component,
            event = %record.event,
            ids = %ids,
            fields = %fields,
            "{}",
            record.event
        ),
    }
}

/// Initialize stderr tracing (systemd journal diagnostics). The canonical
/// JSONL file is written separately by `JsonlLogger`.
pub fn init_stderr_tracing() -> Result<(), LogError> {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(filter)
        .try_init()
        .map_err(|e| LogError::TracingInit(e.to_string()))
}

/// Read all JSONL log records from `path` (for CLI/tests).
pub fn read_records(path: &Path) -> Result<Vec<LogRecord>, LogError> {
    let file = File::open(path).map_err(|source| LogError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let reader = BufReader::new(file);
    let mut records = Vec::new();
    for (idx, line) in reader.lines().enumerate() {
        let line_no = idx + 1;
        let line = line.map_err(|source| LogError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        if line.trim().is_empty() {
            continue;
        }
        let record = serde_json::from_str(&line).map_err(|source| LogError::Parse {
            path: path.to_path_buf(),
            line: line_no,
            source,
        })?;
        records.push(record);
    }
    Ok(records)
}
