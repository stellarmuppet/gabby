// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Persona SQLite storage, schema version/migrations, session files and
//! snapshots, queue records, and artifact storage (M1).
//!
//! One `persona.db` per persona under `$GABBY_HOME/personas/<persona_id>/`.
//! All mutations go through `PersonaStore` (serialized SQLite connection
//! behind a mutex) plus atomic private file writes / append-only session logs.
//! Stored file paths are relative to the persona directory.

pub mod files;
pub mod queue;
pub mod schema;
pub mod sessions;
pub mod utterances;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::config::home::ensure_private_dir;
use crate::config::{GabbyPaths, HomeError, PRIVATE_FILE_MODE, now_rfc3339};
use crate::protocol::records::RecordError;

pub use queue::{
    EnqueueRequest, FeedbackChannels, FeedbackCue, FeedbackCueInput, QueueState, RecoveryReport,
    SessionQueueEntry, TurnOrigin, TurnRecord, TurnStatus,
};
pub use schema::{SCHEMA_VERSION, SchemaStatus, UpgradeReport, schema_status};
pub use sessions::{
    BindSurfaceRequest, BootstrapSeed, BootstrapSessionRequest, CommitContextRequest,
    ContextBlobRecord, ContextRevision, ContextRevisionKind, CreateSessionRequest,
    ForkCheckpointRequest, ForkSessionRequest, NullCheckpointHook, RebuildCheckpointRequest,
    SeedKind, SessionCheckpointHook, SessionKind, SessionRecord, SessionStatus,
    SurfaceRecord, read_session_text_file,
};
pub use utterances::{
    ArtifactRecord, NewTranscriptRevision, NewUtterance, SelectRevisionResult, StoredAudio,
    TranscriptRevision, TranscriptRevisionKind, UtteranceRecord, UtteranceStatus,
};

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(transparent)]
    Home(#[from] HomeError),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("record error: {0}")]
    Record(#[from] RecordError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("already exists: {0}")]
    AlreadyExists(String),
    #[error("invalid {kind} id {id:?}: {reason}")]
    InvalidId {
        kind: &'static str,
        id: String,
        reason: &'static str,
    },
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("invalid state: {0}")]
    InvalidState(String),
    #[error("corrupt datastore/file: {0}")]
    Corrupt(String),
    #[error("datastore schema at {path} is version {found}, older than required version {required}; run `gabby db upgrade`")]
    SchemaTooOld {
        path: PathBuf,
        found: u32,
        required: u32,
    },
    #[error("datastore schema at {path} is version {found}, newer/unknown relative to required version {required}; use a matching Gabby daemon/upgrade path")]
    SchemaTooNew {
        path: PathBuf,
        found: u32,
        required: u32,
    },
    #[error("datastore schema metadata at {path} is inconsistent: {detail}")]
    SchemaInconsistent { path: PathBuf, detail: String },
    #[error("migration checksum mismatch at {path} for {migration_id}: stored {stored}, expected {expected}")]
    SchemaChecksumMismatch {
        path: PathBuf,
        migration_id: String,
        stored: String,
        expected: String,
    },
    #[error("checkpoint hook failed: {0}")]
    CheckpointHook(String),
    #[error("store mutex poisoned")]
    Poisoned,
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub fn validate_id(kind: &'static str, id: &str) -> Result<(), StoreError> {
    if id.is_empty() {
        return Err(StoreError::InvalidId {
            kind,
            id: id.to_string(),
            reason: "must not be empty",
        });
    }
    if id.len() > 64 {
        return Err(StoreError::InvalidId {
            kind,
            id: id.to_string(),
            reason: "must be at most 64 characters",
        });
    }
    let first = id.chars().next().expect("checked non-empty");
    if !first.is_ascii_alphanumeric() {
        return Err(StoreError::InvalidId {
            kind,
            id: id.to_string(),
            reason: "must start with an ASCII letter or digit",
        });
    }
    if !id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(StoreError::InvalidId {
            kind,
            id: id.to_string(),
            reason: "must contain only ASCII letters, digits, '-' or '_'",
        });
    }
    Ok(())
}

pub(crate) fn open_connection(db_path: &Path) -> Result<Connection, StoreError> {
    if let Some(parent) = db_path.parent() {
        if !parent.as_os_str().is_empty() {
            ensure_private_dir(parent)?;
        }
    }
    if db_path.is_dir() {
        return Err(StoreError::InvalidInput(format!(
            "database path is a directory: {}",
            db_path.display()
        )));
    }
    let conn = Connection::open(db_path)?;
    // journal_mode returns a row; read it explicitly.
    let _: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA synchronous = NORMAL;
         PRAGMA busy_timeout = 5000;",
    )?;
    if db_path.exists() {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(
            db_path,
            std::fs::Permissions::from_mode(PRIVATE_FILE_MODE),
        );
    }
    Ok(conn)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersonaSummary {
    pub persona_id: String,
    pub display_name: Option<String>,
    pub schema_version: Option<u32>,
    pub schema_ok: bool,
    pub db_path: PathBuf,
    pub session_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PersonaInfo {
    pub persona_id: String,
    pub display_name: Option<String>,
    pub defaults: Value,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
    pub schema_version: Option<u32>,
    pub schema_ok: bool,
    pub db_path: PathBuf,
    pub session_count: usize,
}

/// Serialized handle to one persona's SQLite database and files.
pub struct PersonaStore {
    persona_id: String,
    persona_dir: PathBuf,
    conn: Mutex<Connection>,
    recovery: RecoveryReport,
}

impl PersonaStore {
    pub fn persona_id(&self) -> &str {
        &self.persona_id
    }

    pub fn persona_dir(&self) -> &Path {
        &self.persona_dir
    }

    pub fn db_path(&self) -> PathBuf {
        self.persona_dir.join("persona.db")
    }

    pub fn resolve_path(&self, relative: &str) -> PathBuf {
        self.persona_dir.join(relative)
    }

    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.recovery
    }

    pub(crate) fn lock(&self) -> Result<MutexGuard<'_, Connection>, StoreError> {
        self.conn.lock().map_err(|_| StoreError::Poisoned)
    }

    /// Open an existing persona datastore, refusing older/newer schemas, and
    /// run crash/restart recovery for incomplete turns/utterances/queue
    /// entries. Never auto-upgrades.
    pub fn open_required(persona_dir: &Path) -> Result<Self, StoreError> {
        let persona_id = persona_dir
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| {
                StoreError::InvalidInput("persona directory has no usable name".to_string())
            })?
            .to_string();
        validate_id("persona", &persona_id)?;
        let db_path = persona_dir.join("persona.db");
        if !db_path.exists() {
            return Err(StoreError::NotFound(format!(
                "persona database not found: {}",
                db_path.display()
            )));
        }
        let conn = open_connection(&db_path)?;
        let version = schema::read_schema_version(&conn, &db_path)?;
        match version {
            None => {
                return Err(StoreError::SchemaTooOld {
                    path: db_path,
                    found: 0,
                    required: SCHEMA_VERSION,
                });
            }
            Some(v) if v < SCHEMA_VERSION => {
                return Err(StoreError::SchemaTooOld {
                    path: db_path,
                    found: v,
                    required: SCHEMA_VERSION,
                });
            }
            Some(v) if v > SCHEMA_VERSION => {
                return Err(StoreError::SchemaTooNew {
                    path: db_path,
                    found: v,
                    required: SCHEMA_VERSION,
                });
            }
            Some(v) => {
                schema::verify_applied_migrations(&conn, &db_path, v)?;
            }
        }

        let mut store = Self {
            persona_id,
            persona_dir: persona_dir.to_path_buf(),
            conn: Mutex::new(conn),
            recovery: RecoveryReport::default(),
        };
        let report = store.recover_incomplete()?;
        store.recovery = report;
        Ok(store)
    }

    /// Upgrade a persona directory's datastore (creating it if missing).
    pub fn upgrade_at(persona_dir: &Path) -> Result<UpgradeReport, StoreError> {
        schema::upgrade_persona_at(persona_dir, &now_rfc3339())
    }

    /// Turn incomplete crash state into explicit interrupted/failed states
    /// (idempotent): running turns -> interrupted, transcribing utterances ->
    /// interrupted, active queue entries -> queued (durable redelivery).
    pub fn recover_incomplete(&self) -> Result<RecoveryReport, StoreError> {
        let now = now_rfc3339();
        let mut guard = self.lock()?;

        let running_turns: Vec<(String, String)> = {
            let mut stmt = guard.prepare(
                "SELECT turn_id, session_id FROM turn_records WHERE status = 'running' ORDER BY started_at, turn_id",
            )?;
            let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            out
        };
        let transcribing: Vec<(String, String)> = {
            let mut stmt = guard.prepare(
                "SELECT utterance_id, session_id FROM utterances WHERE status = 'transcribing' ORDER BY created_at, utterance_id",
            )?;
            let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            out
        };
        let active_queue: Vec<(String, String, String)> = {
            let mut stmt = guard.prepare(
                "SELECT entry_id, session_id, utterance_id FROM session_queue WHERE state = 'active' ORDER BY created_at, entry_id",
            )?;
            let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            out
        };

        let mut report = RecoveryReport::default();
        if running_turns.is_empty() && transcribing.is_empty() && active_queue.is_empty() {
            return Ok(report);
        }

        {
            let tx = guard.transaction()?;
            for (turn_id, session_id) in &running_turns {
                tx.execute(
                    "UPDATE turn_records SET status = 'interrupted', ended_at = ?1 WHERE turn_id = ?2 AND status = 'running'",
                    params![now, turn_id],
                )?;
                tx.execute(
                    "UPDATE turn_records SET metadata_json = json_set(metadata_json, '$.recovered', 'interrupted') WHERE turn_id = ?1",
                    params![turn_id],
                )?;
                let _ = session_id;
            }
            for (utterance_id, _session_id) in &transcribing {
                tx.execute(
                    "UPDATE utterances SET status = 'interrupted' WHERE utterance_id = ?1 AND status = 'transcribing'",
                    params![utterance_id],
                )?;
            }
            for (entry_id, _session_id, _utterance_id) in &active_queue {
                tx.execute(
                    "UPDATE session_queue SET state = 'queued', updated_at = ?1 WHERE entry_id = ?2 AND state = 'active'",
                    params![now, entry_id],
                )?;
                tx.execute(
                    "UPDATE session_queue SET metadata_json = json_set(metadata_json, '$.recovered', 'requeued') WHERE entry_id = ?1",
                    params![entry_id],
                )?;
            }
            tx.commit()?;
        }
        drop(guard);

        for (turn_id, session_id) in running_turns {
            files::append_new_session_event(
                &self.persona_dir,
                &session_id,
                "turn.interrupted",
                serde_json::json!({
                    "turn_id": turn_id,
                    "reason": "recovery",
                }),
            )?;
            report.interrupted_turns.push(turn_id);
        }
        for (utterance_id, session_id) in transcribing {
            files::append_new_session_event(
                &self.persona_dir,
                &session_id,
                "utterance.interrupted",
                serde_json::json!({
                    "utterance_id": utterance_id,
                    "reason": "recovery",
                }),
            )?;
            report.interrupted_utterances.push(utterance_id);
        }
        for (entry_id, session_id, utterance_id) in active_queue {
            files::append_new_session_event(
                &self.persona_dir,
                &session_id,
                "utterance.requeued",
                serde_json::json!({
                    "entry_id": entry_id,
                    "utterance_id": utterance_id,
                    "reason": "recovery",
                }),
            )?;
            report.requeued_entries.push(entry_id);
        }
        Ok(report)
    }
}

/// Open an existing persona datastore read-only for inspection/diagnostics
/// (hard-fails on missing/older/newer/corrupt schema). Does **not** run crash
/// recovery, so it is safe to use while the daemon owns active turns/queue
/// entries. Mutating APIs will fail with SQLite read-only errors.
pub fn open_persona_readonly(
    paths: &GabbyPaths,
    persona_id: &str,
) -> Result<PersonaStore, StoreError> {
    validate_id("persona", persona_id)?;
    let db_path = paths.persona_db(persona_id);
    if !db_path.exists() {
        return Err(StoreError::NotFound(format!(
            "persona database not found: {}",
            db_path.display()
        )));
    }
    let conn = open_read_only(&db_path)?;
    let version = schema::read_schema_version(&conn, &db_path)?;
    match version {
        Some(v) if v == SCHEMA_VERSION => {
            schema::verify_applied_migrations(&conn, &db_path, v)?;
        }
        Some(v) if v < SCHEMA_VERSION => {
            return Err(StoreError::SchemaTooOld {
                path: db_path,
                found: v,
                required: SCHEMA_VERSION,
            });
        }
        Some(v) => {
            return Err(StoreError::SchemaTooNew {
                path: db_path,
                found: v,
                required: SCHEMA_VERSION,
            });
        }
        None => {
            return Err(StoreError::SchemaTooOld {
                path: db_path,
                found: 0,
                required: SCHEMA_VERSION,
            });
        }
    }
    Ok(PersonaStore {
        persona_id: persona_id.to_string(),
        persona_dir: paths.persona_dir(persona_id),
        conn: Mutex::new(conn),
        recovery: RecoveryReport::default(),
    })
}

/// Open an existing persona from the home layout (daemon path; hard-fails on
/// missing/older/newer schema).
pub fn open_persona(
    paths: &GabbyPaths,
    persona_id: &str,
) -> Result<PersonaStore, StoreError> {
    validate_id("persona", persona_id)?;
    PersonaStore::open_required(&paths.persona_dir(persona_id))
}

/// Admin action: create a persona directory + initialized datastore.
pub fn create_persona(
    paths: &GabbyPaths,
    persona_id: &str,
    display_name: Option<&str>,
    defaults: Value,
) -> Result<PersonaStore, StoreError> {
    validate_id("persona", persona_id)?;
    let db_path = paths.persona_db(persona_id);
    if db_path.exists() {
        return Err(StoreError::AlreadyExists(format!(
            "persona {persona_id} already exists at {}",
            db_path.display()
        )));
    }
    paths.ensure_persona_dirs(persona_id)?;
    schema::upgrade_persona_db(paths, persona_id)?;
    let store = PersonaStore::open_required(&paths.persona_dir(persona_id))?;
    let now = now_rfc3339();
    let defaults_json = serde_json::to_string(&defaults)?;
    {
        let guard = store.lock()?;
        guard.execute(
            "UPDATE personas SET display_name = ?1, defaults_json = ?2, updated_at = ?3 WHERE persona_id = ?4",
            params![display_name, defaults_json, now, persona_id],
        )?;
    }
    Ok(store)
}

pub fn upgrade_persona_db(
    paths: &GabbyPaths,
    persona_id: &str,
) -> Result<UpgradeReport, StoreError> {
    validate_id("persona", persona_id)?;
    paths.ensure_persona_dirs(persona_id)?;
    schema::upgrade_persona_at(&paths.persona_dir(persona_id), &now_rfc3339())
}

pub fn list_personas(paths: &GabbyPaths) -> Result<Vec<PersonaSummary>, StoreError> {
    let personas_dir = paths.personas_dir();
    if !personas_dir.exists() {
        return Ok(Vec::new());
    }
    let mut summaries = Vec::new();
    let entries = std::fs::read_dir(&personas_dir).map_err(|source| StoreError::Io {
        path: personas_dir.clone(),
        source,
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| StoreError::Io {
            path: personas_dir.clone(),
            source,
        })?;
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let db_path = dir.join("persona.db");
        if !db_path.exists() {
            continue;
        }
        let persona_id = entry.file_name().to_string_lossy().to_string();
        let summary = read_persona_summary(&persona_id, &db_path)?;
        summaries.push(summary);
    }
    summaries.sort_by(|a, b| a.persona_id.cmp(&b.persona_id));
    Ok(summaries)
}

fn open_read_only(db_path: &Path) -> Result<Connection, StoreError> {
    Ok(Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?)
}

fn read_persona_summary(
    persona_id: &str,
    db_path: &Path,
) -> Result<PersonaSummary, StoreError> {
    let conn = open_read_only(db_path)?;
    let version = schema::read_schema_version(&conn, db_path)?;
    let mut schema_ok = version == Some(SCHEMA_VERSION);
    if let Some(v) = version {
        if v <= SCHEMA_VERSION && schema::verify_applied_migrations(&conn, db_path, v).is_err() {
            schema_ok = false;
        }
    }
    let display_name: Option<String> = if schema_ok {
        conn.query_row(
            "SELECT display_name FROM personas WHERE persona_id = ?1",
            params![persona_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten()
    } else {
        None
    };
    let session_count = if schema_ok {
        conn.query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get::<_, i64>(0))?
            as usize
    } else {
        0
    };
    Ok(PersonaSummary {
        persona_id: persona_id.to_string(),
        display_name,
        schema_version: version,
        schema_ok,
        db_path: db_path.to_path_buf(),
        session_count,
    })
}

pub fn inspect_persona(paths: &GabbyPaths, persona_id: &str) -> Result<PersonaInfo, StoreError> {
    validate_id("persona", persona_id)?;
    let db_path = paths.persona_db(persona_id);
    if !db_path.exists() {
        return Err(StoreError::NotFound(format!(
            "persona {persona_id} not found (no database at {})",
            db_path.display()
        )));
    }
    let summary = read_persona_summary(persona_id, &db_path)?;
    let conn = open_read_only(&db_path)?;
    let version = summary.schema_version;
    let mut defaults = Value::Object(Default::default());
    let mut created_at = None;
    let mut updated_at = None;
    if schema_is_v1(&conn)? {
        let row: Option<(String, String, Option<String>)> = conn
            .query_row(
                "SELECT created_at, updated_at, defaults_json FROM personas WHERE persona_id = ?1",
                params![persona_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        if let Some((created, updated, defaults_json)) = row {
            created_at = Some(created);
            updated_at = Some(updated);
            if let Some(text) = defaults_json {
                defaults = serde_json::from_str(&text)
                    .map_err(|e| StoreError::Corrupt(format!("personas.defaults_json: {e}")))?;
            }
        }
    }
    let _ = version;
    Ok(PersonaInfo {
        persona_id: persona_id.to_string(),
        display_name: summary.display_name,
        defaults,
        created_at,
        updated_at,
        schema_version: summary.schema_version,
        schema_ok: summary.schema_ok,
        db_path,
        session_count: summary.session_count,
    })
}

fn schema_is_v1(conn: &Connection) -> Result<bool, StoreError> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'personas'",
        [],
        |row| row.get(0),
    )?;
    Ok(count > 0)
}

pub(crate) fn merge_metadata(
    existing_json: &str,
    extra: &serde_json::Map<String, Value>,
) -> Result<String, StoreError> {
    let mut map: serde_json::Map<String, Value> =
        if existing_json.trim().is_empty() || existing_json.trim() == "null" {
            Default::default()
        } else {
            serde_json::from_str(existing_json)
                .map_err(|e| StoreError::Corrupt(format!("metadata_json: {e}")))?
        };
    for (k, v) in extra {
        map.insert(k.clone(), v.clone());
    }
    Ok(serde_json::to_string(&map)?)
}

pub(crate) fn parse_metadata_json(
    text: &str,
    context: &str,
) -> Result<serde_json::Map<String, Value>, StoreError> {
    if text.trim().is_empty() {
        return Ok(Default::default());
    }
    serde_json::from_str(text).map_err(|e| StoreError::Corrupt(format!("{context}: {e}")))
}

pub fn grouped_sessions_by_persona(
    paths: &GabbyPaths,
) -> Result<BTreeMap<String, usize>, StoreError> {
    let mut out = BTreeMap::new();
    for persona in list_personas(paths)? {
        out.insert(persona.persona_id.clone(), persona.session_count);
    }
    Ok(out)
}

/// Read-only schema check used by daemon/migration consumers: refuses
/// missing/uninitialized, older, unknown/newer schemas and checksum mismatches
/// without mutating the datastore.
pub fn verify_schema_for_consumer(db_path: &Path) -> Result<u32, StoreError> {
    if !db_path.exists() {
        return Err(StoreError::NotFound(format!(
            "datastore not found: {}",
            db_path.display()
        )));
    }
    let conn = open_read_only(db_path)?;
    let version = schema::read_schema_version(&conn, db_path)?;
    match version {
        Some(v) if v == SCHEMA_VERSION => {
            schema::verify_applied_migrations(&conn, db_path, v)?;
            Ok(v)
        }
        Some(v) if v < SCHEMA_VERSION => Err(StoreError::SchemaTooOld {
            path: db_path.to_path_buf(),
            found: v,
            required: SCHEMA_VERSION,
        }),
        Some(v) => Err(StoreError::SchemaTooNew {
            path: db_path.to_path_buf(),
            found: v,
            required: SCHEMA_VERSION,
        }),
        None => Err(StoreError::SchemaTooOld {
            path: db_path.to_path_buf(),
            found: 0,
            required: SCHEMA_VERSION,
        }),
    }
}

/// Verify every existing persona datastore under `paths` for daemon startup.
/// Returns `(persona_id, schema_version)` pairs on success.
pub fn verify_home_schemas(paths: &GabbyPaths) -> Result<Vec<(String, u32)>, StoreError> {
    let personas_dir = paths.personas_dir();
    if !personas_dir.exists() {
        return Ok(Vec::new());
    }
    let mut verified = Vec::new();
    let entries = std::fs::read_dir(&personas_dir).map_err(|source| StoreError::Io {
        path: personas_dir.clone(),
        source,
    })?;
    let mut db_paths: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| StoreError::Io {
            path: personas_dir.clone(),
            source,
        })?;
        let dir = entry.path();
        if dir.is_dir() && dir.join("persona.db").exists() {
            db_paths.push(dir.join("persona.db"));
        }
    }
    db_paths.sort();
    for db_path in db_paths {
        let persona_id = db_path
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .unwrap_or("<unknown>")
            .to_string();
        let version = verify_schema_for_consumer(&db_path)?;
        verified.push((persona_id, version));
    }
    Ok(verified)
}
