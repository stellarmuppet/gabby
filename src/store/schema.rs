// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Persona SQLite schema, in-database schema version identity, and ordered
//! migrations (design §4.3).

use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::config::{GabbyPaths, PRIVATE_FILE_MODE};
use crate::store::{StoreError, sha256_hex};

/// Schema version the daemon and migration consumers require.
pub const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy)]
pub struct Migration {
    pub version: u32,
    pub id: &'static str,
    pub description: &'static str,
    pub sql: &'static str,
}

pub const MIGRATION_001_ID: &str = "001_initial_schema";

pub const MIGRATION_001_SQL: &str = r#"
CREATE TABLE personas (
    persona_id TEXT PRIMARY KEY,
    display_name TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    defaults_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE sessions (
    session_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'archived')),
    kind TEXT NOT NULL DEFAULT 'chat' CHECK (kind IN ('chat', 'controller')),
    seed_kind TEXT NOT NULL DEFAULT 'empty'
        CHECK (seed_kind IN ('empty', 'fork', 'context_blob', 'summary')),
    parent_session_id TEXT REFERENCES sessions(session_id),
    fork_context_rev INTEGER,
    owned_chat_session_id TEXT REFERENCES sessions(session_id),
    context_rev INTEGER NOT NULL DEFAULT 0,
    system_path TEXT NOT NULL,
    turn_suffix_path TEXT NOT NULL,
    history_path TEXT NOT NULL,
    log_path TEXT NOT NULL,
    last_context_tokens INTEGER,
    loom_checkpoint TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE surfaces (
    surface_id TEXT PRIMARY KEY,
    modality TEXT NOT NULL,
    owner_agent TEXT,
    bound_session_id TEXT REFERENCES sessions(session_id),
    bound_at TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE utterances (
    utterance_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    surface_id TEXT,
    created_at TEXT NOT NULL,
    finalized_at TEXT,
    duration_ms INTEGER,
    sample_rate INTEGER,
    channels INTEGER,
    audio_path TEXT,
    audio_sha256 TEXT,
    audio_bytes INTEGER,
    quick_asr_revision_id TEXT,
    selected_revision_id TEXT,
    status TEXT NOT NULL DEFAULT 'captured'
        CHECK (status IN ('draft', 'captured', 'transcribing', 'ready', 'interrupted', 'failed', 'aborted')),
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE transcript_revisions (
    revision_id TEXT PRIMARY KEY,
    utterance_id TEXT NOT NULL REFERENCES utterances(utterance_id),
    kind TEXT NOT NULL CHECK (kind IN ('quick_asr', 'quality_asr', 'agent_correction')),
    text TEXT NOT NULL,
    source_model TEXT,
    source_ref TEXT,
    created_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TRIGGER transcript_revisions_immutable_update
BEFORE UPDATE ON transcript_revisions
BEGIN
    SELECT RAISE(ABORT, 'transcript_revisions are immutable');
END;

CREATE TRIGGER transcript_revisions_immutable_delete
BEFORE DELETE ON transcript_revisions
BEGIN
    SELECT RAISE(ABORT, 'transcript_revisions are immutable');
END;

CREATE TABLE session_queue (
    entry_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    utterance_id TEXT NOT NULL REFERENCES utterances(utterance_id),
    kind TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'active', 'done', 'cancelled', 'coalesced')),
    position INTEGER NOT NULL,
    coalesce_group TEXT,
    cancel_group TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX session_queue_session_position_idx
    ON session_queue(session_id, position);

CREATE TABLE context_revisions (
    context_rev INTEGER NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    kind TEXT NOT NULL CHECK (kind IN ('turn', 'barge_in', 'compaction')),
    history_sha256 TEXT NOT NULL,
    snapshot_path TEXT NOT NULL,
    loom_checkpoint TEXT,
    token_count INTEGER,
    created_at TEXT NOT NULL,
    parent_context_rev INTEGER,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (session_id, context_rev)
);

CREATE TABLE context_blobs (
    blob_id TEXT PRIMARY KEY,
    created_at TEXT NOT NULL,
    summary_text TEXT NOT NULL,
    source_session_id TEXT,
    source_context_rev INTEGER,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE turn_records (
    turn_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    origin TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TEXT NOT NULL,
    ended_at TEXT,
    utterance_id TEXT,
    final_response_rev TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE artifacts (
    artifact_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    path TEXT NOT NULL,
    media_type TEXT,
    sha256 TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE tool_state (
    tool_name TEXT NOT NULL,
    key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tool_name, key)
);

CREATE TABLE feedback_cues (
    cue_id TEXT PRIMARY KEY,
    spoken_text TEXT,
    display_text TEXT,
    channels TEXT NOT NULL CHECK (channels IN ('spoken', 'displayed', 'both')),
    voice_json TEXT,
    earcon_id TEXT,
    updated_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);
"#;

pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    id: MIGRATION_001_ID,
    description: "initial Gabby persona/session/utterance/queue/context schema",
    sql: MIGRATION_001_SQL,
}];

pub fn migration_for_version(version: u32) -> Option<&'static Migration> {
    MIGRATIONS.iter().find(|m| m.version == version)
}

pub fn migration_checksum(migration: &Migration) -> String {
    sha256_hex(
        format!(
            "{}|{}|{}",
            migration.version, migration.id, migration.sql
        )
        .as_bytes(),
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppliedMigrationInfo {
    pub version: u32,
    pub migration_id: String,
    pub checksum: String,
    pub applied_at: String,
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SchemaStatus {
    pub path: PathBuf,
    pub exists: bool,
    pub schema_version: Option<u32>,
    pub required_version: u32,
    pub up_to_date: bool,
    pub applied_migrations: Vec<AppliedMigrationInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpgradeReport {
    pub path: PathBuf,
    pub from_version: u32,
    pub to_version: u32,
    pub applied: Vec<String>,
    pub backup_path: Option<PathBuf>,
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool, StoreError> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        params![name],
        |row| row.get(0),
    )?;
    Ok(count > 0)
}

pub fn ensure_meta_tables(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS schema_meta (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            schema_version INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            migration_id TEXT NOT NULL UNIQUE,
            checksum TEXT NOT NULL,
            applied_at TEXT NOT NULL,
            description TEXT NOT NULL
        );
        "#,
    )?;
    Ok(())
}

/// Read the in-database schema version. Returns `None` when the database has
/// no Gabby schema (`schema_meta`/version row absent).
pub fn read_schema_version(
    conn: &Connection,
    path: &Path,
) -> Result<Option<u32>, StoreError> {
    if !table_exists(conn, "schema_meta")? {
        return Ok(None);
    }
    let meta_version: Option<u32> = conn
        .query_row(
            "SELECT schema_version FROM schema_meta WHERE id = 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let Some(meta_version) = meta_version else {
        return Ok(None);
    };
    let migrations_version: u32 = if table_exists(conn, "schema_migrations")? {
        conn.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            [],
            |row| row.get(0),
        )?
    } else if meta_version == 0 {
        0
    } else {
        return Err(StoreError::SchemaInconsistent {
            path: path.to_path_buf(),
            detail: format!(
                "schema_meta reports version {meta_version} but schema_migrations table is missing"
            ),
        });
    };
    if migrations_version != meta_version {
        return Err(StoreError::SchemaInconsistent {
            path: path.to_path_buf(),
            detail: format!(
                "schema_meta version {meta_version} does not match schema_migrations max version {migrations_version}"
            ),
        });
    }
    Ok(Some(meta_version))
}

pub fn applied_migrations(
    conn: &Connection,
    path: &Path,
) -> Result<Vec<AppliedMigrationInfo>, StoreError> {
    if !table_exists(conn, "schema_migrations")? {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare(
        "SELECT version, migration_id, checksum, applied_at, description
         FROM schema_migrations ORDER BY version ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(AppliedMigrationInfo {
            version: row.get(0)?,
            migration_id: row.get(1)?,
            checksum: row.get(2)?,
            applied_at: row.get(3)?,
            description: row.get(4)?,
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    let _ = path;
    Ok(out)
}

pub fn verify_applied_migrations(
    conn: &Connection,
    path: &Path,
    version: u32,
) -> Result<(), StoreError> {
    let applied = applied_migrations(conn, path)?;
    for info in &applied {
        let Some(known) = migration_for_version(info.version) else {
            return Err(StoreError::SchemaInconsistent {
                path: path.to_path_buf(),
                detail: format!(
                    "unknown applied migration version {} ({})",
                    info.version, info.migration_id
                ),
            });
        };
        if info.version <= version {
            let expected = migration_checksum(known);
            if info.checksum != expected || info.migration_id != known.id {
                return Err(StoreError::SchemaChecksumMismatch {
                    path: path.to_path_buf(),
                    migration_id: known.id.to_string(),
                    stored: format!("{} / {}", info.migration_id, info.checksum),
                    expected: format!("{} / {}", known.id, expected),
                });
            }
        }
    }
    for migration in MIGRATIONS
        .iter()
        .filter(|m| m.version <= version)
    {
        if !applied.iter().any(|a| a.version == migration.version) {
            return Err(StoreError::SchemaInconsistent {
                path: path.to_path_buf(),
                detail: format!(
                    "schema version reports {version} but migration {} is not recorded",
                    migration.id
                ),
            });
        }
    }
    Ok(())
}

fn backup_path(db_path: &Path, version: u32) -> PathBuf {
    let dir = db_path.parent().unwrap_or_else(|| Path::new("."));
    let base = format!("persona.db.bak.v{version}");
    let candidate = dir.join(&base);
    if !candidate.exists() {
        return candidate;
    }
    let ts = time::OffsetDateTime::now_utc().unix_timestamp();
    for counter in 0..1000u32 {
        let candidate = dir.join(format!("{base}.{ts}.{counter}"));
        if !candidate.exists() {
            return candidate;
        }
    }
    dir.join(format!("{base}.{ts}.overflow"))
}

fn backup_database(conn: &Connection, db_path: &Path, from_version: u32) -> Result<Option<PathBuf>, StoreError> {
    if !db_path.exists() {
        return Ok(None);
    }
    let len = std::fs::metadata(db_path)
        .map_err(|source| StoreError::Io {
            path: db_path.to_path_buf(),
            source,
        })?
        .len();
    if len == 0 {
        return Ok(None);
    }
    // Flush WAL contents into the main database before copying the file.
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
    let target = backup_path(db_path, from_version);
    std::fs::copy(db_path, &target).map_err(|source| StoreError::Io {
        path: target.clone(),
        source,
    })?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(PRIVATE_FILE_MODE))
        .map_err(|source| StoreError::Io {
            path: target.clone(),
            source,
        })?;
    Ok(Some(target))
}

/// Apply all pending migrations transactionally, after backing up an existing
/// non-empty database. Refuses unknown/newer schemas.
pub fn upgrade_database(
    conn: &Connection,
    db_path: &Path,
    now: &str,
) -> Result<UpgradeReport, StoreError> {
    let existing_version = read_schema_version(conn, db_path)?;
    if let Some(version) = existing_version {
        if version > SCHEMA_VERSION {
            return Err(StoreError::SchemaTooNew {
                path: db_path.to_path_buf(),
                found: version,
                required: SCHEMA_VERSION,
            });
        }
        verify_applied_migrations(conn, db_path, version)?;
    }
    let from_version = existing_version.unwrap_or(0);
    if from_version == SCHEMA_VERSION {
        return Ok(UpgradeReport {
            path: db_path.to_path_buf(),
            from_version,
            to_version: SCHEMA_VERSION,
            applied: Vec::new(),
            backup_path: None,
        });
    }

    let backup_path = backup_database(conn, db_path, from_version)?;
    ensure_meta_tables(conn)?;

    let pending: Vec<&Migration> = MIGRATIONS
        .iter()
        .filter(|m| m.version > from_version && m.version <= SCHEMA_VERSION)
        .collect();

    // rusqlite `transaction` needs &mut Connection; use explicit BEGIN/COMMIT
    // on &Connection so callers can share the serialized connection handle.
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let apply_result: Result<(), StoreError> = (|| {
        for migration in &pending {
            conn.execute_batch(migration.sql)?;
            conn.execute(
                "INSERT INTO schema_migrations (version, migration_id, checksum, applied_at, description)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    migration.version,
                    migration.id,
                    migration_checksum(migration),
                    now,
                    migration.description
                ],
            )?;
        }
        conn.execute(
            "INSERT INTO schema_meta (id, schema_version, updated_at) VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET schema_version = excluded.schema_version, updated_at = excluded.updated_at",
            params![SCHEMA_VERSION, now],
        )?;
        Ok(())
    })();
    match apply_result {
        Ok(()) => {
            conn.execute_batch("COMMIT")?;
        }
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK");
            return Err(err);
        }
    }

    Ok(UpgradeReport {
        path: db_path.to_path_buf(),
        from_version,
        to_version: SCHEMA_VERSION,
        applied: pending.iter().map(|m| m.id.to_string()).collect(),
        backup_path,
    })
}

pub fn schema_status(db_path: &Path) -> Result<SchemaStatus, StoreError> {
    if !db_path.exists() {
        return Ok(SchemaStatus {
            path: db_path.to_path_buf(),
            exists: false,
            schema_version: None,
            required_version: SCHEMA_VERSION,
            up_to_date: false,
            applied_migrations: Vec::new(),
        });
    }
    let conn = Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let version = read_schema_version(&conn, db_path)?;
    if let Some(v) = version {
        if v <= SCHEMA_VERSION {
            verify_applied_migrations(&conn, db_path, v)?;
        }
    }
    let applied = applied_migrations(&conn, db_path)?;
    Ok(SchemaStatus {
        path: db_path.to_path_buf(),
        exists: true,
        schema_version: version,
        required_version: SCHEMA_VERSION,
        up_to_date: version == Some(SCHEMA_VERSION),
        applied_migrations: applied,
    })
}

/// Upgrade a persona directory's `persona.db` (creating it if needed).
pub fn upgrade_persona_at(persona_dir: &Path, now: &str) -> Result<UpgradeReport, StoreError> {
    crate::config::home::ensure_private_dir(persona_dir)?;
    let persona_id = persona_dir
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| StoreError::InvalidInput("persona directory has no usable name".to_string()))?
        .to_string();
    crate::store::validate_id("persona", &persona_id)?;
    let db_path = persona_dir.join("persona.db");
    let conn = crate::store::open_connection(&db_path)?;
    let report = upgrade_database(&conn, &db_path, now)?;
    // Ensure a personas metadata row exists matching the directory identity.
    let defaults = "{}";
    conn.execute(
        "INSERT INTO personas (persona_id, display_name, created_at, updated_at, defaults_json)
         VALUES (?1, NULL, ?2, ?2, ?3)
         ON CONFLICT(persona_id) DO NOTHING",
        params![persona_id, now, defaults],
    )?;
    Ok(report)
}

/// Upgrade a persona within `paths` (creating its directory/DB if needed).
pub fn upgrade_persona_db(
    paths: &GabbyPaths,
    persona_id: &str,
) -> Result<UpgradeReport, StoreError> {
    crate::store::validate_id("persona", persona_id)?;
    paths.ensure_persona_dirs(persona_id)?;
    upgrade_persona_at(&paths.persona_dir(persona_id), &crate::config::now_rfc3339())
}
