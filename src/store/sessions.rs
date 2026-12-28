// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Sessions, context revisions/snapshots, context blobs, fork/bootstrap
//! plumbing, surfaces, and the checkpoint hook seam.

use std::path::Path;

use rusqlite::{OptionalExtension, Row, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::config::now_rfc3339;
use crate::protocol::records::{HistoryRecord, SessionEvent};
use crate::store::files::rel;
use crate::store::{
    PersonaStore, StoreError, files, parse_metadata_json, sha256_hex, validate_id,
};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SessionKind {
    Chat,
    Controller,
}

impl SessionKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            SessionKind::Chat => "chat",
            SessionKind::Controller => "controller",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "chat" => Ok(SessionKind::Chat),
            "controller" => Ok(SessionKind::Controller),
            other => Err(StoreError::InvalidInput(format!(
                "invalid session kind {other:?} (expected chat or controller)"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SeedKind {
    Empty,
    Fork,
    ContextBlob,
    Summary,
}

impl SeedKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            SeedKind::Empty => "empty",
            SeedKind::Fork => "fork",
            SeedKind::ContextBlob => "context_blob",
            SeedKind::Summary => "summary",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "empty" => Ok(SeedKind::Empty),
            "fork" => Ok(SeedKind::Fork),
            "context_blob" => Ok(SeedKind::ContextBlob),
            "summary" => Ok(SeedKind::Summary),
            other => Err(StoreError::InvalidInput(format!(
                "invalid seed kind {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Active,
    Archived,
}

impl SessionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            SessionStatus::Active => "active",
            SessionStatus::Archived => "archived",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "active" => Ok(SessionStatus::Active),
            "archived" => Ok(SessionStatus::Archived),
            other => Err(StoreError::Corrupt(format!(
                "invalid session status {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContextRevisionKind {
    Turn,
    BargeIn,
    Compaction,
}

impl ContextRevisionKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ContextRevisionKind::Turn => "turn",
            ContextRevisionKind::BargeIn => "barge_in",
            ContextRevisionKind::Compaction => "compaction",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "turn" => Ok(ContextRevisionKind::Turn),
            "barge_in" => Ok(ContextRevisionKind::BargeIn),
            "compaction" => Ok(ContextRevisionKind::Compaction),
            other => Err(StoreError::Corrupt(format!(
                "invalid context revision kind {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionRecord {
    pub session_id: String,
    pub display_name: String,
    pub created_at: String,
    pub updated_at: String,
    pub status: SessionStatus,
    pub kind: SessionKind,
    pub seed_kind: SeedKind,
    pub parent_session_id: Option<String>,
    pub fork_context_rev: Option<u64>,
    pub owned_chat_session_id: Option<String>,
    pub context_rev: u64,
    pub system_path: String,
    pub turn_suffix_path: String,
    pub history_path: String,
    pub log_path: String,
    pub last_context_tokens: Option<u32>,
    pub loom_checkpoint: Option<String>,
    pub metadata: Map<String, Value>,
}

struct RawSession {
    session_id: String,
    display_name: String,
    created_at: String,
    updated_at: String,
    status: String,
    kind: String,
    seed_kind: String,
    parent_session_id: Option<String>,
    fork_context_rev: Option<i64>,
    owned_chat_session_id: Option<String>,
    context_rev: i64,
    system_path: String,
    turn_suffix_path: String,
    history_path: String,
    log_path: String,
    last_context_tokens: Option<i64>,
    loom_checkpoint: Option<String>,
    metadata_json: String,
}

const SESSION_COLS: &str = "session_id, display_name, created_at, updated_at, status, kind, seed_kind, parent_session_id, fork_context_rev, owned_chat_session_id, context_rev, system_path, turn_suffix_path, history_path, log_path, last_context_tokens, loom_checkpoint, metadata_json";

fn raw_session(row: &Row<'_>) -> rusqlite::Result<RawSession> {
    Ok(RawSession {
        session_id: row.get(0)?,
        display_name: row.get(1)?,
        created_at: row.get(2)?,
        updated_at: row.get(3)?,
        status: row.get(4)?,
        kind: row.get(5)?,
        seed_kind: row.get(6)?,
        parent_session_id: row.get(7)?,
        fork_context_rev: row.get(8)?,
        owned_chat_session_id: row.get(9)?,
        context_rev: row.get(10)?,
        system_path: row.get(11)?,
        turn_suffix_path: row.get(12)?,
        history_path: row.get(13)?,
        log_path: row.get(14)?,
        last_context_tokens: row.get(15)?,
        loom_checkpoint: row.get(16)?,
        metadata_json: row.get(17)?,
    })
}

fn session_from_raw(raw: RawSession) -> Result<SessionRecord, StoreError> {
    let metadata = parse_metadata_json(&raw.metadata_json, "sessions.metadata_json")?;
    let context_rev = u64::try_from(raw.context_rev)
        .map_err(|_| StoreError::Corrupt(format!("negative context_rev {}", raw.context_rev)))?;
    let fork_context_rev = match raw.fork_context_rev {
        Some(v) => Some(u64::try_from(v).map_err(|_| {
            StoreError::Corrupt(format!("negative fork_context_rev {v}"))
        })?),
        None => None,
    };
    let last_context_tokens = match raw.last_context_tokens {
        Some(v) => Some(u32::try_from(v).map_err(|_| {
            StoreError::Corrupt(format!("invalid last_context_tokens {v}"))
        })?),
        None => None,
    };
    Ok(SessionRecord {
        session_id: raw.session_id,
        display_name: raw.display_name,
        created_at: raw.created_at,
        updated_at: raw.updated_at,
        status: SessionStatus::parse(&raw.status)?,
        kind: SessionKind::parse(&raw.kind)?,
        seed_kind: SeedKind::parse(&raw.seed_kind)?,
        parent_session_id: raw.parent_session_id,
        fork_context_rev,
        owned_chat_session_id: raw.owned_chat_session_id,
        context_rev,
        system_path: raw.system_path,
        turn_suffix_path: raw.turn_suffix_path,
        history_path: raw.history_path,
        log_path: raw.log_path,
        last_context_tokens,
        loom_checkpoint: raw.loom_checkpoint,
        metadata,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CreateSessionRequest {
    pub session_id: String,
    pub display_name: String,
    pub kind: SessionKind,
    pub owned_chat_session_id: Option<String>,
    pub system_text: Option<String>,
    pub turn_suffix_text: Option<String>,
    pub metadata: Map<String, Value>,
}

impl CreateSessionRequest {
    pub fn new(session_id: impl Into<String>, display_name: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            display_name: display_name.into(),
            kind: SessionKind::Chat,
            owned_chat_session_id: None,
            system_text: None,
            turn_suffix_text: None,
            metadata: Default::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ForkSessionRequest {
    pub source_session_id: String,
    pub new_session_id: String,
    pub display_name: String,
    pub context_rev: Option<u64>,
    pub system_text: Option<String>,
    pub turn_suffix_text: Option<String>,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum BootstrapSeed {
    Empty,
    ContextBlob {
        summary_text: String,
        metadata: Map<String, Value>,
    },
    Summary {
        summary_text: String,
        metadata: Map<String, Value>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BootstrapSessionRequest {
    pub new_session_id: String,
    pub display_name: String,
    pub kind: SessionKind,
    pub owned_chat_session_id: Option<String>,
    pub seed: BootstrapSeed,
    pub system_text: Option<String>,
    pub turn_suffix_text: Option<String>,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextRevision {
    pub session_id: String,
    pub context_rev: u64,
    pub kind: ContextRevisionKind,
    pub history_sha256: String,
    pub snapshot_path: String,
    pub loom_checkpoint: Option<String>,
    pub token_count: Option<u32>,
    pub created_at: String,
    pub parent_context_rev: Option<u64>,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CommitContextRequest {
    pub session_id: String,
    pub kind: ContextRevisionKind,
    pub records: Vec<HistoryRecord>,
    pub token_count: Option<u32>,
    pub loom_checkpoint: Option<String>,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextBlobRecord {
    pub blob_id: String,
    pub created_at: String,
    pub summary_text: String,
    pub source_session_id: Option<String>,
    pub source_context_rev: Option<u64>,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BindSurfaceRequest {
    pub surface_id: String,
    pub modality: String,
    pub owner_agent: Option<String>,
    pub session_id: String,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SurfaceRecord {
    pub surface_id: String,
    pub modality: String,
    pub owner_agent: Option<String>,
    pub bound_session_id: Option<String>,
    pub bound_at: Option<String>,
    pub metadata: Map<String, Value>,
}

/// Checkpoint hook seam for fork/rebuild behavior (M2 Loom adapter implements
/// this; M1 store only persists returned checkpoint names).
pub trait SessionCheckpointHook {
    fn fork_checkpoint(
        &self,
        request: &ForkCheckpointRequest,
    ) -> Result<Option<String>, String>;
    fn request_rebuild(
        &self,
        request: &RebuildCheckpointRequest,
    ) -> Result<Option<String>, String>;
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ForkCheckpointRequest {
    pub source_session_id: String,
    pub new_session_id: String,
    pub context_rev: u64,
    pub source_checkpoint: Option<String>,
    pub persona_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RebuildCheckpointRequest {
    pub persona_id: String,
    pub session_id: String,
    pub context_rev: u64,
    pub history_path: String,
    pub snapshot_path: String,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NullCheckpointHook;

impl SessionCheckpointHook for NullCheckpointHook {
    fn fork_checkpoint(
        &self,
        _request: &ForkCheckpointRequest,
    ) -> Result<Option<String>, String> {
        Ok(None)
    }

    fn request_rebuild(
        &self,
        _request: &RebuildCheckpointRequest,
    ) -> Result<Option<String>, String> {
        Ok(None)
    }
}

impl PersonaStore {
    pub fn get_session(&self, session_id: &str) -> Result<SessionRecord, StoreError> {
        validate_id("session", session_id)?;
        let guard = self.lock()?;
        let raw = guard
            .query_row(
                &format!("SELECT {SESSION_COLS} FROM sessions WHERE session_id = ?1"),
                params![session_id],
                raw_session,
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("session {session_id} not found")))?;
        session_from_raw(raw)
    }

    pub fn list_sessions(&self) -> Result<Vec<SessionRecord>, StoreError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(&format!(
            "SELECT {SESSION_COLS} FROM sessions ORDER BY created_at, session_id"
        ))?;
        let rows = stmt.query_map([], raw_session)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(session_from_raw(row?)?);
        }
        Ok(out)
    }

    pub fn rename_session(
        &self,
        session_id: &str,
        display_name: &str,
    ) -> Result<SessionRecord, StoreError> {
        validate_id("session", session_id)?;
        if display_name.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "display_name must not be empty".to_string(),
            ));
        }
        let now = now_rfc3339();
        {
            let guard = self.lock()?;
            let updated = guard.execute(
                "UPDATE sessions SET display_name = ?1, updated_at = ?2 WHERE session_id = ?3",
                params![display_name, now, session_id],
            )?;
            if updated == 0 {
                return Err(StoreError::NotFound(format!(
                    "session {session_id} not found"
                )));
            }
        }
        self.append_session_event(
            session_id,
            "session.renamed",
            serde_json::json!({"display_name": display_name}),
        )?;
        self.get_session(session_id)
    }

    /// Replace a session's metadata map (used for session-level settings such
    /// as a voice tweak or turn-signal overrides). Logs `session.updated`.
    pub fn update_session_metadata(
        &self,
        session_id: &str,
        metadata: &Map<String, Value>,
    ) -> Result<SessionRecord, StoreError> {
        validate_id("session", session_id)?;
        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(metadata)?;
        {
            let guard = self.lock()?;
            let updated = guard.execute(
                "UPDATE sessions SET metadata_json = ?1, updated_at = ?2 WHERE session_id = ?3",
                params![metadata_json, now, session_id],
            )?;
            if updated == 0 {
                return Err(StoreError::NotFound(format!(
                    "session {session_id} not found"
                )));
            }
        }
        let keys: Vec<&String> = metadata.keys().collect();
        self.append_session_event(
            session_id,
            "session.updated",
            serde_json::json!({"metadata_keys": keys}),
        )?;
        self.get_session(session_id)
    }

    fn validate_owned_chat(&self, conn: &rusqlite::Connection, session_id: Option<&str>) -> Result<(), StoreError> {
        let Some(owned) = session_id else {
            return Ok(());
        };
        let kind: Option<String> = conn
            .query_row(
                "SELECT kind FROM sessions WHERE session_id = ?1",
                params![owned],
                |row| row.get(0),
            )
            .optional()?;
        match kind.as_deref() {
            Some("chat") => Ok(()),
            Some(other) => Err(StoreError::InvalidInput(format!(
                "owned_chat_session_id {owned:?} has kind {other:?}, expected chat"
            ))),
            None => Err(StoreError::NotFound(format!(
                "owned_chat_session_id {owned:?} does not exist"
            ))),
        }
    }

    pub fn create_session(
        &self,
        req: CreateSessionRequest,
    ) -> Result<SessionRecord, StoreError> {
        validate_id("session", &req.session_id)?;
        if req.display_name.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "display_name must not be empty".to_string(),
            ));
        }
        {
            let guard = self.lock()?;
            let exists: i64 = guard.query_row(
                "SELECT COUNT(*) FROM sessions WHERE session_id = ?1",
                params![req.session_id],
                |row| row.get(0),
            )?;
            if exists > 0 {
                return Err(StoreError::AlreadyExists(format!(
                    "session {} already exists",
                    req.session_id
                )));
            }
            self.validate_owned_chat(&guard, req.owned_chat_session_id.as_deref())?;
        }

        let system_text = req.system_text.unwrap_or_default();
        let turn_suffix_text = req.turn_suffix_text.unwrap_or_default();
        files::init_session_files(
            &self.persona_dir,
            &req.session_id,
            &system_text,
            &turn_suffix_text,
        )?;

        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(&req.metadata)?;
        let result: Result<(), StoreError> = (|| {
            let guard = self.lock()?;
            guard.execute(
                "INSERT INTO sessions (
                    session_id, display_name, created_at, updated_at, status, kind, seed_kind,
                    parent_session_id, fork_context_rev, owned_chat_session_id, context_rev,
                    system_path, turn_suffix_path, history_path, log_path,
                    last_context_tokens, loom_checkpoint, metadata_json
                ) VALUES (?1, ?2, ?3, ?3, 'active', ?4, 'empty', NULL, NULL, ?5, 0,
                          ?6, ?7, ?8, ?9, NULL, NULL, ?10)",
                params![
                    req.session_id,
                    req.display_name,
                    now,
                    req.kind.as_str(),
                    req.owned_chat_session_id,
                    rel::session_system(&req.session_id),
                    rel::session_turn_suffix(&req.session_id),
                    rel::session_history(&req.session_id),
                    rel::session_log(&req.session_id),
                    metadata_json,
                ],
            )?;
            Ok(())
        })();
        if let Err(err) = result {
            let _ = std::fs::remove_dir_all(self.resolve_path(&rel::session_dir(&req.session_id)));
            return Err(err);
        }
        self.append_session_event(
            &req.session_id,
            "session.created",
            serde_json::json!({
                "display_name": req.display_name,
                "kind": req.kind.as_str(),
                "seed_kind": "empty",
                "owned_chat_session_id": req.owned_chat_session_id,
            }),
        )?;
        self.get_session(&req.session_id)
    }

    pub fn fork_session(
        &self,
        req: ForkSessionRequest,
        hook: Option<&dyn SessionCheckpointHook>,
    ) -> Result<SessionRecord, StoreError> {
        validate_id("session", &req.new_session_id)?;
        validate_id("session", &req.source_session_id)?;
        if req.display_name.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "display_name must not be empty".to_string(),
            ));
        }
        if req.source_session_id == req.new_session_id {
            return Err(StoreError::InvalidInput(
                "new_session_id must differ from source_session_id".to_string(),
            ));
        }
        let source = self.get_session(&req.source_session_id)?;
        let target_rev = req.context_rev.unwrap_or(source.context_rev);
        if target_rev > source.context_rev {
            return Err(StoreError::NotFound(format!(
                "source session {} has no context rev {} (latest {})",
                source.session_id, target_rev, source.context_rev
            )));
        }
        {
            let guard = self.lock()?;
            let exists: i64 = guard.query_row(
                "SELECT COUNT(*) FROM sessions WHERE session_id = ?1",
                params![req.new_session_id],
                |row| row.get(0),
            )?;
            if exists > 0 {
                return Err(StoreError::AlreadyExists(format!(
                    "session {} already exists",
                    req.new_session_id
                )));
            }
            self.validate_owned_chat(&guard, source.owned_chat_session_id.as_deref())?;
        }

        let source_revs: Vec<ContextRevision> = self
            .list_context_revisions(&source.session_id)?
            .into_iter()
            .filter(|r| r.context_rev <= target_rev)
            .collect();

        let source_system = files::read_file_string(&self.resolve_path(&source.system_path))?;
        let source_turn_suffix =
            files::read_file_string(&self.resolve_path(&source.turn_suffix_path))?;
        let system_text = req.system_text.unwrap_or(source_system);
        let turn_suffix_text = req.turn_suffix_text.unwrap_or(source_turn_suffix);

        files::init_session_files(
            &self.persona_dir,
            &req.new_session_id,
            &system_text,
            &turn_suffix_text,
        )?;

        let copy_result: Result<(), StoreError> = (|| {
            for rev in &source_revs {
                let src_path = self.resolve_path(&rev.snapshot_path);
                let bytes = files::read_file_bytes(&src_path)?;
                files::parse_history_bytes(&bytes, &src_path.display().to_string())?;
                let dst_rel = rel::session_snapshot(&req.new_session_id, rev.context_rev);
                files::write_immutable_file(&self.resolve_path(&dst_rel), &bytes)?;
            }
            // Current canonical history is the target snapshot (empty for rev 0).
            let target_bytes = if target_rev == 0 {
                Vec::new()
            } else {
                let src_path = self.resolve_path(&rel::session_snapshot(
                    &source.session_id,
                    target_rev,
                ));
                files::read_file_bytes(&src_path)?
            };
            files::parse_history_bytes(
                &target_bytes,
                &format!("source {} rev {}", source.session_id, target_rev),
            )?;
            files::write_private_file(
                &self.resolve_path(&rel::session_history(&req.new_session_id)),
                &target_bytes,
            )?;
            Ok(())
        })();
        if let Err(err) = copy_result {
            let _ = std::fs::remove_dir_all(self.resolve_path(&rel::session_dir(&req.new_session_id)));
            return Err(err);
        }

        let target_rev_row = source_revs.iter().find(|r| r.context_rev == target_rev);
        let source_checkpoint = target_rev_row
            .and_then(|r| r.loom_checkpoint.clone())
            .or_else(|| {
                if target_rev == source.context_rev {
                    source.loom_checkpoint.clone()
                } else {
                    None
                }
            });
        let fork_req = ForkCheckpointRequest {
            source_session_id: source.session_id.clone(),
            new_session_id: req.new_session_id.clone(),
            context_rev: target_rev,
            source_checkpoint,
            persona_id: self.persona_id.clone(),
        };
        let checkpoint = match hook {
            Some(h) => h
                .fork_checkpoint(&fork_req)
                .map_err(StoreError::CheckpointHook)?,
            None => None,
        };

        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(&req.metadata)?;
        let db_result: Result<(), StoreError> = (|| {
            let guard = self.lock()?;
            let tx = guard.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO sessions (
                    session_id, display_name, created_at, updated_at, status, kind, seed_kind,
                    parent_session_id, fork_context_rev, owned_chat_session_id, context_rev,
                    system_path, turn_suffix_path, history_path, log_path,
                    last_context_tokens, loom_checkpoint, metadata_json
                ) VALUES (?1, ?2, ?3, ?3, 'active', ?4, 'fork', ?5, ?6, ?7, ?6,
                          ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    req.new_session_id,
                    req.display_name,
                    now,
                    source.kind.as_str(),
                    source.session_id,
                    target_rev as i64,
                    source.owned_chat_session_id,
                    rel::session_system(&req.new_session_id),
                    rel::session_turn_suffix(&req.new_session_id),
                    rel::session_history(&req.new_session_id),
                    rel::session_log(&req.new_session_id),
                    target_rev_row.and_then(|r| r.token_count.map(|v| v as i64)),
                    checkpoint,
                    metadata_json,
                ],
            )?;
            for rev in &source_revs {
                let mut meta = rev.metadata.clone();
                meta.insert(
                    "forked_from_session".to_string(),
                    Value::String(source.session_id.clone()),
                );
                meta.insert(
                    "forked_from_context_rev".to_string(),
                    Value::Number(rev.context_rev.into()),
                );
                let meta_json = serde_json::to_string(&Value::Object(meta))?;
                let snapshot_rel =
                    rel::session_snapshot(&req.new_session_id, rev.context_rev);
                let loom_checkpoint = if rev.context_rev == target_rev {
                    None
                } else {
                    rev.loom_checkpoint.clone()
                };
                tx.execute(
                    "INSERT INTO context_revisions (
                        context_rev, session_id, kind, history_sha256, snapshot_path,
                        loom_checkpoint, token_count, created_at, parent_context_rev, metadata_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    params![
                        rev.context_rev as i64,
                        req.new_session_id,
                        rev.kind.as_str(),
                        rev.history_sha256,
                        snapshot_rel,
                        loom_checkpoint,
                        rev.token_count,
                        rev.created_at,
                        rev.parent_context_rev.map(|v| v as i64),
                        meta_json,
                    ],
                )?;
            }
            tx.commit()?;
            Ok(())
        })();
        if let Err(err) = db_result {
            let _ = std::fs::remove_dir_all(self.resolve_path(&rel::session_dir(&req.new_session_id)));
            return Err(err);
        }

        self.append_session_event(
            &req.new_session_id,
            "session.forked",
            serde_json::json!({
                "parent_session_id": source.session_id,
                "fork_context_rev": target_rev,
                "context_rev": target_rev,
                "display_name": req.display_name,
            }),
        )?;
        self.get_session(&req.new_session_id)
    }

    pub fn bootstrap_session(
        &self,
        req: BootstrapSessionRequest,
    ) -> Result<SessionRecord, StoreError> {
        validate_id("session", &req.new_session_id)?;
        if req.display_name.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "display_name must not be empty".to_string(),
            ));
        }
        match req.seed.clone() {
            BootstrapSeed::Empty => {
                let create = CreateSessionRequest {
                    session_id: req.new_session_id.clone(),
                    display_name: req.display_name,
                    kind: req.kind,
                    owned_chat_session_id: req.owned_chat_session_id,
                    system_text: req.system_text,
                    turn_suffix_text: req.turn_suffix_text,
                    metadata: req.metadata,
                };
                let record = self.create_session(create)?;
                self.append_session_event(
                    &req.new_session_id,
                    "session.bootstrapped",
                    serde_json::json!({"seed_kind": "empty", "context_rev": 0}),
                )?;
                return Ok(record);
            }
            BootstrapSeed::ContextBlob {
                summary_text,
                metadata: seed_metadata,
            } => self.bootstrap_nonempty(
                req,
                SeedKind::ContextBlob,
                "context_blob",
                summary_text,
                seed_metadata,
            ),
            BootstrapSeed::Summary {
                summary_text,
                metadata: seed_metadata,
            } => self.bootstrap_nonempty(
                req,
                SeedKind::Summary,
                "summary",
                summary_text,
                seed_metadata,
            ),
        }
    }

    fn bootstrap_nonempty(
        &self,
        req: BootstrapSessionRequest,
        seed_kind: SeedKind,
        seed_label: &str,
        summary_text: String,
        seed_metadata: Map<String, Value>,
    ) -> Result<SessionRecord, StoreError> {
        {
            let guard = self.lock()?;
            let exists: i64 = guard.query_row(
                "SELECT COUNT(*) FROM sessions WHERE session_id = ?1",
                params![req.new_session_id],
                |row| row.get(0),
            )?;
            if exists > 0 {
                return Err(StoreError::AlreadyExists(format!(
                    "session {} already exists",
                    req.new_session_id
                )));
            }
            self.validate_owned_chat(&guard, req.owned_chat_session_id.as_deref())?;
        }
        files::init_session_files(
            &self.persona_dir,
            &req.new_session_id,
            req.system_text.as_deref().unwrap_or(""),
            req.turn_suffix_text.as_deref().unwrap_or(""),
        )?;

        let now = now_rfc3339();
        let blob_id = Uuid::new_v4().to_string();
        let mut record_meta = seed_metadata.clone();
        record_meta.insert(
            "seed_kind".to_string(),
            Value::String(seed_label.to_string()),
        );
        let history_record = HistoryRecord::compaction(summary_text.clone(), record_meta.clone());
        history_record.validate()?;
        let history_bytes = files::encode_history(&[history_record])?;
        let history_sha = sha256_hex(&history_bytes);
        let snapshot_rel = rel::session_snapshot(&req.new_session_id, 1);
        files::write_immutable_file(&self.resolve_path(&snapshot_rel), &history_bytes)?;
        files::write_private_file(
            &self.resolve_path(&rel::session_history(&req.new_session_id)),
            &history_bytes,
        )?;

        let result: Result<(), StoreError> = (|| {
            let guard = self.lock()?;
            let tx = guard.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO sessions (
                    session_id, display_name, created_at, updated_at, status, kind, seed_kind,
                    parent_session_id, fork_context_rev, owned_chat_session_id, context_rev,
                    system_path, turn_suffix_path, history_path, log_path,
                    last_context_tokens, loom_checkpoint, metadata_json
                ) VALUES (?1, ?2, ?3, ?3, 'active', ?4, ?5, NULL, NULL, ?6, 1,
                          ?7, ?8, ?9, ?10, NULL, NULL, ?11)",
                params![
                    req.new_session_id,
                    req.display_name,
                    now,
                    req.kind.as_str(),
                    seed_kind.as_str(),
                    req.owned_chat_session_id,
                    rel::session_system(&req.new_session_id),
                    rel::session_turn_suffix(&req.new_session_id),
                    rel::session_history(&req.new_session_id),
                    rel::session_log(&req.new_session_id),
                    serde_json::to_string(&req.metadata)?,
                ],
            )?;
            tx.execute(
                "INSERT INTO context_revisions (
                    context_rev, session_id, kind, history_sha256, snapshot_path,
                    loom_checkpoint, token_count, created_at, parent_context_rev, metadata_json
                ) VALUES (1, ?1, 'compaction', ?2, ?3, NULL, NULL, ?4, 0, ?5)",
                params![
                    req.new_session_id,
                    history_sha,
                    snapshot_rel,
                    now,
                    serde_json::to_string(&Value::Object(record_meta))?,
                ],
            )?;
            tx.execute(
                "INSERT INTO context_blobs (
                    blob_id, created_at, summary_text, source_session_id, source_context_rev, metadata_json
                ) VALUES (?1, ?2, ?3, NULL, NULL, ?4)",
                params![
                    blob_id,
                    now,
                    summary_text,
                    serde_json::to_string(&Value::Object(seed_metadata))?,
                ],
            )?;
            tx.commit()?;
            Ok(())
        })();
        if let Err(err) = result {
            let _ = std::fs::remove_dir_all(self.resolve_path(&rel::session_dir(&req.new_session_id)));
            return Err(err);
        }

        self.append_session_event(
            &req.new_session_id,
            "session.bootstrapped",
            serde_json::json!({
                "seed_kind": seed_label,
                "context_rev": 1,
                "blob_id": blob_id,
                "display_name": req.display_name,
            }),
        )?;
        self.append_session_event(
            &req.new_session_id,
            "context.committed",
            serde_json::json!({
                "context_rev": 1,
                "kind": "compaction",
                "history_sha256": history_sha,
                "snapshot_path": snapshot_rel,
                "parent_context_rev": 0,
                "token_count": null,
            }),
        )?;
        self.get_session(&req.new_session_id)
    }

    pub fn append_session_event(
        &self,
        session_id: &str,
        event_type: &str,
        data: Value,
    ) -> Result<SessionEvent, StoreError> {
        files::append_new_session_event(&self.persona_dir, session_id, event_type, data)
    }

    pub fn read_session_events(&self, session_id: &str) -> Result<Vec<SessionEvent>, StoreError> {
        let session = self.get_session(session_id)?;
        files::read_session_events(&self.resolve_path(&session.log_path))
    }

    pub fn read_history(&self, session_id: &str) -> Result<Vec<HistoryRecord>, StoreError> {
        let session = self.get_session(session_id)?;
        files::read_history_file(&self.resolve_path(&session.history_path))
    }

    pub fn read_history_snapshot(
        &self,
        session_id: &str,
        context_rev: u64,
    ) -> Result<Vec<HistoryRecord>, StoreError> {
        self.get_session(session_id)?;
        files::read_snapshot_file(&self.persona_dir, session_id, context_rev)
    }

    pub fn archive_history_snapshot(
        &self,
        session_id: &str,
        context_rev: u64,
    ) -> Result<Vec<HistoryRecord>, StoreError> {
        self.get_session(session_id)?;
        let path = self.resolve_path(&rel::session_archive(session_id, context_rev));
        if !path.exists() {
            return Err(StoreError::NotFound(format!(
                "history archive for session {session_id} rev {context_rev} not found"
            )));
        }
        files::read_history_file(&path)
    }

    pub fn commit_context_rev(
        &self,
        req: CommitContextRequest,
    ) -> Result<ContextRevision, StoreError> {
        if req.records.is_empty() {
            return Err(StoreError::InvalidInput(
                "context commit must contain at least one history record".to_string(),
            ));
        }
        let session = self.get_session(&req.session_id)?;
        let next_rev = session
            .context_rev
            .checked_add(1)
            .ok_or_else(|| StoreError::InvalidInput("context_rev overflow".to_string()))?;
        let history_bytes = files::encode_history(&req.records)?;
        let history_sha = sha256_hex(&history_bytes);
        let snapshot_rel = rel::session_snapshot(&session.session_id, next_rev);
        let snapshot_path = self.resolve_path(&snapshot_rel);
        if snapshot_path.exists() {
            return Err(StoreError::AlreadyExists(format!(
                "history snapshot already exists: {}",
                snapshot_path.display()
            )));
        }
        let history_path = self.resolve_path(&session.history_path);
        let old_history_bytes = if req.kind == ContextRevisionKind::Compaction && session.context_rev > 0
        {
            Some(files::read_file_bytes(&history_path)?)
        } else {
            None
        };

        files::write_immutable_file(&snapshot_path, &history_bytes)?;
        if let Err(err) = files::write_private_file(&history_path, &history_bytes) {
            let _ = std::fs::remove_file(&snapshot_path);
            return Err(err);
        }

        let mut archive_rel: Option<String> = None;
        if let Some(old_bytes) = &old_history_bytes {
            let archive = rel::session_archive(&session.session_id, session.context_rev);
            let archive_path = self.resolve_path(&archive);
            if !archive_path.exists() {
                files::write_immutable_file(&archive_path, old_bytes)?;
            }
            archive_rel = Some(archive);
        }

        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(&req.metadata)?;
        let result: Result<(), StoreError> = (|| {
            let guard = self.lock()?;
            let tx = guard.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO context_revisions (
                    context_rev, session_id, kind, history_sha256, snapshot_path,
                    loom_checkpoint, token_count, created_at, parent_context_rev, metadata_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    next_rev as i64,
                    session.session_id,
                    req.kind.as_str(),
                    history_sha,
                    snapshot_rel,
                    req.loom_checkpoint,
                    req.token_count,
                    now,
                    session.context_rev as i64,
                    metadata_json,
                ],
            )?;
            tx.execute(
                "UPDATE sessions SET context_rev = ?1, last_context_tokens = ?2, loom_checkpoint = ?3, updated_at = ?4 WHERE session_id = ?5",
                params![
                    next_rev as i64,
                    req.token_count,
                    req.loom_checkpoint,
                    now,
                    session.session_id,
                ],
            )?;
            tx.commit()?;
            Ok(())
        })();
        if let Err(err) = result {
            // Keep the old canonical history effective if the DB transaction failed.
            let _ = files::write_private_file(&history_path, &old_history_bytes.unwrap_or_default());
            let _ = std::fs::remove_file(&snapshot_path);
            return Err(err);
        }

        self.append_session_event(
            &session.session_id,
            "context.committed",
            serde_json::json!({
                "context_rev": next_rev,
                "kind": req.kind.as_str(),
                "history_sha256": history_sha,
                "snapshot_path": snapshot_rel,
                "loom_checkpoint": req.loom_checkpoint,
                "token_count": req.token_count,
                "parent_context_rev": session.context_rev,
                "archive_path": archive_rel,
            }),
        )?;

        Ok(ContextRevision {
            session_id: session.session_id,
            context_rev: next_rev,
            kind: req.kind,
            history_sha256: history_sha,
            snapshot_path: snapshot_rel,
            loom_checkpoint: req.loom_checkpoint,
            token_count: req.token_count,
            created_at: now,
            parent_context_rev: Some(session.context_rev),
            metadata: req.metadata,
        })
    }

    pub fn list_context_revisions(
        &self,
        session_id: &str,
    ) -> Result<Vec<ContextRevision>, StoreError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT context_rev, session_id, kind, history_sha256, snapshot_path,
                    loom_checkpoint, token_count, created_at, parent_context_rev, metadata_json
             FROM context_revisions WHERE session_id = ?1 ORDER BY context_rev ASC",
        )?;
        let rows = stmt.query_map(params![session_id], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<i64>>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, Option<i64>>(8)?,
                row.get::<_, String>(9)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (
                rev,
                sid,
                kind,
                sha,
                snapshot_path,
                checkpoint,
                token_count,
                created_at,
                parent_rev,
                metadata_json,
            ) = row?;
            let context_rev = u64::try_from(rev)
                .map_err(|_| StoreError::Corrupt(format!("negative context_rev {rev}")))?;
            let parent_context_rev = match parent_rev {
                Some(v) => Some(u64::try_from(v).map_err(|_| {
                    StoreError::Corrupt(format!("negative parent_context_rev {v}"))
                })?),
                None => None,
            };
            let token_count = match token_count {
                Some(v) => Some(u32::try_from(v).map_err(|_| {
                    StoreError::Corrupt(format!("invalid token_count {v}"))
                })?),
                None => None,
            };
            out.push(ContextRevision {
                session_id: sid,
                context_rev,
                kind: ContextRevisionKind::parse(&kind)?,
                history_sha256: sha,
                snapshot_path,
                loom_checkpoint: checkpoint,
                token_count,
                created_at,
                parent_context_rev,
                metadata: parse_metadata_json(&metadata_json, "context_revisions.metadata_json")?,
            });
        }
        Ok(out)
    }

    pub fn get_context_revision(
        &self,
        session_id: &str,
        context_rev: u64,
    ) -> Result<Option<ContextRevision>, StoreError> {
        Ok(self
            .list_context_revisions(session_id)?
            .into_iter()
            .find(|r| r.context_rev == context_rev))
    }

    pub fn request_checkpoint_rebuild(
        &self,
        hook: &dyn SessionCheckpointHook,
        session_id: &str,
    ) -> Result<Option<String>, StoreError> {
        let session = self.get_session(session_id)?;
        let snapshot_rel = rel::session_snapshot(session_id, session.context_rev);
        let request = RebuildCheckpointRequest {
            persona_id: self.persona_id.clone(),
            session_id: session_id.to_string(),
            context_rev: session.context_rev,
            history_path: session.history_path.clone(),
            snapshot_path: snapshot_rel,
        };
        let checkpoint = hook
            .request_rebuild(&request)
            .map_err(StoreError::CheckpointHook)?;
        if let Some(cp) = &checkpoint {
            let now = now_rfc3339();
            let guard = self.lock()?;
            guard.execute(
                "UPDATE sessions SET loom_checkpoint = ?1, updated_at = ?2 WHERE session_id = ?3",
                params![cp, now, session_id],
            )?;
            drop(guard);
            self.append_session_event(
                session_id,
                "context.rebuilt",
                serde_json::json!({
                    "context_rev": session.context_rev,
                    "loom_checkpoint": cp,
                }),
            )?;
        }
        Ok(checkpoint)
    }

    pub fn store_context_blob(
        &self,
        summary_text: &str,
        source_session_id: Option<&str>,
        source_context_rev: Option<u64>,
        metadata: &Map<String, Value>,
    ) -> Result<ContextBlobRecord, StoreError> {
        if summary_text.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "context blob summary_text must not be empty".to_string(),
            ));
        }
        let blob_id = Uuid::new_v4().to_string();
        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(&Value::Object(metadata.clone()))?;
        {
            let guard = self.lock()?;
            guard.execute(
                "INSERT INTO context_blobs (blob_id, created_at, summary_text, source_session_id, source_context_rev, metadata_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    blob_id,
                    now,
                    summary_text,
                    source_session_id,
                    source_context_rev.map(|v| v as i64),
                    metadata_json,
                ],
            )?;
        }
        Ok(ContextBlobRecord {
            blob_id,
            created_at: now,
            summary_text: summary_text.to_string(),
            source_session_id: source_session_id.map(str::to_string),
            source_context_rev,
            metadata: metadata.clone(),
        })
    }

    pub fn get_context_blob(&self, blob_id: &str) -> Result<ContextBlobRecord, StoreError> {
        let guard = self.lock()?;
        let row = guard
            .query_row(
                "SELECT blob_id, created_at, summary_text, source_session_id, source_context_rev, metadata_json
                 FROM context_blobs WHERE blob_id = ?1",
                params![blob_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                        row.get::<_, String>(5)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("context blob {blob_id} not found")))?;
        let source_context_rev = match row.4 {
            Some(v) => Some(u64::try_from(v).map_err(|_| {
                StoreError::Corrupt(format!("negative source_context_rev {v}"))
            })?),
            None => None,
        };
        Ok(ContextBlobRecord {
            blob_id: row.0,
            created_at: row.1,
            summary_text: row.2,
            source_session_id: row.3,
            source_context_rev,
            metadata: parse_metadata_json(&row.5, "context_blobs.metadata_json")?,
        })
    }

    pub fn list_context_blobs(&self) -> Result<Vec<ContextBlobRecord>, StoreError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT blob_id, created_at, summary_text, source_session_id, source_context_rev, metadata_json
             FROM context_blobs ORDER BY created_at, blob_id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<i64>>(4)?,
                row.get::<_, String>(5)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let row = row?;
            let source_context_rev = match row.4 {
                Some(v) => Some(u64::try_from(v).map_err(|_| {
                    StoreError::Corrupt(format!("negative source_context_rev {v}"))
                })?),
                None => None,
            };
            out.push(ContextBlobRecord {
                blob_id: row.0,
                created_at: row.1,
                summary_text: row.2,
                source_session_id: row.3,
                source_context_rev,
                metadata: parse_metadata_json(&row.5, "context_blobs.metadata_json")?,
            });
        }
        Ok(out)
    }

    pub fn bind_surface(&self, req: BindSurfaceRequest) -> Result<SurfaceRecord, StoreError> {
        validate_id("surface", &req.surface_id)?;
        if req.modality.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "surface modality must not be empty".to_string(),
            ));
        }
        let session = self.get_session(&req.session_id)?;
        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(&Value::Object(req.metadata.clone()))?;
        let previous: Option<String> = {
            let guard = self.lock()?;
            let previous: Option<String> = guard
                .query_row(
                    "SELECT bound_session_id FROM surfaces WHERE surface_id = ?1",
                    params![req.surface_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            guard.execute(
                "INSERT INTO surfaces (surface_id, modality, owner_agent, bound_session_id, bound_at, metadata_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(surface_id) DO UPDATE SET
                    modality = excluded.modality,
                    owner_agent = excluded.owner_agent,
                    bound_session_id = excluded.bound_session_id,
                    bound_at = excluded.bound_at,
                    metadata_json = excluded.metadata_json",
                params![
                    req.surface_id,
                    req.modality,
                    req.owner_agent,
                    req.session_id,
                    now,
                    metadata_json,
                ],
            )?;
            previous
        };
        match previous {
            Some(prev) if prev != session.session_id => {
                self.append_session_event(
                    &session.session_id,
                    "surface.switched",
                    serde_json::json!({
                        "surface_id": req.surface_id,
                        "modality": req.modality,
                        "from_session_id": prev,
                        "to_session_id": session.session_id,
                    }),
                )?;
                self.append_session_event(
                    &prev,
                    "surface.switched",
                    serde_json::json!({
                        "surface_id": req.surface_id,
                        "modality": req.modality,
                        "from_session_id": prev,
                        "to_session_id": session.session_id,
                    }),
                )?;
            }
            _ => {
                self.append_session_event(
                    &session.session_id,
                    "surface.bound",
                    serde_json::json!({
                        "surface_id": req.surface_id,
                        "modality": req.modality,
                        "previous_session_id": previous,
                    }),
                )?;
            }
        }
        self.get_surface(&req.surface_id)
    }

    pub fn get_surface(&self, surface_id: &str) -> Result<SurfaceRecord, StoreError> {
        let guard = self.lock()?;
        let row = guard
            .query_row(
                "SELECT surface_id, modality, owner_agent, bound_session_id, bound_at, metadata_json
                 FROM surfaces WHERE surface_id = ?1",
                params![surface_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, String>(5)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("surface {surface_id} not found")))?;
        Ok(SurfaceRecord {
            surface_id: row.0,
            modality: row.1,
            owner_agent: row.2,
            bound_session_id: row.3,
            bound_at: row.4,
            metadata: parse_metadata_json(&row.5, "surfaces.metadata_json")?,
        })
    }

    pub fn list_surfaces(&self) -> Result<Vec<SurfaceRecord>, StoreError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT surface_id, modality, owner_agent, bound_session_id, bound_at, metadata_json
             FROM surfaces ORDER BY surface_id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, String>(5)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let row = row?;
            out.push(SurfaceRecord {
                surface_id: row.0,
                modality: row.1,
                owner_agent: row.2,
                bound_session_id: row.3,
                bound_at: row.4,
                metadata: parse_metadata_json(&row.5, "surfaces.metadata_json")?,
            });
        }
        Ok(out)
    }
}

/// Convenience: read the authoritative system/turn-suffix text files for a
/// session (used by fork/CLI/tests).
pub fn read_session_text_file(store: &PersonaStore, relative_path: &str) -> Result<String, StoreError> {
    let path: &Path = &store.resolve_path(relative_path);
    files::read_file_string(path)
}
