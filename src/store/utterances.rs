// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Utterances, raw audio artifacts, immutable transcript revisions, and
//! selection. Revisions are insert-only (also enforced by SQLite triggers).

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::config::home::write_private_atomic;
use crate::config::now_rfc3339;
use crate::store::files::rel;
use crate::store::{
    PersonaStore, StoreError, files, parse_metadata_json, sha256_hex, validate_id,
};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UtteranceStatus {
    Draft,
    Captured,
    Transcribing,
    Ready,
    Interrupted,
    Failed,
    Aborted,
}

impl UtteranceStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            UtteranceStatus::Draft => "draft",
            UtteranceStatus::Captured => "captured",
            UtteranceStatus::Transcribing => "transcribing",
            UtteranceStatus::Ready => "ready",
            UtteranceStatus::Interrupted => "interrupted",
            UtteranceStatus::Failed => "failed",
            UtteranceStatus::Aborted => "aborted",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "draft" => Ok(UtteranceStatus::Draft),
            "captured" => Ok(UtteranceStatus::Captured),
            "transcribing" => Ok(UtteranceStatus::Transcribing),
            "ready" => Ok(UtteranceStatus::Ready),
            "interrupted" => Ok(UtteranceStatus::Interrupted),
            "failed" => Ok(UtteranceStatus::Failed),
            "aborted" => Ok(UtteranceStatus::Aborted),
            other => Err(StoreError::Corrupt(format!(
                "invalid utterance status {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UtteranceRecord {
    pub utterance_id: String,
    pub session_id: String,
    pub surface_id: Option<String>,
    pub created_at: String,
    pub finalized_at: Option<String>,
    pub duration_ms: Option<u32>,
    pub sample_rate: Option<u32>,
    pub channels: Option<u16>,
    pub audio_path: Option<String>,
    pub audio_sha256: Option<String>,
    pub audio_bytes: Option<u64>,
    pub quick_asr_revision_id: Option<String>,
    pub selected_revision_id: Option<String>,
    pub status: UtteranceStatus,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NewUtterance {
    pub utterance_id: String,
    pub session_id: String,
    pub surface_id: Option<String>,
    pub duration_ms: Option<u32>,
    pub sample_rate: Option<u32>,
    pub channels: Option<u16>,
    pub audio_path: Option<String>,
    pub audio_sha256: Option<String>,
    pub audio_bytes: Option<u64>,
    pub status: Option<UtteranceStatus>,
    pub metadata: Map<String, Value>,
}

impl NewUtterance {
    pub fn new(utterance_id: impl Into<String>, session_id: impl Into<String>) -> Self {
        Self {
            utterance_id: utterance_id.into(),
            session_id: session_id.into(),
            surface_id: None,
            duration_ms: None,
            sample_rate: None,
            channels: None,
            audio_path: None,
            audio_sha256: None,
            audio_bytes: None,
            status: None,
            metadata: Default::default(),
        }
    }
}

const UTTERANCE_COLS: &str = "utterance_id, session_id, surface_id, created_at, finalized_at, duration_ms, sample_rate, channels, audio_path, audio_sha256, audio_bytes, quick_asr_revision_id, selected_revision_id, status, metadata_json";

struct RawUtterance {
    utterance_id: String,
    session_id: String,
    surface_id: Option<String>,
    created_at: String,
    finalized_at: Option<String>,
    duration_ms: Option<i64>,
    sample_rate: Option<i64>,
    channels: Option<i64>,
    audio_path: Option<String>,
    audio_sha256: Option<String>,
    audio_bytes: Option<i64>,
    quick_asr_revision_id: Option<String>,
    selected_revision_id: Option<String>,
    status: String,
    metadata_json: String,
}

fn raw_utterance(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawUtterance> {
    Ok(RawUtterance {
        utterance_id: row.get(0)?,
        session_id: row.get(1)?,
        surface_id: row.get(2)?,
        created_at: row.get(3)?,
        finalized_at: row.get(4)?,
        duration_ms: row.get(5)?,
        sample_rate: row.get(6)?,
        channels: row.get(7)?,
        audio_path: row.get(8)?,
        audio_sha256: row.get(9)?,
        audio_bytes: row.get(10)?,
        quick_asr_revision_id: row.get(11)?,
        selected_revision_id: row.get(12)?,
        status: row.get(13)?,
        metadata_json: row.get(14)?,
    })
}

fn utterance_from_raw(raw: RawUtterance) -> Result<UtteranceRecord, StoreError> {
    let duration_ms = match raw.duration_ms {
        Some(v) => Some(u32::try_from(v).map_err(|_| StoreError::Corrupt(format!("duration_ms {v}")))?),
        None => None,
    };
    let sample_rate = match raw.sample_rate {
        Some(v) => Some(u32::try_from(v).map_err(|_| StoreError::Corrupt(format!("sample_rate {v}")))?),
        None => None,
    };
    let channels = match raw.channels {
        Some(v) => Some(u16::try_from(v).map_err(|_| StoreError::Corrupt(format!("channels {v}")))?),
        None => None,
    };
    let audio_bytes = match raw.audio_bytes {
        Some(v) => Some(u64::try_from(v).map_err(|_| StoreError::Corrupt(format!("audio_bytes {v}")))?),
        None => None,
    };
    Ok(UtteranceRecord {
        utterance_id: raw.utterance_id,
        session_id: raw.session_id,
        surface_id: raw.surface_id,
        created_at: raw.created_at,
        finalized_at: raw.finalized_at,
        duration_ms,
        sample_rate,
        channels,
        audio_path: raw.audio_path,
        audio_sha256: raw.audio_sha256,
        audio_bytes,
        quick_asr_revision_id: raw.quick_asr_revision_id,
        selected_revision_id: raw.selected_revision_id,
        status: UtteranceStatus::parse(&raw.status)?,
        metadata: parse_metadata_json(&raw.metadata_json, "utterances.metadata_json")?,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StoredAudio {
    pub artifact_id: String,
    pub utterance_id: String,
    pub path: String,
    pub media_type: String,
    pub sha256: String,
    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ArtifactRecord {
    pub artifact_id: String,
    pub kind: String,
    pub path: String,
    pub media_type: Option<String>,
    pub sha256: String,
    pub bytes: u64,
    pub created_at: String,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptRevisionKind {
    QuickAsr,
    QualityAsr,
    AgentCorrection,
}

impl TranscriptRevisionKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            TranscriptRevisionKind::QuickAsr => "quick_asr",
            TranscriptRevisionKind::QualityAsr => "quality_asr",
            TranscriptRevisionKind::AgentCorrection => "agent_correction",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "quick_asr" => Ok(TranscriptRevisionKind::QuickAsr),
            "quality_asr" => Ok(TranscriptRevisionKind::QualityAsr),
            "agent_correction" => Ok(TranscriptRevisionKind::AgentCorrection),
            other => Err(StoreError::Corrupt(format!(
                "invalid transcript revision kind {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NewTranscriptRevision {
    pub utterance_id: String,
    pub kind: TranscriptRevisionKind,
    pub text: String,
    pub source_model: Option<String>,
    pub source_ref: Option<String>,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TranscriptRevision {
    pub revision_id: String,
    pub utterance_id: String,
    pub kind: TranscriptRevisionKind,
    pub text: String,
    pub source_model: Option<String>,
    pub source_ref: Option<String>,
    pub created_at: String,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SelectRevisionResult {
    pub revision: TranscriptRevision,
    pub context_dirty: bool,
}

fn revision_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<(
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    String,
    String,
)> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
    ))
}

fn revision_from_tuple(
    row: (
        String,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        String,
        String,
    ),
) -> Result<TranscriptRevision, StoreError> {
    Ok(TranscriptRevision {
        revision_id: row.0,
        utterance_id: row.1,
        kind: TranscriptRevisionKind::parse(&row.2)?,
        text: row.3,
        source_model: row.4,
        source_ref: row.5,
        created_at: row.6,
        metadata: parse_metadata_json(&row.7, "transcript_revisions.metadata_json")?,
    })
}

fn media_type_for_ext(ext: &str) -> &'static str {
    match ext {
        "wav" => "audio/wav",
        "pcm" => "audio/pcm",
        "flac" => "audio/flac",
        "mp3" => "audio/mpeg",
        _ => "application/octet-stream",
    }
}

impl PersonaStore {
    pub fn store_audio_artifact(
        &self,
        utterance_id: &str,
        extension: &str,
        bytes: &[u8],
    ) -> Result<StoredAudio, StoreError> {
        validate_id("utterance", utterance_id)?;
        if extension.is_empty()
            || extension.len() > 8
            || !extension
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        {
            return Err(StoreError::InvalidInput(format!(
                "invalid audio extension {extension:?}"
            )));
        }
        let relative = rel::audio_file(utterance_id, extension);
        let path = self.resolve_path(&relative);
        write_private_atomic(&path, bytes)?;
        let sha256 = sha256_hex(bytes);
        let artifact_id = Uuid::new_v4().to_string();
        let now = now_rfc3339();
        let media_type = media_type_for_ext(extension);
        {
            let guard = self.lock()?;
            guard.execute(
                "INSERT INTO artifacts (artifact_id, kind, path, media_type, sha256, bytes, created_at, metadata_json)
                 VALUES (?1, 'audio', ?2, ?3, ?4, ?5, ?6, '{}')",
                params![
                    artifact_id,
                    relative,
                    media_type,
                    sha256,
                    bytes.len() as i64,
                    now,
                ],
            )?;
        }
        Ok(StoredAudio {
            artifact_id,
            utterance_id: utterance_id.to_string(),
            path: relative,
            media_type: media_type.to_string(),
            sha256,
            bytes: bytes.len() as u64,
        })
    }

    pub fn get_artifact(&self, artifact_id: &str) -> Result<ArtifactRecord, StoreError> {
        let guard = self.lock()?;
        let row = guard
            .query_row(
                "SELECT artifact_id, kind, path, media_type, sha256, bytes, created_at, metadata_json
                 FROM artifacts WHERE artifact_id = ?1",
                params![artifact_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("artifact {artifact_id} not found")))?;
        Ok(ArtifactRecord {
            artifact_id: row.0,
            kind: row.1,
            path: row.2,
            media_type: row.3,
            sha256: row.4,
            bytes: u64::try_from(row.5)
                .map_err(|_| StoreError::Corrupt(format!("negative artifact bytes {}", row.5)))?,
            created_at: row.6,
            metadata: parse_metadata_json(&row.7, "artifacts.metadata_json")?,
        })
    }

    pub fn list_artifacts(&self, kind: Option<&str>) -> Result<Vec<ArtifactRecord>, StoreError> {
        let guard = self.lock()?;
        let (sql, filter) = match kind {
            Some(k) => (
                "SELECT artifact_id, kind, path, media_type, sha256, bytes, created_at, metadata_json
                 FROM artifacts WHERE kind = ?1 ORDER BY created_at, artifact_id",
                Some(k),
            ),
            None => (
                "SELECT artifact_id, kind, path, media_type, sha256, bytes, created_at, metadata_json
                 FROM artifacts ORDER BY created_at, artifact_id",
                None,
            ),
        };
        let mut stmt = guard.prepare(sql)?;
        let map_row = |row: &rusqlite::Row<'_>| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, String>(7)?,
            ))
        };
        let rows: Vec<_> = match filter {
            Some(k) => stmt
                .query_map(params![k], map_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?,
            None => stmt
                .query_map([], map_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?,
        };
        let mut out = Vec::new();
        for row in rows {
            out.push(ArtifactRecord {
                artifact_id: row.0,
                kind: row.1,
                path: row.2,
                media_type: row.3,
                sha256: row.4,
                bytes: u64::try_from(row.5).map_err(|_| {
                    StoreError::Corrupt(format!("negative artifact bytes {}", row.5))
                })?,
                created_at: row.6,
                metadata: parse_metadata_json(&row.7, "artifacts.metadata_json")?,
            });
        }
        Ok(out)
    }

    pub fn create_utterance(&self, req: NewUtterance) -> Result<UtteranceRecord, StoreError> {
        validate_id("utterance", &req.utterance_id)?;
        validate_id("session", &req.session_id)?;
        let status = req.status.unwrap_or(UtteranceStatus::Captured);
        let now = now_rfc3339();
        let finalized_at = if status == UtteranceStatus::Draft {
            None
        } else {
            Some(now.clone())
        };
        let metadata_json = serde_json::to_string(&Value::Object(req.metadata.clone()))?;
        {
            let guard = self.lock()?;
            let session_exists: i64 = guard.query_row(
                "SELECT COUNT(*) FROM sessions WHERE session_id = ?1",
                params![req.session_id],
                |row| row.get(0),
            )?;
            if session_exists == 0 {
                return Err(StoreError::NotFound(format!(
                    "session {} not found",
                    req.session_id
                )));
            }
            let exists: i64 = guard.query_row(
                "SELECT COUNT(*) FROM utterances WHERE utterance_id = ?1",
                params![req.utterance_id],
                |row| row.get(0),
            )?;
            if exists > 0 {
                return Err(StoreError::AlreadyExists(format!(
                    "utterance {} already exists",
                    req.utterance_id
                )));
            }
            guard.execute(
                "INSERT INTO utterances (
                    utterance_id, session_id, surface_id, created_at, finalized_at,
                    duration_ms, sample_rate, channels, audio_path, audio_sha256, audio_bytes,
                    quick_asr_revision_id, selected_revision_id, status, metadata_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, NULL, NULL, ?12, ?13)",
                params![
                    req.utterance_id,
                    req.session_id,
                    req.surface_id,
                    now,
                    finalized_at,
                    req.duration_ms,
                    req.sample_rate,
                    req.channels,
                    req.audio_path,
                    req.audio_sha256,
                    req.audio_bytes.map(|v| v as i64),
                    status.as_str(),
                    metadata_json,
                ],
            )?;
        }
        let event_type = if status == UtteranceStatus::Draft {
            "utterance.draft"
        } else {
            "utterance.captured"
        };
        self.append_session_event(
            &req.session_id,
            event_type,
            serde_json::json!({
                "utterance_id": req.utterance_id,
                "session_id": req.session_id,
                "surface_id": req.surface_id,
                "audio_path": req.audio_path,
                "audio_sha256": req.audio_sha256,
                "audio_bytes": req.audio_bytes,
                "duration_ms": req.duration_ms,
                "sample_rate": req.sample_rate,
                "channels": req.channels,
                "status": status.as_str(),
            }),
        )?;
        self.get_utterance(&req.utterance_id)
    }

    /// Finalize a draft utterance with stored audio artifact geometry/sha/bytes.
    pub fn finalize_utterance(
        &self,
        utterance_id: &str,
        audio: &StoredAudio,
        duration_ms: Option<u32>,
        sample_rate: Option<u32>,
        channels: Option<u16>,
    ) -> Result<UtteranceRecord, StoreError> {
        let utterance = self.get_utterance(utterance_id)?;
        if utterance.status != UtteranceStatus::Draft {
            return Err(StoreError::InvalidState(format!(
                "utterance {utterance_id} is {:?}, expected draft",
                utterance.status
            )));
        }
        let now = now_rfc3339();
        {
            let guard = self.lock()?;
            let tx = guard.unchecked_transaction()?;
            tx.execute(
                "UPDATE utterances SET audio_path = ?1, audio_sha256 = ?2, audio_bytes = ?3,
                    duration_ms = ?4, sample_rate = ?5, channels = ?6, status = 'captured', finalized_at = ?7
                 WHERE utterance_id = ?8",
                params![
                    audio.path,
                    audio.sha256,
                    audio.bytes as i64,
                    duration_ms,
                    sample_rate,
                    channels,
                    now,
                    utterance_id,
                ],
            )?;
            tx.commit()?;
        }
        self.append_session_event(
            &utterance.session_id,
            "utterance.captured",
            serde_json::json!({
                "utterance_id": utterance_id,
                "session_id": utterance.session_id,
                "surface_id": utterance.surface_id,
                "audio_path": audio.path,
                "audio_sha256": audio.sha256,
                "audio_bytes": audio.bytes,
                "duration_ms": duration_ms,
                "sample_rate": sample_rate,
                "channels": channels,
                "status": "captured",
            }),
        )?;
        self.get_utterance(utterance_id)
    }

    pub fn get_utterance(&self, utterance_id: &str) -> Result<UtteranceRecord, StoreError> {
        validate_id("utterance", utterance_id)?;
        let guard = self.lock()?;
        let raw = guard
            .query_row(
                &format!("SELECT {UTTERANCE_COLS} FROM utterances WHERE utterance_id = ?1"),
                params![utterance_id],
                raw_utterance,
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("utterance {utterance_id} not found")))?;
        utterance_from_raw(raw)
    }

    pub fn list_utterances(&self, session_id: &str) -> Result<Vec<UtteranceRecord>, StoreError> {
        validate_id("session", session_id)?;
        let guard = self.lock()?;
        let mut stmt = guard.prepare(&format!(
            "SELECT {UTTERANCE_COLS} FROM utterances WHERE session_id = ?1 ORDER BY created_at, utterance_id"
        ))?;
        let rows = stmt.query_map(params![session_id], raw_utterance)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(utterance_from_raw(row?)?);
        }
        Ok(out)
    }

    pub fn set_utterance_status(
        &self,
        utterance_id: &str,
        status: UtteranceStatus,
    ) -> Result<UtteranceRecord, StoreError> {
        let utterance = self.get_utterance(utterance_id)?;
        {
            let guard = self.lock()?;
            guard.execute(
                "UPDATE utterances SET status = ?1 WHERE utterance_id = ?2",
                params![status.as_str(), utterance_id],
            )?;
        }
        self.append_session_event(
            &utterance.session_id,
            "utterance.status",
            serde_json::json!({
                "utterance_id": utterance_id,
                "status": status.as_str(),
            }),
        )?;
        self.get_utterance(utterance_id)
    }

    pub fn add_transcript_revision(
        &self,
        req: NewTranscriptRevision,
    ) -> Result<TranscriptRevision, StoreError> {
        let utterance = self.get_utterance(&req.utterance_id)?;
        let revision_id = Uuid::new_v4().to_string();
        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(&Value::Object(req.metadata.clone()))?;
        let select = {
            let guard = self.lock()?;
            let tx = guard.unchecked_transaction()?;
            let current_selected: Option<String> = tx.query_row(
                "SELECT selected_revision_id FROM utterances WHERE utterance_id = ?1",
                params![req.utterance_id],
                |row| row.get(0),
            )?;
            let select = current_selected.is_none();
            tx.execute(
                "INSERT INTO transcript_revisions (
                    revision_id, utterance_id, kind, text, source_model, source_ref, created_at, metadata_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    revision_id,
                    req.utterance_id,
                    req.kind.as_str(),
                    req.text,
                    req.source_model,
                    req.source_ref,
                    now,
                    metadata_json,
                ],
            )?;
            if req.kind == TranscriptRevisionKind::QuickAsr {
                tx.execute(
                    "UPDATE utterances SET quick_asr_revision_id = ?1 WHERE utterance_id = ?2",
                    params![revision_id, req.utterance_id],
                )?;
            }
            if select {
                tx.execute(
                    "UPDATE utterances SET selected_revision_id = ?1, status = 'ready' WHERE utterance_id = ?2",
                    params![revision_id, req.utterance_id],
                )?;
                tx.execute(
                    "UPDATE utterances SET status = 'ready' WHERE utterance_id = ?1 AND status != 'aborted' AND status != 'failed' AND status != 'interrupted'",
                    params![req.utterance_id],
                )?;
            }
            tx.commit()?;
            select
        };
        self.append_session_event(
            &utterance.session_id,
            "transcript.revised",
            serde_json::json!({
                "utterance_id": req.utterance_id,
                "revision_id": revision_id,
                "kind": req.kind.as_str(),
                "selected": select,
                "source_model": req.source_model,
                "source_ref": req.source_ref,
            }),
        )?;
        self.get_transcript_revision(&revision_id)
    }

    pub fn get_transcript_revision(
        &self,
        revision_id: &str,
    ) -> Result<TranscriptRevision, StoreError> {
        let guard = self.lock()?;
        let row = guard
            .query_row(
                "SELECT revision_id, utterance_id, kind, text, source_model, source_ref, created_at, metadata_json
                 FROM transcript_revisions WHERE revision_id = ?1",
                params![revision_id],
                revision_from_row,
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("transcript revision {revision_id} not found")))?;
        revision_from_tuple(row)
    }

    pub fn list_transcript_revisions(
        &self,
        utterance_id: &str,
    ) -> Result<Vec<TranscriptRevision>, StoreError> {
        validate_id("utterance", utterance_id)?;
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT revision_id, utterance_id, kind, text, source_model, source_ref, created_at, metadata_json
             FROM transcript_revisions WHERE utterance_id = ?1 ORDER BY created_at, rowid",
        )?;
        let rows = stmt.query_map(params![utterance_id], revision_from_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(revision_from_tuple(row?)?);
        }
        Ok(out)
    }

    pub fn select_transcript_revision(
        &self,
        utterance_id: &str,
        revision_id: &str,
    ) -> Result<SelectRevisionResult, StoreError> {
        let utterance = self.get_utterance(utterance_id)?;
        let revision = self.get_transcript_revision(revision_id)?;
        if revision.utterance_id != utterance_id {
            return Err(StoreError::InvalidInput(format!(
                "transcript revision {revision_id} does not belong to utterance {utterance_id}"
            )));
        }
        let context_dirty = self
            .read_history(&utterance.session_id)?
            .iter()
            .any(|record| record.utterance_id() == Some(utterance_id));
        {
            let guard = self.lock()?;
            guard.execute(
                "UPDATE utterances SET selected_revision_id = ?1 WHERE utterance_id = ?2",
                params![revision_id, utterance_id],
            )?;
        }
        self.append_session_event(
            &utterance.session_id,
            "transcript.revised",
            serde_json::json!({
                "utterance_id": utterance_id,
                "revision_id": revision_id,
                "kind": revision.kind.as_str(),
                "selected": true,
                "context_dirty": context_dirty,
            }),
        )?;
        Ok(SelectRevisionResult {
            revision,
            context_dirty,
        })
    }
}

/// Expose the history-text files helper for tests/CLI without duplication.
pub fn read_history_bytes(store: &PersonaStore, session_id: &str) -> Result<Vec<u8>, StoreError> {
    let session = store.get_session(session_id)?;
    files::read_file_bytes(&store.resolve_path(&session.history_path))
}
