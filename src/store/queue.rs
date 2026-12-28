// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Durable session queue, turn records, tool state, and typed feedback cue
//! catalog (M1 schema/store plumbing; state machines/actors arrive later).

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::config::now_rfc3339;
use crate::store::{
    PersonaStore, StoreError, merge_metadata, parse_metadata_json, validate_id,
};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecoveryReport {
    pub interrupted_turns: Vec<String>,
    pub interrupted_utterances: Vec<String>,
    pub requeued_entries: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QueueState {
    Queued,
    Active,
    Done,
    Cancelled,
    Coalesced,
}

impl QueueState {
    pub fn as_str(&self) -> &'static str {
        match self {
            QueueState::Queued => "queued",
            QueueState::Active => "active",
            QueueState::Done => "done",
            QueueState::Cancelled => "cancelled",
            QueueState::Coalesced => "coalesced",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "queued" => Ok(QueueState::Queued),
            "active" => Ok(QueueState::Active),
            "done" => Ok(QueueState::Done),
            "cancelled" => Ok(QueueState::Cancelled),
            "coalesced" => Ok(QueueState::Coalesced),
            other => Err(StoreError::Corrupt(format!(
                "invalid queue state {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionQueueEntry {
    pub entry_id: String,
    pub session_id: String,
    pub utterance_id: String,
    pub kind: String,
    pub state: QueueState,
    pub position: i64,
    pub coalesce_group: Option<String>,
    pub cancel_group: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EnqueueRequest {
    pub session_id: String,
    pub utterance_id: String,
    pub kind: String,
    pub coalesce_group: Option<String>,
    pub cancel_group: Option<String>,
    pub metadata: Map<String, Value>,
}

impl EnqueueRequest {
    pub fn new(
        session_id: impl Into<String>,
        utterance_id: impl Into<String>,
        kind: impl Into<String>,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            utterance_id: utterance_id.into(),
            kind: kind.into(),
            coalesce_group: None,
            cancel_group: None,
            metadata: Default::default(),
        }
    }
}

const QUEUE_COLS: &str = "entry_id, session_id, utterance_id, kind, state, position, coalesce_group, cancel_group, created_at, updated_at, metadata_json";

struct RawQueue {
    entry_id: String,
    session_id: String,
    utterance_id: String,
    kind: String,
    state: String,
    position: i64,
    coalesce_group: Option<String>,
    cancel_group: Option<String>,
    created_at: String,
    updated_at: String,
    metadata_json: String,
}

fn raw_queue(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawQueue> {
    Ok(RawQueue {
        entry_id: row.get(0)?,
        session_id: row.get(1)?,
        utterance_id: row.get(2)?,
        kind: row.get(3)?,
        state: row.get(4)?,
        position: row.get(5)?,
        coalesce_group: row.get(6)?,
        cancel_group: row.get(7)?,
        created_at: row.get(8)?,
        updated_at: row.get(9)?,
        metadata_json: row.get(10)?,
    })
}

fn queue_from_raw(raw: RawQueue) -> Result<SessionQueueEntry, StoreError> {
    Ok(SessionQueueEntry {
        entry_id: raw.entry_id,
        session_id: raw.session_id,
        utterance_id: raw.utterance_id,
        kind: raw.kind,
        state: QueueState::parse(&raw.state)?,
        position: raw.position,
        coalesce_group: raw.coalesce_group,
        cancel_group: raw.cancel_group,
        created_at: raw.created_at,
        updated_at: raw.updated_at,
        metadata: parse_metadata_json(&raw.metadata_json, "session_queue.metadata_json")?,
    })
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnOrigin {
    Utterance,
    Compaction,
    Heartbeat,
    Synthetic,
}

impl TurnOrigin {
    pub fn as_str(&self) -> &'static str {
        match self {
            TurnOrigin::Utterance => "utterance",
            TurnOrigin::Compaction => "compaction",
            TurnOrigin::Heartbeat => "heartbeat",
            TurnOrigin::Synthetic => "synthetic",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "utterance" => Ok(TurnOrigin::Utterance),
            "compaction" => Ok(TurnOrigin::Compaction),
            "heartbeat" => Ok(TurnOrigin::Heartbeat),
            "synthetic" => Ok(TurnOrigin::Synthetic),
            other => Err(StoreError::Corrupt(format!("invalid turn origin {other:?}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Running,
    Completed,
    Failed,
    Interrupted,
    Cancelled,
}

impl TurnStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TurnStatus::Running => "running",
            TurnStatus::Completed => "completed",
            TurnStatus::Failed => "failed",
            TurnStatus::Interrupted => "interrupted",
            TurnStatus::Cancelled => "cancelled",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "running" => Ok(TurnStatus::Running),
            "completed" => Ok(TurnStatus::Completed),
            "failed" => Ok(TurnStatus::Failed),
            "interrupted" => Ok(TurnStatus::Interrupted),
            "cancelled" => Ok(TurnStatus::Cancelled),
            other => Err(StoreError::Corrupt(format!("invalid turn status {other:?}"))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TurnRecord {
    pub turn_id: String,
    pub session_id: String,
    pub origin: TurnOrigin,
    pub status: TurnStatus,
    pub started_at: String,
    pub ended_at: Option<String>,
    pub utterance_id: Option<String>,
    pub final_response_rev: Option<String>,
    pub metadata: Map<String, Value>,
}

fn raw_turn(row: &rusqlite::Row<'_>) -> rusqlite::Result<(
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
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
        row.get(8)?,
    ))
}

fn turn_from_tuple(
    row: (
        String,
        String,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        String,
    ),
) -> Result<TurnRecord, StoreError> {
    Ok(TurnRecord {
        turn_id: row.0,
        session_id: row.1,
        origin: TurnOrigin::parse(&row.2)?,
        status: TurnStatus::parse(&row.3)?,
        started_at: row.4,
        ended_at: row.5,
        utterance_id: row.6,
        final_response_rev: row.7,
        metadata: parse_metadata_json(&row.8, "turn_records.metadata_json")?,
    })
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FeedbackChannels {
    Spoken,
    Displayed,
    Both,
}

impl FeedbackChannels {
    pub fn as_str(&self) -> &'static str {
        match self {
            FeedbackChannels::Spoken => "spoken",
            FeedbackChannels::Displayed => "displayed",
            FeedbackChannels::Both => "both",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "spoken" => Ok(FeedbackChannels::Spoken),
            "displayed" => Ok(FeedbackChannels::Displayed),
            "both" => Ok(FeedbackChannels::Both),
            other => Err(StoreError::Corrupt(format!(
                "invalid feedback channels {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FeedbackCue {
    pub cue_id: String,
    pub spoken_text: Option<String>,
    pub display_text: Option<String>,
    pub channels: FeedbackChannels,
    pub voice: Option<Value>,
    pub earcon_id: Option<String>,
    pub updated_at: String,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FeedbackCueInput {
    pub cue_id: String,
    pub spoken_text: Option<String>,
    pub display_text: Option<String>,
    pub channels: FeedbackChannels,
    pub voice: Option<Value>,
    pub earcon_id: Option<String>,
    pub metadata: Map<String, Value>,
}

impl PersonaStore {
    pub fn enqueue_utterance(
        &self,
        req: EnqueueRequest,
    ) -> Result<SessionQueueEntry, StoreError> {
        validate_id("session", &req.session_id)?;
        validate_id("utterance", &req.utterance_id)?;
        if req.kind.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "queue entry kind must not be empty".to_string(),
            ));
        }
        let utterance = self.get_utterance(&req.utterance_id)?;
        if utterance.session_id != req.session_id {
            return Err(StoreError::InvalidInput(format!(
                "utterance {} belongs to session {}, not {}",
                req.utterance_id, utterance.session_id, req.session_id
            )));
        }
        let entry_id = Uuid::new_v4().to_string();
        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(&Value::Object(req.metadata.clone()))?;
        let position: i64 = {
            let guard = self.lock()?;
            let tx = guard.unchecked_transaction()?;
            let next_pos: i64 = tx.query_row(
                "SELECT COALESCE(MAX(position), 0) + 1 FROM session_queue WHERE session_id = ?1",
                params![req.session_id],
                |row| row.get(0),
            )?;
            tx.execute(
                "INSERT INTO session_queue (
                    entry_id, session_id, utterance_id, kind, state, position,
                    coalesce_group, cancel_group, created_at, updated_at, metadata_json
                ) VALUES (?1, ?2, ?3, ?4, 'queued', ?5, ?6, ?7, ?8, ?8, ?9)",
                params![
                    entry_id,
                    req.session_id,
                    req.utterance_id,
                    req.kind,
                    next_pos,
                    req.coalesce_group,
                    req.cancel_group,
                    now,
                    metadata_json,
                ],
            )?;
            tx.commit()?;
            next_pos
        };
        self.append_session_event(
            &req.session_id,
            "utterance.queued",
            serde_json::json!({
                "entry_id": entry_id,
                "utterance_id": req.utterance_id,
                "kind": req.kind,
                "position": position,
                "coalesce_group": req.coalesce_group,
                "cancel_group": req.cancel_group,
            }),
        )?;
        self.get_queue_entry(&entry_id)
    }

    pub fn get_queue_entry(&self, entry_id: &str) -> Result<SessionQueueEntry, StoreError> {
        let guard = self.lock()?;
        let raw = guard
            .query_row(
                &format!("SELECT {QUEUE_COLS} FROM session_queue WHERE entry_id = ?1"),
                params![entry_id],
                raw_queue,
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("queue entry {entry_id} not found")))?;
        queue_from_raw(raw)
    }

    pub fn list_queue(&self, session_id: &str) -> Result<Vec<SessionQueueEntry>, StoreError> {
        validate_id("session", session_id)?;
        let guard = self.lock()?;
        let mut stmt = guard.prepare(&format!(
            "SELECT {QUEUE_COLS} FROM session_queue WHERE session_id = ?1 ORDER BY position ASC, entry_id ASC"
        ))?;
        let rows = stmt.query_map(params![session_id], raw_queue)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(queue_from_raw(row?)?);
        }
        Ok(out)
    }

    pub fn activate_next_queued(
        &self,
        session_id: &str,
    ) -> Result<Option<SessionQueueEntry>, StoreError> {
        validate_id("session", session_id)?;
        let now = now_rfc3339();
        let selected: Option<(String, String, i64)> = {
            let guard = self.lock()?;
            let tx = guard.unchecked_transaction()?;
            let next = tx
                .query_row(
                    "SELECT entry_id, utterance_id, position FROM session_queue
                     WHERE session_id = ?1 AND state = 'queued'
                     ORDER BY position ASC, entry_id ASC LIMIT 1",
                    params![session_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            if let Some((entry_id, _, _)) = &next {
                tx.execute(
                    "UPDATE session_queue SET state = 'active', updated_at = ?1 WHERE entry_id = ?2 AND state = 'queued'",
                    params![now, entry_id],
                )?;
            }
            tx.commit()?;
            next
        };
        let Some((entry_id, utterance_id, position)) = selected else {
            return Ok(None);
        };
        self.append_session_event(
            session_id,
            "utterance.dequeued",
            serde_json::json!({
                "entry_id": entry_id,
                "utterance_id": utterance_id,
                "position": position,
            }),
        )?;
        Ok(Some(self.get_queue_entry(&entry_id)?))
    }

    pub fn complete_queue_entry(&self, entry_id: &str) -> Result<SessionQueueEntry, StoreError> {
        let entry = self.get_queue_entry(entry_id)?;
        if entry.state != QueueState::Active {
            return Err(StoreError::InvalidState(format!(
                "queue entry {entry_id} is {:?}, expected active",
                entry.state
            )));
        }
        let now = now_rfc3339();
        {
            let guard = self.lock()?;
            guard.execute(
                "UPDATE session_queue SET state = 'done', updated_at = ?1 WHERE entry_id = ?2",
                params![now, entry_id],
            )?;
        }
        self.append_session_event(
            &entry.session_id,
            "utterance.completed",
            serde_json::json!({
                "entry_id": entry.entry_id,
                "utterance_id": entry.utterance_id,
            }),
        )?;
        self.get_queue_entry(entry_id)
    }

    pub fn cancel_queue_entry(
        &self,
        entry_id: &str,
        reason: Option<&str>,
    ) -> Result<SessionQueueEntry, StoreError> {
        let entry = self.get_queue_entry(entry_id)?;
        if !matches!(entry.state, QueueState::Queued | QueueState::Active) {
            return Err(StoreError::InvalidState(format!(
                "queue entry {entry_id} is {:?} and cannot be cancelled",
                entry.state
            )));
        }
        let now = now_rfc3339();
        let metadata_json = merge_metadata(
            &serde_json::to_string(&entry.metadata)?,
            &{
                let mut m = Map::new();
                m.insert(
                    "cancel_reason".to_string(),
                    reason.map(|r| Value::String(r.to_string())).unwrap_or(Value::Null),
                );
                m
            },
        )?;
        {
            let guard = self.lock()?;
            guard.execute(
                "UPDATE session_queue SET state = 'cancelled', updated_at = ?1, metadata_json = ?2 WHERE entry_id = ?3",
                params![now, metadata_json, entry_id],
            )?;
        }
        self.append_session_event(
            &entry.session_id,
            "utterance.cancelled",
            serde_json::json!({
                "entry_id": entry.entry_id,
                "utterance_id": entry.utterance_id,
                "reason": reason,
            }),
        )?;
        self.get_queue_entry(entry_id)
    }

    pub fn cancel_queue_group(
        &self,
        session_id: &str,
        cancel_group: &str,
        reason: Option<&str>,
    ) -> Result<Vec<SessionQueueEntry>, StoreError> {
        validate_id("session", session_id)?;
        let entries = self.list_queue(session_id)?;
        let targets: Vec<SessionQueueEntry> = entries
            .into_iter()
            .filter(|e| e.state == QueueState::Queued && e.cancel_group.as_deref() == Some(cancel_group))
            .collect();
        let now = now_rfc3339();
        let mut updated = Vec::new();
        for entry in targets {
            let metadata_json = merge_metadata(
                &serde_json::to_string(&entry.metadata)?,
                &{
                    let mut m = Map::new();
                    m.insert(
                        "cancel_reason".to_string(),
                        reason.map(|r| Value::String(r.to_string())).unwrap_or(Value::Null),
                    );
                    m
                },
            )?;
            {
                let guard = self.lock()?;
                guard.execute(
                    "UPDATE session_queue SET state = 'cancelled', updated_at = ?1, metadata_json = ?2 WHERE entry_id = ?3 AND state = 'queued'",
                    params![now, metadata_json, entry.entry_id],
                )?;
            }
            self.append_session_event(
                session_id,
                "utterance.cancelled",
                serde_json::json!({
                    "entry_id": entry.entry_id,
                    "utterance_id": entry.utterance_id,
                    "cancel_group": cancel_group,
                    "reason": reason,
                }),
            )?;
            updated.push(self.get_queue_entry(&entry.entry_id)?);
        }
        Ok(updated)
    }

    pub fn coalesce_queue_group(
        &self,
        session_id: &str,
        coalesce_group: &str,
        reason: Option<&str>,
    ) -> Result<Vec<SessionQueueEntry>, StoreError> {
        validate_id("session", session_id)?;
        let entries = self.list_queue(session_id)?;
        let targets: Vec<SessionQueueEntry> = entries
            .into_iter()
            .filter(|e| e.state == QueueState::Queued && e.coalesce_group.as_deref() == Some(coalesce_group))
            .collect();
        if targets.len() <= 1 {
            return Ok(Vec::new());
        }
        let keep = targets[0].clone();
        let now = now_rfc3339();
        let mut coalesced = Vec::new();
        for entry in targets.into_iter().skip(1) {
            let metadata_json = merge_metadata(
                &serde_json::to_string(&entry.metadata)?,
                &{
                    let mut m = Map::new();
                    m.insert("coalesced_into".to_string(), Value::String(keep.entry_id.clone()));
                    m.insert(
                        "coalesce_reason".to_string(),
                        reason.map(|r| Value::String(r.to_string())).unwrap_or(Value::Null),
                    );
                    m
                },
            )?;
            {
                let guard = self.lock()?;
                guard.execute(
                    "UPDATE session_queue SET state = 'coalesced', updated_at = ?1, metadata_json = ?2 WHERE entry_id = ?3 AND state = 'queued'",
                    params![now, metadata_json, entry.entry_id],
                )?;
            }
            self.append_session_event(
                session_id,
                "utterance.coalesced",
                serde_json::json!({
                    "entry_id": entry.entry_id,
                    "utterance_id": entry.utterance_id,
                    "coalesced_into": keep.entry_id,
                    "coalesce_group": coalesce_group,
                    "reason": reason,
                }),
            )?;
            coalesced.push(self.get_queue_entry(&entry.entry_id)?);
        }
        Ok(coalesced)
    }

    pub fn start_turn(
        &self,
        session_id: &str,
        turn_id: &str,
        origin: TurnOrigin,
        utterance_id: Option<&str>,
        metadata: Map<String, Value>,
    ) -> Result<TurnRecord, StoreError> {
        validate_id("session", session_id)?;
        validate_id("turn", turn_id)?;
        if let Some(uid) = utterance_id {
            validate_id("utterance", uid)?;
        }
        let now = now_rfc3339();
        let metadata_json = serde_json::to_string(&Value::Object(metadata))?;
        {
            let guard = self.lock()?;
            let session_exists: i64 = guard.query_row(
                "SELECT COUNT(*) FROM sessions WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )?;
            if session_exists == 0 {
                return Err(StoreError::NotFound(format!(
                    "session {session_id} not found"
                )));
            }
            let exists: i64 = guard.query_row(
                "SELECT COUNT(*) FROM turn_records WHERE turn_id = ?1",
                params![turn_id],
                |row| row.get(0),
            )?;
            if exists > 0 {
                return Err(StoreError::AlreadyExists(format!(
                    "turn {turn_id} already exists"
                )));
            }
            guard.execute(
                "INSERT INTO turn_records (
                    turn_id, session_id, origin, status, started_at, ended_at,
                    utterance_id, final_response_rev, metadata_json
                ) VALUES (?1, ?2, ?3, 'running', ?4, NULL, ?5, NULL, ?6)",
                params![
                    turn_id,
                    session_id,
                    origin.as_str(),
                    now,
                    utterance_id,
                    metadata_json
                ],
            )?;
        }
        self.append_session_event(
            session_id,
            "turn.started",
            serde_json::json!({
                "turn_id": turn_id,
                "origin": origin.as_str(),
                "utterance_id": utterance_id,
            }),
        )?;
        self.get_turn_record(turn_id)
    }

    pub fn finish_turn(
        &self,
        turn_id: &str,
        status: TurnStatus,
        final_response_rev: Option<&str>,
        metadata: Map<String, Value>,
    ) -> Result<TurnRecord, StoreError> {
        if status == TurnStatus::Running {
            return Err(StoreError::InvalidInput(
                "finish_turn requires a terminal turn status".to_string(),
            ));
        }
        let turn = self.get_turn_record(turn_id)?;
        if turn.status != TurnStatus::Running {
            return Err(StoreError::InvalidState(format!(
                "turn {turn_id} is {:?}, expected running",
                turn.status
            )));
        }
        let now = now_rfc3339();
        let merged_metadata = merge_metadata(&serde_json::to_string(&turn.metadata)?, &metadata)?;
        let event_type = match status {
            TurnStatus::Completed => "turn.completed",
            TurnStatus::Failed => "turn.failed",
            TurnStatus::Interrupted => "turn.interrupted",
            TurnStatus::Cancelled => "turn.cancelled",
            TurnStatus::Running => unreachable!("checked above"),
        };
        {
            let guard = self.lock()?;
            guard.execute(
                "UPDATE turn_records SET status = ?1, ended_at = ?2, final_response_rev = ?3, metadata_json = ?4 WHERE turn_id = ?5",
                params![
                    status.as_str(),
                    now,
                    final_response_rev,
                    merged_metadata,
                    turn_id
                ],
            )?;
        }
        self.append_session_event(
            &turn.session_id,
            event_type,
            serde_json::json!({
                "turn_id": turn_id,
                "status": status.as_str(),
                "final_response_rev": final_response_rev,
            }),
        )?;
        self.get_turn_record(turn_id)
    }

    pub fn get_turn_record(&self, turn_id: &str) -> Result<TurnRecord, StoreError> {
        let guard = self.lock()?;
        let row = guard
            .query_row(
                "SELECT turn_id, session_id, origin, status, started_at, ended_at,
                        utterance_id, final_response_rev, metadata_json
                 FROM turn_records WHERE turn_id = ?1",
                params![turn_id],
                raw_turn,
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("turn {turn_id} not found")))?;
        turn_from_tuple(row)
    }

    pub fn list_turn_records(&self, session_id: &str) -> Result<Vec<TurnRecord>, StoreError> {
        validate_id("session", session_id)?;
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT turn_id, session_id, origin, status, started_at, ended_at,
                    utterance_id, final_response_rev, metadata_json
             FROM turn_records WHERE session_id = ?1 ORDER BY started_at, turn_id",
        )?;
        let rows = stmt.query_map(params![session_id], raw_turn)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(turn_from_tuple(row?)?);
        }
        Ok(out)
    }

    pub fn set_tool_state(
        &self,
        tool_name: &str,
        key: &str,
        value: &Value,
    ) -> Result<(), StoreError> {
        if tool_name.trim().is_empty() || key.is_empty() {
            return Err(StoreError::InvalidInput(
                "tool_name and key must not be empty".to_string(),
            ));
        }
        let now = now_rfc3339();
        let value_json = serde_json::to_string(value)?;
        let guard = self.lock()?;
        guard.execute(
            "INSERT INTO tool_state (tool_name, key, value_json, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(tool_name, key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
            params![tool_name, key, value_json, now],
        )?;
        Ok(())
    }

    pub fn get_tool_state(
        &self,
        tool_name: &str,
        key: &str,
    ) -> Result<Option<Value>, StoreError> {
        let guard = self.lock()?;
        let raw: Option<String> = guard
            .query_row(
                "SELECT value_json FROM tool_state WHERE tool_name = ?1 AND key = ?2",
                params![tool_name, key],
                |row| row.get(0),
            )
            .optional()?;
        match raw {
            Some(text) => Ok(Some(
                serde_json::from_str(&text)
                    .map_err(|e| StoreError::Corrupt(format!("tool_state.value_json: {e}")))?,
            )),
            None => Ok(None),
        }
    }

    pub fn list_tool_state(
        &self,
        tool_name: &str,
    ) -> Result<Vec<(String, Value)>, StoreError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT key, value_json FROM tool_state WHERE tool_name = ?1 ORDER BY key",
        )?;
        let rows = stmt.query_map(params![tool_name], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (key, text) = row?;
            let value = serde_json::from_str(&text)
                .map_err(|e| StoreError::Corrupt(format!("tool_state.value_json: {e}")))?;
            out.push((key, value));
        }
        Ok(out)
    }

    pub fn delete_tool_state(&self, tool_name: &str, key: &str) -> Result<bool, StoreError> {
        let guard = self.lock()?;
        let deleted = guard.execute(
            "DELETE FROM tool_state WHERE tool_name = ?1 AND key = ?2",
            params![tool_name, key],
        )?;
        Ok(deleted > 0)
    }

    pub fn set_feedback_cue(&self, cue: FeedbackCueInput) -> Result<FeedbackCue, StoreError> {
        validate_id("feedback", &cue.cue_id)?;
        if cue.spoken_text.is_none() && cue.display_text.is_none() && cue.earcon_id.is_none() {
            return Err(StoreError::InvalidInput(
                "feedback cue must define spoken_text, display_text, or earcon_id".to_string(),
            ));
        }
        let now = now_rfc3339();
        let voice_json = match &cue.voice {
            Some(v) => Some(serde_json::to_string(v)?),
            None => None,
        };
        let metadata_json = serde_json::to_string(&Value::Object(cue.metadata.clone()))?;
        {
            let guard = self.lock()?;
            guard.execute(
                "INSERT INTO feedback_cues (
                    cue_id, spoken_text, display_text, channels, voice_json, earcon_id, updated_at, metadata_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ON CONFLICT(cue_id) DO UPDATE SET
                    spoken_text = excluded.spoken_text,
                    display_text = excluded.display_text,
                    channels = excluded.channels,
                    voice_json = excluded.voice_json,
                    earcon_id = excluded.earcon_id,
                    updated_at = excluded.updated_at,
                    metadata_json = excluded.metadata_json",
                params![
                    cue.cue_id,
                    cue.spoken_text,
                    cue.display_text,
                    cue.channels.as_str(),
                    voice_json,
                    cue.earcon_id,
                    now,
                    metadata_json,
                ],
            )?;
        }
        self.get_feedback_cue(&cue.cue_id)
    }

    pub fn get_feedback_cue(&self, cue_id: &str) -> Result<FeedbackCue, StoreError> {
        let guard = self.lock()?;
        let row = guard
            .query_row(
                "SELECT cue_id, spoken_text, display_text, channels, voice_json, earcon_id, updated_at, metadata_json
                 FROM feedback_cues WHERE cue_id = ?1",
                params![cue_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, Option<String>>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(format!("feedback cue {cue_id} not found")))?;
        let voice = match row.4 {
            Some(text) => Some(
                serde_json::from_str(&text)
                    .map_err(|e| StoreError::Corrupt(format!("feedback_cues.voice_json: {e}")))?,
            ),
            None => None,
        };
        Ok(FeedbackCue {
            cue_id: row.0,
            spoken_text: row.1,
            display_text: row.2,
            channels: FeedbackChannels::parse(&row.3)?,
            voice,
            earcon_id: row.5,
            updated_at: row.6,
            metadata: parse_metadata_json(&row.7, "feedback_cues.metadata_json")?,
        })
    }

    pub fn list_feedback_cues(&self) -> Result<Vec<FeedbackCue>, StoreError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT cue_id, spoken_text, display_text, channels, voice_json, earcon_id, updated_at, metadata_json
             FROM feedback_cues ORDER BY cue_id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, String>(7)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let row = row?;
            let voice = match row.4 {
                Some(text) => Some(serde_json::from_str(&text).map_err(|e| {
                    StoreError::Corrupt(format!("feedback_cues.voice_json: {e}"))
                })?),
                None => None,
            };
            out.push(FeedbackCue {
                cue_id: row.0,
                spoken_text: row.1,
                display_text: row.2,
                channels: FeedbackChannels::parse(&row.3)?,
                voice,
                earcon_id: row.5,
                updated_at: row.6,
                metadata: parse_metadata_json(&row.7, "feedback_cues.metadata_json")?,
            });
        }
        Ok(out)
    }

    pub fn delete_feedback_cue(&self, cue_id: &str) -> Result<bool, StoreError> {
        let guard = self.lock()?;
        let deleted = guard.execute(
            "DELETE FROM feedback_cues WHERE cue_id = ?1",
            params![cue_id],
        )?;
        Ok(deleted > 0)
    }
}
