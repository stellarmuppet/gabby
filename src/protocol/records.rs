// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Versioned JSONL record schemas (`v: 1`) for canonical session history and
//! the append-only session event log.
//!
//! Canonical `history.jsonl` contains only committed turn records, barge-in
//! half-turns, or a single compaction context blob — never ephemeral
//! instructions, reasoning, tool scratch, or control markup. Free text is
//! opaque typed string data; control outcomes are typed enum variants.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

pub const HISTORY_SCHEMA_VERSION: u32 = 1;
pub const SESSION_LOG_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum RecordError {
    #[error("unsupported record schema version {found} (expected {expected})")]
    UnsupportedVersion { found: u32, expected: u32 },
    #[error("invalid record: {0}")]
    Invalid(String),
    #[error("invalid timestamp {value:?}: not RFC3339")]
    InvalidTimestamp { value: String },
}

fn check_version(found: u32, expected: u32) -> Result<(), RecordError> {
    if found != expected {
        return Err(RecordError::UnsupportedVersion { found, expected });
    }
    Ok(())
}

fn check_timestamp(value: &str) -> Result<(), RecordError> {
    OffsetDateTime::parse(value, &Rfc3339)
        .map(|_| ())
        .map_err(|_| RecordError::InvalidTimestamp {
            value: value.to_string(),
        })
}

/// Typed assistant outcome stored in a committed turn history record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AssistantHistory {
    Speak {
        text: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        close_audio: bool,
    },
    Silence {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        close_audio: bool,
    },
}

/// One line of canonical `history.jsonl` / immutable history snapshots.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HistoryRecord {
    Turn {
        v: u32,
        turn_id: String,
        created_at: String,
        user_text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        utterance_id: Option<String>,
        assistant: AssistantHistory,
        #[serde(default, skip_serializing_if = "Map::is_empty")]
        metadata: Map<String, Value>,
    },
    BargeIn {
        v: u32,
        created_at: String,
        user_text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        utterance_id: Option<String>,
        #[serde(default, skip_serializing_if = "Map::is_empty")]
        metadata: Map<String, Value>,
    },
    Compaction {
        v: u32,
        created_at: String,
        summary_text: String,
        #[serde(default, skip_serializing_if = "Map::is_empty")]
        metadata: Map<String, Value>,
    },
}

impl HistoryRecord {
    fn now() -> String {
        crate::config::now_rfc3339()
    }

    pub fn turn(
        turn_id: impl Into<String>,
        user_text: impl Into<String>,
        utterance_id: Option<String>,
        assistant: AssistantHistory,
        metadata: Map<String, Value>,
    ) -> Self {
        HistoryRecord::Turn {
            v: HISTORY_SCHEMA_VERSION,
            turn_id: turn_id.into(),
            created_at: Self::now(),
            user_text: user_text.into(),
            utterance_id,
            assistant,
            metadata,
        }
    }

    pub fn barge_in(
        user_text: impl Into<String>,
        utterance_id: Option<String>,
        metadata: Map<String, Value>,
    ) -> Self {
        HistoryRecord::BargeIn {
            v: HISTORY_SCHEMA_VERSION,
            created_at: Self::now(),
            user_text: user_text.into(),
            utterance_id,
            metadata,
        }
    }

    pub fn compaction(
        summary_text: impl Into<String>,
        metadata: Map<String, Value>,
    ) -> Self {
        HistoryRecord::Compaction {
            v: HISTORY_SCHEMA_VERSION,
            created_at: Self::now(),
            summary_text: summary_text.into(),
            metadata,
        }
    }

    pub fn schema_version(&self) -> u32 {
        match self {
            HistoryRecord::Turn { v, .. }
            | HistoryRecord::BargeIn { v, .. }
            | HistoryRecord::Compaction { v, .. } => *v,
        }
    }

    pub fn utterance_id(&self) -> Option<&str> {
        match self {
            HistoryRecord::Turn { utterance_id, .. } | HistoryRecord::BargeIn { utterance_id, .. } => {
                utterance_id.as_deref()
            }
            HistoryRecord::Compaction { .. } => None,
        }
    }

    pub fn created_at(&self) -> &str {
        match self {
            HistoryRecord::Turn { created_at, .. }
            | HistoryRecord::BargeIn { created_at, .. }
            | HistoryRecord::Compaction { created_at, .. } => created_at,
        }
    }

    pub fn validate(&self) -> Result<(), RecordError> {
        check_version(self.schema_version(), HISTORY_SCHEMA_VERSION)?;
        check_timestamp(self.created_at())?;
        match self {
            HistoryRecord::Turn { turn_id, .. } => {
                if turn_id.trim().is_empty() {
                    return Err(RecordError::Invalid("turn_id must not be empty".to_string()));
                }
            }
            HistoryRecord::BargeIn { .. } => {}
            HistoryRecord::Compaction { summary_text, .. } => {
                if summary_text.trim().is_empty() {
                    return Err(RecordError::Invalid(
                        "compaction summary_text must not be empty".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn kind(&self) -> &'static str {
        match self {
            HistoryRecord::Turn { .. } => "turn",
            HistoryRecord::BargeIn { .. } => "barge_in",
            HistoryRecord::Compaction { .. } => "compaction",
        }
    }
}

/// One line of a session's append-only `log.jsonl` event ledger.
/// Envelope (design §7): `{v:1, event_id, session_id, rev, time, type, data}`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionEvent {
    pub v: u32,
    pub event_id: String,
    pub session_id: String,
    pub rev: u64,
    pub time: String,
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(default)]
    pub data: Value,
}

impl SessionEvent {
    pub fn new(
        session_id: impl Into<String>,
        rev: u64,
        event_type: impl Into<String>,
        data: Value,
    ) -> Self {
        Self {
            v: SESSION_LOG_SCHEMA_VERSION,
            event_id: uuid::Uuid::new_v4().to_string(),
            session_id: session_id.into(),
            rev,
            time: crate::config::now_rfc3339(),
            event_type: event_type.into(),
            data,
        }
    }

    pub fn validate(&self) -> Result<(), RecordError> {
        check_version(self.v, SESSION_LOG_SCHEMA_VERSION)?;
        check_timestamp(&self.time)?;
        if self.event_id.trim().is_empty() {
            return Err(RecordError::Invalid("event_id must not be empty".to_string()));
        }
        if self.session_id.trim().is_empty() {
            return Err(RecordError::Invalid("session_id must not be empty".to_string()));
        }
        if self.rev == 0 {
            return Err(RecordError::Invalid("session event rev must be >= 1".to_string()));
        }
        if self.event_type.trim().is_empty() {
            return Err(RecordError::Invalid("session event type must not be empty".to_string()));
        }
        Ok(())
    }
}
