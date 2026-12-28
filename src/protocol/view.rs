// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! SessionView snapshot types exposed to user agents (design §7).

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::protocol::records::SessionEvent;
use crate::store::{
    SeedKind, SessionKind, SessionQueueEntry, SurfaceRecord, TranscriptRevision, UtteranceRecord,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CaptureView {
    pub utterance_id: String,
    pub surface_id: String,
    pub session_id: String,
    pub sample_rate: u32,
    pub channels: u16,
    pub bytes: u64,
    pub started_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UtteranceView {
    pub utterance: UtteranceRecord,
    pub revisions: Vec<TranscriptRevision>,
    pub selected_text: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionView {
    pub persona_id: String,
    pub session_id: String,
    pub display_name: String,
    pub kind: SessionKind,
    pub parent_session_id: Option<String>,
    pub seed_kind: SeedKind,
    pub schema_version: u32,
    pub rev: u64,
    pub context_rev: u64,
    pub active_turn: Option<Value>,
    pub active_capture: Option<CaptureView>,
    pub compaction: Option<Value>,
    pub queue: Vec<SessionQueueEntry>,
    pub bindings: Vec<SurfaceRecord>,
    pub recent_utterances: Vec<UtteranceView>,
    pub last_events: Vec<SessionEvent>,
    pub loom_checkpoint: Option<String>,
    pub last_context_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_switch: Option<String>,
    #[serde(default)]
    pub metadata: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_barge_in: Option<Value>,
}
