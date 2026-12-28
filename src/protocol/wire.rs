// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Typed public user-agent protocol messages (v1). Free text fields are
//! opaque string data; control is represented by typed commands/results and
//! typed events — free text is never parsed for control.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::protocol::records::SessionEvent;
use crate::protocol::view::SessionView;

pub const PROTOCOL_VERSION: u32 = 1;
pub type ProtocolVersion = u32;

fn default_v() -> u32 {
    PROTOCOL_VERSION
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    Hello {
        #[serde(default = "default_v")]
        v: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client: Option<String>,
    },
    Attach {
        #[serde(default = "default_v")]
        v: u32,
        request_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        persona_id: Option<String>,
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since_rev: Option<u64>,
    },
    Command {
        #[serde(default = "default_v")]
        v: u32,
        request_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        persona_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        command: Command,
    },
}

impl ClientMessage {
    pub fn version(&self) -> u32 {
        match self {
            ClientMessage::Hello { v, .. }
            | ClientMessage::Attach { v, .. }
            | ClientMessage::Command { v, .. } => *v,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum Command {
    PersonaCreate {
        persona_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        defaults: Option<Value>,
    },
    PersonaList,
    PersonaShow {
        persona_id: String,
    },
    SessionCreate {
        persona_id: String,
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        owned_chat_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        system_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_suffix_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<Map<String, Value>>,
    },
    SessionList {
        persona_id: String,
    },
    SessionShow {
        persona_id: String,
        session_id: String,
    },
    SessionFork {
        persona_id: String,
        source_session_id: String,
        new_session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_rev: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        system_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_suffix_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<Map<String, Value>>,
    },
    SessionBootstrap {
        persona_id: String,
        new_session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seed_kind: Option<String>,
        summary_text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        system_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_suffix_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<Map<String, Value>>,
    },
    /// Switch the user agent's locked session (finish-turn semantics precede
    /// surface switch when a turn loop exists; M3 switches at idle). If
    /// `surface_id` is provided, also switches that surface binding.
    SessionSwitch {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        persona_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        surface_id: Option<String>,
    },
    /// Refresh the current SessionView snapshot.
    Snapshot,
    SurfaceBind {
        surface_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        modality: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        owner_agent: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    SurfaceList,
    CaptureBegin {
        surface_id: String,
        sample_rate: u32,
        channels: u16,
    },
    CaptureAppend {
        utterance_id: String,
        pcm_base64: String,
    },
    CaptureCommit {
        utterance_id: String,
    },
    CaptureAbort {
        utterance_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    CaptureUpload {
        surface_id: String,
        audio_base64: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        media_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sample_rate: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channels: Option<u16>,
    },
    TranscriptList {
        utterance_id: String,
    },
    TranscriptQuality {
        utterance_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        language: Option<String>,
    },
    TranscriptSelect {
        utterance_id: String,
        revision_id: String,
    },
    QueueList {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    QueueEnqueue {
        utterance_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        coalesce_group: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cancel_group: Option<String>,
    },
    QueueCoalesce {
        coalesce_group: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    QueueCancelGroup {
        cancel_group: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    QueueCancelEntry {
        entry_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    QueueActivate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    AsrJobs {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    AsrCancel {
        job_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Submit a typed/text utterance and enqueue a turn (public protocol path
    /// for scripted agents and the debug UI without audio capture).
    TurnText {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        surface_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        coalesce_group: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cancel_group: Option<String>,
    },
    /// Cooperative cancel request for the active turn (cancellable generation
    /// or tool job); non-cancellable commit/extension/compaction steps finish
    /// first. `cancel_queued_group` also cancels queued entries in the active
    /// utterance's durable cancel group.
    TurnCancel {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cancel_queued_group: Option<bool>,
    },
    /// Interrupt: stop/cancel the active turn's cancellable work and stop
    /// speech playback; returns an explicit accepted/partial/rejected result.
    Interrupt {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cancel_queued_group: Option<bool>,
    },
    /// Barge-in with an utterance (typed text, an existing utterance id, or
    /// uploaded audio). Cancels cancellable in-flight work, interrupts
    /// playback, and records a preserved `barge_in` half-turn once its
    /// transcript is ready (before/after commit races are explicit).
    BargeIn {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        utterance_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        audio_base64: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        media_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        surface_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sample_rate: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channels: Option<u16>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cancel_queued_group: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cancel_group: Option<String>,
    },
    /// Merged feedback-cue catalog (built-ins + persona overrides/additions).
    FeedbackList,
    /// Create/override a persona-scoped feedback cue.
    FeedbackSet {
        cue_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spoken_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channels: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        earcon_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        voice: Option<Value>,
    },
    /// Remove a persona-scoped feedback cue override (built-ins remain).
    FeedbackDelete {
        cue_id: String,
    },
    /// Typed earcon id catalog.
    EarconList,
    /// Update session-level settings stored in session metadata (`voice`
    /// utterance tweak, `turn_signal` override). `null` clears a setting;
    /// omitted leaves it unchanged.
    SessionSettings {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        voice: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_signal: Option<Value>,
    },
    /// Checkpoint/cache/token-budget/context-revision diagnostics.
    ContextStats,
    /// Recent canonical daemon log records (public observability command).
    LogTail {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    /// Admin/test trigger for context compaction (requires an idle session;
    /// compaction itself is non-cancellable and runs to completion).
    ContextCompact {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProtocolError {
    pub code: String,
    pub message: String,
}

impl ProtocolError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Hello {
        v: u32,
        server: String,
        version: String,
        protocol_version: u32,
    },
    Attached {
        v: u32,
        request_id: String,
        view: SessionView,
        replay: Vec<SessionEvent>,
        gap: bool,
    },
    Result {
        v: u32,
        request_id: String,
        result: Value,
    },
    Error {
        v: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        error: ProtocolError,
    },
    Event {
        v: u32,
        event: SessionEvent,
    },
}

impl ServerMessage {
    pub fn hello() -> Self {
        ServerMessage::Hello {
            v: PROTOCOL_VERSION,
            server: "gabby".to_string(),
            version: crate::VERSION.to_string(),
            protocol_version: PROTOCOL_VERSION,
        }
    }

    pub fn result(request_id: impl Into<String>, result: Value) -> Self {
        ServerMessage::Result {
            v: PROTOCOL_VERSION,
            request_id: request_id.into(),
            result,
        }
    }

    pub fn error(request_id: Option<String>, code: impl Into<String>, message: impl Into<String>) -> Self {
        ServerMessage::Error {
            v: PROTOCOL_VERSION,
            request_id,
            error: ProtocolError::new(code, message),
        }
    }

    pub fn event(event: SessionEvent) -> Self {
        ServerMessage::Event {
            v: PROTOCOL_VERSION,
            event,
        }
    }
}

/// Per-connection attachment state (persistent session lock).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Attachment {
    pub persona_id: String,
    pub session_id: String,
    pub last_sent_rev: u64,
}
