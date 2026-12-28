// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Public user-agent protocol envelopes, events, commands, JSONL records.
//! M1 defines the versioned (`v: 1`) history and session-log record schemas;
//! M3 defines the typed public protocol wire messages and SessionView.

pub mod records;
pub mod view;
pub mod wire;

pub use records::{
    AssistantHistory, HistoryRecord, HISTORY_SCHEMA_VERSION, RecordError, SESSION_LOG_SCHEMA_VERSION,
    SessionEvent,
};
pub use view::{CaptureView, SessionView, UtteranceView};
pub use wire::{
    Attachment, ClientMessage, Command, ProtocolError, ProtocolVersion, ServerMessage,
    PROTOCOL_VERSION,
};
