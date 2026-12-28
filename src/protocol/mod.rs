// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Public user-agent protocol envelopes, events, commands, JSONL records.
//! M1 defines the versioned (`v: 1`) history and session-log record schemas.

pub mod records;

pub use records::{
    AssistantHistory, HistoryRecord, HISTORY_SCHEMA_VERSION, RecordError, SESSION_LOG_SCHEMA_VERSION,
    SessionEvent,
};
