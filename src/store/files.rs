// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Session JSONL/history/log/snapshot file operations and atomic private
//! writes. Paths stored in SQLite are relative to the persona directory.

use std::io::Read;
use std::path::{Path, PathBuf};

use crate::config::home::{ensure_private_dir, open_private_append, write_private_atomic};
use crate::protocol::records::{HistoryRecord, SessionEvent};
use crate::{config::now_rfc3339, store::StoreError};

/// Relative path helpers under a persona directory.
pub mod rel {
    pub fn session_dir(session_id: &str) -> String {
        format!("sessions/{session_id}")
    }

    pub fn session_file(session_id: &str, name: &str) -> String {
        format!("sessions/{session_id}/{name}")
    }

    pub fn session_system(session_id: &str) -> String {
        session_file(session_id, "system.txt")
    }

    pub fn session_turn_suffix(session_id: &str) -> String {
        session_file(session_id, "turn_suffix.txt")
    }

    pub fn session_history(session_id: &str) -> String {
        session_file(session_id, "history.jsonl")
    }

    pub fn session_log(session_id: &str) -> String {
        session_file(session_id, "log.jsonl")
    }

    pub fn session_snapshots_dir(session_id: &str) -> String {
        format!("sessions/{session_id}/history-snapshots")
    }

    pub fn session_snapshot(session_id: &str, context_rev: u64) -> String {
        format!("sessions/{session_id}/history-snapshots/{context_rev}.jsonl")
    }

    pub fn session_archive(session_id: &str, context_rev: u64) -> String {
        format!("sessions/{session_id}/history-archive/{context_rev}.jsonl")
    }

    pub fn audio_file(utterance_id: &str, extension: &str) -> String {
        format!("artifacts/audio/{utterance_id}.{extension}")
    }
}

fn map_io(path: &Path) -> impl FnOnce(std::io::Error) -> StoreError + '_ {
    move |source| StoreError::Io {
        path: path.to_path_buf(),
        source,
    }
}

pub fn read_file_string(path: &Path) -> Result<String, StoreError> {
    std::fs::read_to_string(path).map_err(map_io(path))
}

pub fn read_file_bytes(path: &Path) -> Result<Vec<u8>, StoreError> {
    std::fs::read(path).map_err(map_io(path))
}

/// Write `system.txt` / `turn_suffix.txt` / `history.jsonl` etc. privately.
pub fn write_private_file(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    write_private_atomic(path, bytes)?;
    Ok(())
}

/// Initialize files for a brand-new session directory. Refuses to reuse an
/// existing non-empty directory.
pub fn init_session_files(
    persona_dir: &Path,
    session_id: &str,
    system_text: &str,
    turn_suffix_text: &str,
) -> Result<(), StoreError> {
    let session_dir = persona_dir.join(rel::session_dir(session_id));
    if session_dir.exists() {
        return Err(StoreError::AlreadyExists(format!(
            "session directory already exists: {}",
            session_dir.display()
        )));
    }
    ensure_private_dir(&persona_dir.join(rel::session_snapshots_dir(session_id)))?;
    ensure_private_dir(&persona_dir.join(format!("sessions/{session_id}/history-archive")))?;
    let system_path = persona_dir.join(rel::session_system(session_id));
    let turn_suffix_path = persona_dir.join(rel::session_turn_suffix(session_id));
    if system_path.exists() || turn_suffix_path.exists() {
        return Err(StoreError::AlreadyExists(format!(
            "session files already exist for {session_id}"
        )));
    }
    write_private_file(&system_path, system_text.as_bytes())?;
    write_private_file(&turn_suffix_path, turn_suffix_text.as_bytes())?;
    write_private_file(&persona_dir.join(rel::session_history(session_id)), b"")?;
    write_private_file(&persona_dir.join(rel::session_log(session_id)), b"")?;
    // Initial empty context snapshot at rev 0 (for fork-at-0 / recovery).
    write_private_file(
        &persona_dir.join(rel::session_snapshot(session_id, 0)),
        b"",
    )?;
    Ok(())
}

pub fn encode_history(records: &[HistoryRecord]) -> Result<Vec<u8>, StoreError> {
    let mut bytes = Vec::new();
    for record in records {
        record.validate()?;
        let line = serde_json::to_vec(record)?;
        bytes.extend_from_slice(&line);
        bytes.push(b'\n');
    }
    Ok(bytes)
}

pub fn parse_history_bytes(bytes: &[u8], source: &str) -> Result<Vec<HistoryRecord>, StoreError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| StoreError::Corrupt(format!("{source}: history is not valid UTF-8")))?;
    let mut records = Vec::new();
    for (idx, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let record: HistoryRecord = serde_json::from_str(line).map_err(|e| {
            StoreError::Corrupt(format!("{source}:{}: invalid history record: {e}", idx + 1))
        })?;
        record.validate()?;
        records.push(record);
    }
    Ok(records)
}

pub fn read_history_file(path: &Path) -> Result<Vec<HistoryRecord>, StoreError> {
    let bytes = read_file_bytes(path)?;
    parse_history_bytes(&bytes, &path.display().to_string())
}

/// Write an immutable snapshot (refuses to overwrite an existing file).
pub fn write_immutable_file(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    if path.exists() {
        return Err(StoreError::AlreadyExists(format!(
            "immutable file already exists: {}",
            path.display()
        )));
    }
    write_private_atomic(path, bytes)?;
    Ok(())
}

pub fn read_snapshot_file(
    persona_dir: &Path,
    session_id: &str,
    context_rev: u64,
) -> Result<Vec<HistoryRecord>, StoreError> {
    let path = persona_dir.join(rel::session_snapshot(session_id, context_rev));
    if !path.exists() {
        if context_rev == 0 {
            return Ok(Vec::new());
        }
        return Err(StoreError::NotFound(format!(
            "history snapshot for session {session_id} rev {context_rev} not found at {}",
            path.display()
        )));
    }
    read_history_file(&path)
}

pub fn encode_session_event(event: &SessionEvent) -> Result<Vec<u8>, StoreError> {
    event.validate()?;
    let mut bytes = serde_json::to_vec(event)?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub fn append_session_event(
    path: &Path,
    event: &SessionEvent,
) -> Result<(), StoreError> {
    let bytes = encode_session_event(event)?;
    let mut file = open_private_append(path)?;
    use std::io::Write;
    file.write_all(&bytes).map_err(map_io(path))?;
    file.sync_data().map_err(map_io(path))?;
    Ok(())
}

pub fn read_session_events(path: &Path) -> Result<Vec<SessionEvent>, StoreError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let mut text = String::new();
    std::fs::File::open(path)
        .map_err(map_io(path))?
        .read_to_string(&mut text)
        .map_err(map_io(path))?;
    let mut events = Vec::new();
    let mut last_rev = 0u64;
    for (idx, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let event: SessionEvent = serde_json::from_str(line).map_err(|e| {
            StoreError::Corrupt(format!("{}:{}: invalid session event: {e}", path.display(), idx + 1))
        })?;
        event.validate()?;
        if event.rev <= last_rev {
            return Err(StoreError::Corrupt(format!(
                "{}:{}: session event rev {} is not monotonic (previous {last_rev})",
                path.display(),
                idx + 1,
                event.rev
            )));
        }
        last_rev = event.rev;
        events.push(event);
    }
    Ok(events)
}

/// Append a new session event with the next monotonic `rev` to the session's
/// `log.jsonl` (files only; caller holds the persona store lock).
pub fn append_new_session_event(
    persona_dir: &Path,
    session_id: &str,
    event_type: &str,
    data: serde_json::Value,
) -> Result<SessionEvent, StoreError> {
    let log_path = persona_dir.join(rel::session_log(session_id));
    let next_rev = read_session_events(&log_path)?
        .last()
        .map(|e| e.rev + 1)
        .unwrap_or(1);
    let event = SessionEvent::new(session_id, next_rev, event_type, data);
    append_session_event(&log_path, &event)?;
    Ok(event)
}

/// Append a session event only when `event_type` is appropriate; returns the
/// event for tests/log tests.
pub fn session_log_path(persona_dir: &Path, session_id: &str) -> PathBuf {
    persona_dir.join(rel::session_log(session_id))
}

pub fn now_string() -> String {
    now_rfc3339()
}
