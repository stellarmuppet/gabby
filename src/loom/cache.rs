// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Chat Loom session + named-checkpoint cache manager.
//!
//! - Stable `X-Loom-Session` key per Gabby session (`gabby-<session_id>`).
//! - Last-good named checkpoint naming/lease/delete (one/two pins per live
//!   session; old pin deleted after a new canonical pin succeeds).
//! - Explicit `RebuildingContext` state/event when a Loom session/checkpoint is
//!   missing (server restart / eviction / cache mismatch); callers rebuild from
//!   canonical history without silently continuing from mismatched cache.
//! - Fork/rewind request routing via `X-Loom-Checkpoint`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::loom::models::{session_key, validate_checkpoint_name};
use crate::loom::port::{ChatRequest, CheckpointInfo, CheckpointRequest, LoomBackend, LoomError};

fn short_hash(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hasher
        .finalize()
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Deterministic Loom checkpoint name for a session/context revision.
/// Always valid under Loom's 1–64 ASCII identifier rule.
pub fn checkpoint_name(session_id: &str, context_rev: u64) -> String {
    format!("gabby-{}-r{}", short_hash(session_id), context_rev)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheStatus {
    Ready,
    RebuildingContext { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionCacheState {
    pub session_id: String,
    pub session_key: String,
    pub context_rev: u64,
    pub last_good_checkpoint: Option<String>,
    pub last_good_position: Option<u64>,
    pub status: CacheStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheRoute {
    pub session_id: String,
    pub session_key: String,
    pub context_rev: u64,
    pub checkpoint: Option<String>,
    pub rebuilding: bool,
    pub status: CacheStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum CacheEvent {
    SessionKeyAssigned {
        session_id: String,
        session_key: String,
    },
    CheckpointPinned {
        session_id: String,
        context_rev: u64,
        checkpoint: String,
        position: Option<u64>,
    },
    CheckpointDeleted {
        session_id: String,
        checkpoint: String,
    },
    RebuildingContext {
        session_id: String,
        reason: String,
    },
    ContextRebuilt {
        session_id: String,
        context_rev: u64,
    },
    CheckpointPinFailed {
        session_id: String,
        context_rev: u64,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinRecord {
    pub session_id: String,
    pub context_rev: u64,
    pub checkpoint: String,
    pub position: Option<u64>,
    pub host_snapshot_bytes: Option<u64>,
    pub previous_checkpoint: Option<String>,
    pub previous_deleted: bool,
    pub cleanup_error: Option<String>,
}

pub struct SessionCacheManager {
    backend: Arc<dyn LoomBackend>,
    alias: String,
    states: Mutex<HashMap<String, SessionCacheState>>,
    events: Mutex<Vec<CacheEvent>>,
}

impl SessionCacheManager {
    pub fn new(backend: Arc<dyn LoomBackend>, alias: impl Into<String>) -> Self {
        Self {
            backend,
            alias: alias.into(),
            states: Mutex::new(HashMap::new()),
            events: Mutex::new(Vec::new()),
        }
    }

    pub fn backend(&self) -> &Arc<dyn LoomBackend> {
        &self.backend
    }

    pub fn alias(&self) -> &str {
        &self.alias
    }

    fn push_event(&self, event: CacheEvent) {
        if let Ok(mut events) = self.events.lock() {
            events.push(event);
        }
    }

    pub fn take_events(&self) -> Vec<CacheEvent> {
        self.events
            .lock()
            .map(|mut events| std::mem::take(&mut *events))
            .unwrap_or_default()
    }

    pub fn state(&self, session_id: &str) -> Option<SessionCacheState> {
        self.states
            .lock()
            .ok()
            .and_then(|states| states.get(session_id).cloned())
    }

    fn ensure_state(&self, session_id: &str) -> SessionCacheState {
        let mut states = self
            .states
            .lock()
            .expect("cache manager state mutex poisoned");
        if let Some(existing) = states.get(session_id) {
            return existing.clone();
        }
        let key = session_key(session_id);
        let state = SessionCacheState {
            session_id: session_id.to_string(),
            session_key: key.clone(),
            context_rev: 0,
            last_good_checkpoint: None,
            last_good_position: None,
            status: CacheStatus::Ready,
        };
        states.insert(session_id.to_string(), state.clone());
        drop(states);
        self.push_event(CacheEvent::SessionKeyAssigned {
            session_id: session_id.to_string(),
            session_key: key,
        });
        state
    }

    pub fn register_session(&self, session_id: &str) -> SessionCacheState {
        self.ensure_state(session_id)
    }

    /// Mark a session as requiring explicit canonical rebuild. Emits an
    /// explicit `RebuildingContext` event and clears the stale checkpoint lease.
    pub fn mark_rebuilding(&self, session_id: &str, reason: impl Into<String>) -> CacheEvent {
        let reason = reason.into();
        let mut state = self.ensure_state(session_id);
        state.status = CacheStatus::RebuildingContext {
            reason: reason.clone(),
        };
        state.last_good_checkpoint = None;
        state.last_good_position = None;
        if let Ok(mut states) = self.states.lock() {
            states.insert(session_id.to_string(), state);
        }
        let event = CacheEvent::RebuildingContext {
            session_id: session_id.to_string(),
            reason,
        };
        self.push_event(event.clone());
        event
    }

    /// Decide cache headers for a normal turn: use `X-Loom-Session` and, when
    /// ready, the last-good checkpoint so Loom rewinds/extends canonical
    /// history; while `RebuildingContext`, omit the checkpoint and send full
    /// canonical history under the session key.
    pub fn prepare_request(
        &self,
        session_id: &str,
        context_rev: u64,
        request: &mut ChatRequest,
    ) -> CacheRoute {
        let mut state = self.ensure_state(session_id);
        state.context_rev = context_rev;
        if let Ok(mut states) = self.states.lock() {
            states.insert(session_id.to_string(), state.clone());
        }
        let rebuilding = matches!(state.status, CacheStatus::RebuildingContext { .. });
        let checkpoint = if rebuilding {
            None
        } else {
            state.last_good_checkpoint.clone()
        };
        request.alias = self.alias.clone();
        request.session_key = Some(state.session_key.clone());
        request.checkpoint = checkpoint.clone();
        CacheRoute {
            session_id: session_id.to_string(),
            session_key: state.session_key,
            context_rev,
            checkpoint,
            rebuilding,
            status: state.status,
        }
    }

    /// Route a canonical rebuild request (full history, no checkpoint header,
    /// same session key). Marks `RebuildingContext` if not already.
    pub fn prepare_rebuild_request(
        &self,
        session_id: &str,
        context_rev: u64,
        request: &mut ChatRequest,
    ) -> CacheRoute {
        let state = self.ensure_state(session_id);
        if !matches!(state.status, CacheStatus::RebuildingContext { .. }) {
            self.mark_rebuilding(session_id, "canonical rebuild requested");
        }
        let mut state = self.ensure_state(session_id);
        state.context_rev = context_rev;
        if let Ok(mut states) = self.states.lock() {
            states.insert(session_id.to_string(), state.clone());
        }
        request.alias = self.alias.clone();
        request.session_key = Some(state.session_key.clone());
        request.checkpoint = None;
        CacheRoute {
            session_id: session_id.to_string(),
            session_key: state.session_key,
            context_rev,
            checkpoint: None,
            rebuilding: true,
            status: state.status,
        }
    }

    /// Route a fork request from a source session/context revision into a new
    /// destination session. Sends the destination session key + source
    /// checkpoint name so Loom reuses the pinned prefix.
    pub fn prepare_fork_request(
        &self,
        source_session_id: &str,
        source_context_rev: u64,
        new_session_id: &str,
        request: &mut ChatRequest,
    ) -> CacheRoute {
        let source_state = self.state(source_session_id);
        let checkpoint = source_state
            .as_ref()
            .filter(|s| s.context_rev == source_context_rev)
            .and_then(|s| s.last_good_checkpoint.clone())
            .unwrap_or_else(|| checkpoint_name(source_session_id, source_context_rev));
        let new_state = self.ensure_state(new_session_id);
        if let Ok(mut states) = self.states.lock() {
            if let Some(state) = states.get_mut(new_session_id) {
                state.context_rev = source_context_rev;
            }
        }
        request.alias = self.alias.clone();
        request.session_key = Some(new_state.session_key.clone());
        request.checkpoint = Some(checkpoint.clone());
        CacheRoute {
            session_id: new_session_id.to_string(),
            session_key: new_state.session_key,
            context_rev: source_context_rev,
            checkpoint: Some(checkpoint),
            rebuilding: matches!(new_state.status, CacheStatus::RebuildingContext { .. }),
            status: new_state.status,
        }
    }

    /// Route a rewind request for an existing session to an earlier pinned
    /// context revision (`X-Loom-Checkpoint`); destination session key stays.
    pub fn prepare_rewind_request(
        &self,
        session_id: &str,
        target_context_rev: u64,
        request: &mut ChatRequest,
    ) -> CacheRoute {
        let state = self.ensure_state(session_id);
        let checkpoint = checkpoint_name(session_id, target_context_rev);
        request.alias = self.alias.clone();
        request.session_key = Some(state.session_key.clone());
        request.checkpoint = Some(checkpoint.clone());
        CacheRoute {
            session_id: session_id.to_string(),
            session_key: state.session_key,
            context_rev: target_context_rev,
            checkpoint: Some(checkpoint),
            rebuilding: false,
            status: state.status,
        }
    }

    /// Inspect a chat error; if it indicates missing session/checkpoint or a
    /// cache mismatch (and a checkpoint was used or it is a missing session),
    /// transition to `RebuildingContext` and return the emitted event.
    pub fn handle_chat_error(
        &self,
        session_id: &str,
        error: &LoomError,
        used_checkpoint: bool,
    ) -> Option<CacheEvent> {
        let cache_failure = match error {
            LoomError::NotFound { .. } => true,
            LoomError::InvalidRequest { .. }
            | LoomError::Conflict { .. }
            | LoomError::Busy { .. } => used_checkpoint,
            _ => false,
        };
        if cache_failure {
            Some(self.mark_rebuilding(session_id, format!("{}: {error}", error.kind())))
        } else {
            None
        }
    }

    /// Pin the newly committed canonical context as the last-good checkpoint
    /// and delete the previous pin after success. A missing session/checkpoint
    /// or conflict transitions to `RebuildingContext` (explicit event) and is
    /// returned as an error.
    pub async fn pin_after_commit(
        &self,
        session_id: &str,
        context_rev: u64,
    ) -> Result<PinRecord, LoomError> {
        let state = self.ensure_state(session_id);
        let name = checkpoint_name(session_id, context_rev);
        validate_checkpoint_name(&name)?;
        if state.status == CacheStatus::Ready
            && state.last_good_checkpoint.as_deref() == Some(name.as_str())
        {
            return Ok(PinRecord {
                session_id: session_id.to_string(),
                context_rev,
                checkpoint: name,
                position: state.last_good_position,
                host_snapshot_bytes: None,
                previous_checkpoint: None,
                previous_deleted: false,
                cleanup_error: None,
            });
        }
        let was_rebuilding = matches!(state.status, CacheStatus::RebuildingContext { .. });
        let previous = state.last_good_checkpoint.clone();
        let info = match self
            .backend
            .pin_checkpoint(CheckpointRequest {
                alias: self.alias.clone(),
                name: name.clone(),
                session_key: Some(state.session_key.clone()),
            })
            .await
        {
            Ok(info) => info,
            Err(err) => {
                self.push_event(CacheEvent::CheckpointPinFailed {
                    session_id: session_id.to_string(),
                    context_rev,
                    reason: err.to_string(),
                });
                let cache_loss = matches!(
                    err,
                    LoomError::NotFound { .. }
                        | LoomError::Conflict { .. }
                        | LoomError::Busy { .. }
                        | LoomError::InvalidRequest { .. }
                );
                if cache_loss {
                    self.mark_rebuilding(session_id, format!("checkpoint pin failed: {err}"));
                }
                return Err(err);
            }
        };
        {
            let mut state = self.ensure_state(session_id);
            state.context_rev = context_rev;
            state.last_good_checkpoint = Some(info.checkpoint.clone());
            state.last_good_position = info.position;
            state.status = CacheStatus::Ready;
            if let Ok(mut states) = self.states.lock() {
                states.insert(session_id.to_string(), state);
            }
        }
        self.push_event(CacheEvent::CheckpointPinned {
            session_id: session_id.to_string(),
            context_rev,
            checkpoint: info.checkpoint.clone(),
            position: info.position,
        });
        if was_rebuilding {
            self.push_event(CacheEvent::ContextRebuilt {
                session_id: session_id.to_string(),
                context_rev,
            });
        }
        let mut previous_deleted = false;
        let mut cleanup_error = None;
        if let Some(prev) = previous.as_ref() {
            if prev != &info.checkpoint {
                match self
                    .backend
                    .delete_checkpoint(CheckpointRequest {
                        alias: self.alias.clone(),
                        name: prev.clone(),
                        session_key: None,
                    })
                    .await
                {
                    Ok(_) => {
                        previous_deleted = true;
                        self.push_event(CacheEvent::CheckpointDeleted {
                            session_id: session_id.to_string(),
                            checkpoint: prev.clone(),
                        });
                    }
                    Err(err) => {
                        cleanup_error = Some(err.to_string());
                    }
                }
            }
        }
        Ok(PinRecord {
            session_id: session_id.to_string(),
            context_rev,
            checkpoint: info.checkpoint,
            position: info.position,
            host_snapshot_bytes: info.host_snapshot_bytes,
            previous_checkpoint: previous,
            previous_deleted,
            cleanup_error,
        })
    }

    /// Suspend the last-good checkpoint (if any) in host memory.
    pub async fn suspend_last_good(&self, session_id: &str) -> Result<CheckpointInfo, LoomError> {
        let state = self.ensure_state(session_id);
        let Some(name) = state.last_good_checkpoint else {
            return Err(LoomError::NotFound {
                message: format!("session {session_id} has no last-good checkpoint"),
            });
        };
        self.backend
            .suspend_checkpoint(CheckpointRequest {
                alias: self.alias.clone(),
                name,
                session_key: None,
            })
            .await
    }

    /// Delete the last-good checkpoint lease.
    pub async fn delete_last_good(&self, session_id: &str) -> Result<CheckpointInfo, LoomError> {
        let state = self.ensure_state(session_id);
        let Some(name) = state.last_good_checkpoint.clone() else {
            return Err(LoomError::NotFound {
                message: format!("session {session_id} has no last-good checkpoint"),
            });
        };
        let info = self
            .backend
            .delete_checkpoint(CheckpointRequest {
                alias: self.alias.clone(),
                name: name.clone(),
                session_key: None,
            })
            .await?;
        if let Ok(mut states) = self.states.lock() {
            if let Some(state) = states.get_mut(session_id) {
                state.last_good_checkpoint = None;
                state.last_good_position = None;
            }
        }
        self.push_event(CacheEvent::CheckpointDeleted {
            session_id: session_id.to_string(),
            checkpoint: name,
        });
        Ok(info)
    }
}
