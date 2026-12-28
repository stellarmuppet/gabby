// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! In-process gateway state, command dispatch, capture/surface machines,
//! durable queue commands, ASR jobs, and live event publication (M3).

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::config::home::{ensure_private_dir, PRIVATE_FILE_MODE};
use crate::config::{GabbyPaths, JsonlLogger, LogLevel, LogRecord, now_rfc3339};
use crate::core::{
    CaptureAction, CaptureEvent, CaptureMachine, CaptureState, FeedbackThrottle, JobEvent, JobId,
    JobMachine, JobState, SessionState, SurfaceBindingMachine, SurfaceEvent, SurfaceState,
    StateMachine, StepResult,
};
use crate::daemons::wav::{encode_wav_pcm16, parse_wav_pcm16};
use crate::daemons::speech::SpeechActor;
use crate::loom::{AudioFile, CancelToken, LoomBackend, SessionCacheManager, TranscribeRequest};
use crate::protocol::records::SessionEvent;
use crate::protocol::view::{CaptureView, SessionView, UtteranceView};
use crate::protocol::wire::{
    Attachment, ClientMessage, Command, ProtocolError, ServerMessage, PROTOCOL_VERSION,
};
use crate::store::{
    BindSurfaceRequest, BootstrapSeed, BootstrapSessionRequest, CreateSessionRequest,
    EnqueueRequest, ForkSessionRequest, NewTranscriptRevision, NewUtterance, PersonaStore,
    SelectRevisionResult, SessionKind, SessionQueueEntry, StoreError,
    SurfaceRecord, TranscriptRevisionKind, UtteranceRecord, UtteranceStatus, create_persona,
    inspect_persona, list_personas, open_persona, SCHEMA_VERSION,
};

#[derive(Debug, Clone)]
pub struct GatewayOptions {
    pub capture_timeout: Duration,
    pub asr_timeout: Duration,
    pub max_capture_bytes: usize,
    pub max_upload_bytes: usize,
    pub recent_utterances: usize,
    pub last_events: usize,
    pub broadcast_capacity: usize,
    /// Turn/TTS options (model timeout, extension timeout, tool timeout,
    /// automatic feedback delay/rate limit, tool step cap).
    pub turn_timeout: Duration,
    pub extension_timeout: Duration,
    pub tool_timeout: Duration,
    pub auto_feedback_delay: Duration,
    pub feedback_rate_limit: Duration,
    pub tool_step_cap: u32,
}

impl Default for GatewayOptions {
    fn default() -> Self {
        Self {
            capture_timeout: Duration::from_secs(120),
            asr_timeout: Duration::from_secs(120),
            max_capture_bytes: 16 * 1024 * 1024,
            max_upload_bytes: 16 * 1024 * 1024,
            recent_utterances: 20,
            last_events: 20,
            broadcast_capacity: 2048,
            turn_timeout: Duration::from_millis(crate::config::settings::TurnConfig::default().model_timeout_ms),
            extension_timeout: Duration::from_millis(crate::config::settings::TurnConfig::default().extension_timeout_ms),
            tool_timeout: Duration::from_millis(crate::config::settings::TurnConfig::default().tool_timeout_ms),
            auto_feedback_delay: Duration::from_millis(crate::config::settings::TurnConfig::default().auto_feedback_delay_ms),
            feedback_rate_limit: Duration::from_millis(crate::config::settings::TurnConfig::default().feedback_rate_limit_ms),
            tool_step_cap: crate::config::settings::TurnConfig::default().tool_step_cap,
        }
    }
}

impl GatewayOptions {
    /// Build options from the `[turn]` configuration section.
    pub fn from_config(config: &crate::config::GabbyConfig) -> Self {
        let mut options = Self::default();
        options.turn_timeout = Duration::from_millis(config.turn.model_timeout_ms);
        options.extension_timeout = Duration::from_millis(config.turn.extension_timeout_ms);
        options.tool_timeout = Duration::from_millis(config.turn.tool_timeout_ms);
        options.auto_feedback_delay = Duration::from_millis(config.turn.auto_feedback_delay_ms);
        options.feedback_rate_limit = Duration::from_millis(config.turn.feedback_rate_limit_ms);
        options.tool_step_cap = config.turn.tool_step_cap;
        options
    }
}

#[derive(Debug, thiserror::Error)]
pub enum GatewayError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("internal error: {0}")]
    Internal(String),
}

#[derive(Debug, Clone)]
pub struct GatewayEvent {
    pub persona_id: String,
    pub event: SessionEvent,
    /// Live-only ephemeral events (TTS/playback PCM chunks) are broadcast to
    /// attached agents but never persisted in the session event log; their
    /// `rev` is 0 and they do not advance subscribers' replay cursors.
    pub live_only: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AsrJobKind {
    Quick,
    Quality,
}

impl AsrJobKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            AsrJobKind::Quick => "quick",
            AsrJobKind::Quality => "quality",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AsrJobStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AsrJobView {
    pub job_id: String,
    pub persona_id: String,
    pub session_id: String,
    pub utterance_id: String,
    pub alias: String,
    pub kind: AsrJobKind,
    pub status: AsrJobStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_id: Option<String>,
    pub created_at: String,
}

pub(crate) struct CaptureRuntime {
    pub(crate) persona_id: String,
    pub(crate) session_id: String,
    pub(crate) surface_id: String,
    pub(crate) owner_conn_id: String,
    pub(crate) utterance_id: String,
    pub(crate) temp_path: PathBuf,
    pub(crate) sample_rate: u32,
    pub(crate) channels: u16,
    pub(crate) state: CaptureState,
    pub(crate) started_at: String,
}

pub(crate) struct AsrJobRuntime {
    job_id: String,
    persona_id: String,
    session_id: String,
    utterance_id: String,
    alias: String,
    kind: AsrJobKind,
    state: JobState,
    cancel: CancelToken,
    status_tx: tokio::sync::watch::Sender<bool>,
    revision_id: Option<String>,
    created_at: String,
}

impl AsrJobRuntime {
    pub(crate) fn view(&self) -> AsrJobView {
        let (status, error) = match &self.state {
            JobState::Queued { .. } => (AsrJobStatus::Queued, None),
            JobState::Running { .. } => (AsrJobStatus::Running, None),
            JobState::Succeeded { .. } => (AsrJobStatus::Succeeded, None),
            JobState::Failed { error, .. } => (AsrJobStatus::Failed, Some(error.clone())),
            JobState::Cancelled { reason, .. } => (AsrJobStatus::Cancelled, Some(reason.clone())),
        };
        AsrJobView {
            job_id: self.job_id.clone(),
            persona_id: self.persona_id.clone(),
            session_id: self.session_id.clone(),
            utterance_id: self.utterance_id.clone(),
            alias: self.alias.clone(),
            kind: self.kind,
            status,
            error,
            revision_id: self.revision_id.clone(),
            created_at: self.created_at.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct CompactionActive {
    pub kind: String,
    pub trigger: String,
    pub stage: String,
    pub started_at: String,
    pub pre_tokens: Option<u32>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct CompactionStats {
    pub cooperative_started: u64,
    pub forced_started: u64,
    pub committed: u64,
    pub failed: u64,
    pub emergency_compactions: u64,
    pub last: Option<Value>,
}

#[derive(Debug, Clone)]
pub(crate) struct PendingBargeIn {
    pub barge_in_id: String,
    pub utterance_id: String,
    pub entry_id: String,
    pub source: String,
}

#[derive(Debug, Clone)]
pub(crate) struct PendingSwitch {
    pub to_session_id: String,
    pub surface_id: Option<String>,
    pub source: String,
    pub command_id: String,
    pub turn_id: Option<String>,
    pub conn_id: Option<String>,
}

pub(crate) struct ActiveTurnRuntime {
    pub turn_id: String,
    pub utterance_id: String,
    pub entry_id: String,
    pub phase: String,
    pub step: u32,
    pub started_at: String,
    pub tool: Option<String>,
    pub cancel: CancelToken,
}

pub(crate) struct SessionRuntime {
    pub state: SessionState,
    pub active_turn: Option<ActiveTurnRuntime>,
    pub pending_switch: Option<PendingSwitch>,
    pub pending_barge_in: Option<PendingBargeIn>,
    pub compaction_active: Option<CompactionActive>,
    pub last_compaction: Option<Value>,
    pub feedback_throttle: FeedbackThrottle,
    pub started: Instant,
    pub last_usage: Option<crate::loom::TokenUsage>,
}

impl SessionRuntime {
    pub(crate) fn new(feedback_rate_limit_ms: u64) -> Self {
        Self {
            state: SessionState::Idle,
            active_turn: None,
            pending_switch: None,
            pending_barge_in: None,
            compaction_active: None,
            last_compaction: None,
            feedback_throttle: FeedbackThrottle::new(feedback_rate_limit_ms),
            started: Instant::now(),
            last_usage: None,
        }
    }
}

pub(crate) struct GatewayInner {
    pub(crate) stores: HashMap<String, Arc<PersonaStore>>,
    pub(crate) captures: HashMap<String, CaptureRuntime>,
    pub(crate) surface_capture: HashMap<(String, String), String>,
    pub(crate) surface_states: HashMap<(String, String), SurfaceState>,
    pub(crate) asr_jobs: HashMap<String, AsrJobRuntime>,
    pub(crate) last_published: HashMap<(String, String), u64>,
    pub(crate) sessions: HashMap<(String, String), SessionRuntime>,
    pub(crate) connection_switches: HashMap<String, (String, String)>,
    pub(crate) compaction_stats: CompactionStats,
}

#[derive(Debug, Clone, Default)]
struct CmdContext {
    persona_id: Option<String>,
    session_id: Option<String>,
}

pub struct Gateway {
    pub(crate) paths: GabbyPaths,
    pub(crate) config: crate::config::GabbyConfig,
    pub(crate) backend: Arc<dyn LoomBackend>,
    pub(crate) logger: Option<Arc<JsonlLogger>>,
    pub(crate) options: GatewayOptions,
    pub(crate) events_tx: broadcast::Sender<GatewayEvent>,
    pub(crate) cache: SessionCacheManager,
    pub(crate) speech: Arc<SpeechActor>,
    pub(crate) inner: Mutex<GatewayInner>,
}

pub(crate) fn proto_err(code: &str, message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(code, message)
}

pub(crate) fn store_proto_err(err: StoreError) -> ProtocolError {
    let message = err.to_string();
    let code = match &err {
        StoreError::NotFound(_) => "not_found",
        StoreError::AlreadyExists(_) => "already_exists",
        StoreError::InvalidId { .. } | StoreError::InvalidInput(_) => "invalid_request",
        StoreError::InvalidState(_) => "invalid_state",
        StoreError::SchemaTooOld { .. } | StoreError::SchemaTooNew { .. } => "schema_incompatible",
        StoreError::Corrupt(_) | StoreError::Json(_) | StoreError::Record(_) => "corrupt",
        _ => "internal",
    };
    ProtocolError::new(code, message)
}

impl Gateway {
    pub fn new(
        paths: GabbyPaths,
        config: crate::config::GabbyConfig,
        backend: Arc<dyn LoomBackend>,
        logger: Option<Arc<JsonlLogger>>,
        options: GatewayOptions,
    ) -> Result<Arc<Self>, GatewayError> {
        config
            .validate()
            .map_err(|e| GatewayError::Config(e.to_string()))?;
        paths
            .ensure_layout()
            .map_err(|e| GatewayError::Config(e.to_string()))?;
        let (events_tx, _) = broadcast::channel(options.broadcast_capacity);
        let cache = SessionCacheManager::new(Arc::clone(&backend), "chat");
        let speech = SpeechActor::new(
            Arc::clone(&backend),
            config.clone(),
            events_tx.clone(),
            logger.clone(),
        );
        Ok(Arc::new(Self {
            paths,
            config,
            backend,
            logger,
            options,
            events_tx,
            cache,
            speech,
            inner: Mutex::new(GatewayInner {
                stores: HashMap::new(),
                captures: HashMap::new(),
                surface_capture: HashMap::new(),
                surface_states: HashMap::new(),
                asr_jobs: HashMap::new(),
                last_published: HashMap::new(),
                sessions: HashMap::new(),
                connection_switches: HashMap::new(),
                compaction_stats: CompactionStats::default(),
            }),
        }))
    }

    pub fn paths(&self) -> &GabbyPaths {
        &self.paths
    }

    pub fn config(&self) -> &crate::config::GabbyConfig {
        &self.config
    }

    pub fn options(&self) -> &GatewayOptions {
        &self.options
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<GatewayEvent> {
        self.events_tx.subscribe()
    }

    /// Connection attachment switch completed by a deferred session.switch.
    pub(crate) fn take_connection_switch(&self, conn_id: &str) -> Option<(String, String)> {
        let mut inner = self.lock_inner().ok()?;
        inner.connection_switches.remove(conn_id)
    }

    pub(crate) fn lock_inner(&self) -> Result<MutexGuard<'_, GatewayInner>, ProtocolError> {
        self.inner
            .lock()
            .map_err(|_| proto_err("internal", "gateway state mutex poisoned"))
    }

    pub(crate) fn log(
        &self,
        level: LogLevel,
        component: &str,
        event: &str,
        persona_id: Option<&str>,
        session_id: Option<&str>,
        fields: Vec<(&str, Value)>,
    ) {
        let Some(logger) = &self.logger else {
            return;
        };
        let mut record = LogRecord::new(level, component, event);
        if let Some(p) = persona_id {
            record = record.with_persona(p);
        }
        if let Some(s) = session_id {
            record = record.with_session(s);
        }
        for (key, value) in fields {
            record = record.with_field(key, value);
        }
        let _ = logger.log(&record);
    }

    pub(crate) fn open_store_locked(
        &self,
        inner: &mut GatewayInner,
        persona_id: &str,
    ) -> Result<Arc<PersonaStore>, ProtocolError> {
        if let Some(store) = inner.stores.get(persona_id) {
            return Ok(Arc::clone(store));
        }
        let store = open_persona(&self.paths, persona_id).map_err(store_proto_err)?;
        let store = Arc::new(store);
        inner.stores.insert(persona_id.to_string(), Arc::clone(&store));
        Ok(store)
    }

    pub(crate) fn publish_locked(
        &self,
        inner: &mut GatewayInner,
        persona_id: &str,
        session_id: &str,
    ) -> Result<(), ProtocolError> {
        let store = match inner.stores.get(persona_id) {
            Some(store) => Arc::clone(store),
            None => match open_persona(&self.paths, persona_id) {
                Ok(store) => {
                    let store = Arc::new(store);
                    inner.stores.insert(persona_id.to_string(), Arc::clone(&store));
                    store
                }
                Err(_) => return Ok(()),
            },
        };
        let events = store.read_session_events(session_id).map_err(store_proto_err)?;
        let key = (persona_id.to_string(), session_id.to_string());
        let last = inner.last_published.entry(key).or_insert(0);
        for event in events {
            if event.rev > *last {
                *last = event.rev;
                let _ = self.events_tx.send(GatewayEvent {
                    persona_id: persona_id.to_string(),
                    event,
                    live_only: false,
                });
            }
        }
        Ok(())
    }

    pub(crate) fn surface_state_locked(
        &self,
        inner: &mut GatewayInner,
        store: &PersonaStore,
        persona_id: &str,
        surface_id: &str,
    ) -> Result<SurfaceState, ProtocolError> {
        let key = (persona_id.to_string(), surface_id.to_string());
        if let Some(state) = inner.surface_states.get(&key) {
            return Ok(state.clone());
        }
        let state = match store.get_surface(surface_id) {
            Ok(record) => match record.bound_session_id {
                Some(session_id) => SurfaceState::Bound { session_id },
                None => SurfaceState::Unbound,
            },
            Err(StoreError::NotFound(_)) => SurfaceState::Unbound,
            Err(err) => return Err(store_proto_err(err)),
        };
        inner.surface_states.insert(key, state.clone());
        Ok(state)
    }

    /// Persist binding via the pure SurfaceBindingMachine. `command_id`
    /// identifies switch attempts for stale-command rejection.
    pub(crate) fn bind_surface_locked(
        &self,
        inner: &mut GatewayInner,
        persona_id: &str,
        surface_id: &str,
        target_session_id: &str,
        modality: Option<&str>,
        owner_agent: Option<&str>,
        command_id: &str,
    ) -> Result<(SurfaceRecord, Vec<(String, String)>), ProtocolError> {
        let store = self.open_store_locked(inner, persona_id)?;
        // Validate target session exists.
        store
            .get_session(target_session_id)
            .map_err(store_proto_err)?;
        // Refuse silent drop of an active capture on this surface.
        if let Some(utt) = inner
            .surface_capture
            .get(&(persona_id.to_string(), surface_id.to_string()))
        {
            if inner.captures.contains_key(utt) {
                return Err(proto_err(
                    "capture_active",
                    format!("surface {surface_id} has an active capture {utt}; abort or commit it before switching"),
                ));
            }
        }
        let state = self.surface_state_locked(inner, &store, persona_id, surface_id)?;
        let old_session = match &state {
            SurfaceState::Bound { session_id } => Some(session_id.clone()),
            _ => None,
        };
        let final_state = match &state {
            SurfaceState::Unbound => {
                let result = SurfaceBindingMachine.step(
                    &state,
                    SurfaceEvent::Bind {
                        session_id: target_session_id.to_string(),
                    },
                    &(),
                );
                match result {
                    StepResult::Transitioned(t) => t.next,
                    StepResult::Rejected { reject, .. } => {
                        return Err(proto_err("invalid_state", format!("{reject:?}")));
                    }
                }
            }
            SurfaceState::Bound { session_id } if session_id == target_session_id => state.clone(),
            SurfaceState::Bound { .. } => {
                let result = SurfaceBindingMachine.step(
                    &state,
                    SurfaceEvent::Switch {
                        to: target_session_id.to_string(),
                        command_id: command_id.to_string(),
                    },
                    &(),
                );
                let switching = match result {
                    StepResult::Transitioned(t) => t.next,
                    StepResult::Rejected { reject, .. } => {
                        return Err(proto_err("invalid_state", format!("{reject:?}")));
                    }
                };
                let result = SurfaceBindingMachine.step(
                    &switching,
                    SurfaceEvent::SwitchCompleted {
                        command_id: command_id.to_string(),
                    },
                    &(),
                );
                match result {
                    StepResult::Transitioned(t) => t.next,
                    StepResult::Rejected { reject, .. } => {
                        return Err(proto_err("invalid_state", format!("{reject:?}")));
                    }
                }
            }
            SurfaceState::Switching { .. } => {
                return Err(proto_err("invalid_state", "surface is switching"));
            }
        };

        let existing = store.get_surface(surface_id).ok();
        let modality = modality
            .map(str::to_string)
            .or_else(|| existing.as_ref().map(|s| s.modality.clone()))
            .unwrap_or_else(|| "utturn".to_string());
        let owner_agent = owner_agent
            .map(str::to_string)
            .or_else(|| existing.as_ref().and_then(|s| s.owner_agent.clone()));
        let metadata = existing
            .as_ref()
            .map(|s| s.metadata.clone())
            .unwrap_or_default();
        let record = store
            .bind_surface(BindSurfaceRequest {
                surface_id: surface_id.to_string(),
                modality,
                owner_agent,
                session_id: target_session_id.to_string(),
                metadata,
            })
            .map_err(store_proto_err)?;
        let key = (persona_id.to_string(), surface_id.to_string());
        inner.surface_states.insert(key, final_state);

        let mut sessions_to_publish = vec![target_session_id.to_string()];
        if let Some(old) = old_session {
            if old != target_session_id {
                sessions_to_publish.push(old);
            }
        }
        Ok((record, sessions_to_publish.into_iter().map(|s| (persona_id.to_string(), s)).collect()))
    }

    fn build_session_view_locked(
        &self,
        inner: &GatewayInner,
        persona_id: &str,
        store: &PersonaStore,
        session_id: &str,
    ) -> Result<SessionView, ProtocolError> {
        let session = store.get_session(session_id).map_err(store_proto_err)?;
        let events = store.read_session_events(session_id).map_err(store_proto_err)?;
        let rev = events.last().map(|e| e.rev).unwrap_or(0);
        let queue = store.list_queue(session_id).map_err(store_proto_err)?;
        let bindings: Vec<SurfaceRecord> = store
            .list_surfaces()
            .map_err(store_proto_err)?
            .into_iter()
            .filter(|s| s.bound_session_id.as_deref() == Some(session_id))
            .collect();
        let utterances = store.list_utterances(session_id).map_err(store_proto_err)?;
        let start = utterances.len().saturating_sub(self.options.recent_utterances);
        let mut recent_utterances = Vec::new();
        for utt in utterances.into_iter().skip(start) {
            let revisions = store
                .list_transcript_revisions(&utt.utterance_id)
                .map_err(store_proto_err)?;
            let selected_text = utt.selected_revision_id.as_ref().and_then(|rev_id| {
                revisions
                    .iter()
                    .find(|r| &r.revision_id == rev_id)
                    .map(|r| r.text.clone())
            });
            recent_utterances.push(UtteranceView {
                utterance: utt,
                revisions,
                selected_text,
            });
        }
        let active_capture = inner
            .captures
            .values()
            .find(|c| c.persona_id == persona_id && c.session_id == session_id)
            .map(|c| CaptureView {
                utterance_id: c.utterance_id.clone(),
                surface_id: c.surface_id.clone(),
                session_id: c.session_id.clone(),
                sample_rate: c.sample_rate,
                channels: c.channels,
                bytes: match &c.state {
                    CaptureState::Capturing { bytes, .. } => *bytes,
                    _ => 0,
                },
                started_at: c.started_at.clone(),
            });
        let last_events_start = events.len().saturating_sub(self.options.last_events);
        let last_events = events[last_events_start..].to_vec();
        let runtime = inner.sessions.get(&(persona_id.to_string(), session_id.to_string()));
        let active_turn = runtime.and_then(|rt| rt.active_turn.as_ref()).map(|t| {
            json!({
                "turn_id": t.turn_id,
                "utterance_id": t.utterance_id,
                "entry_id": t.entry_id,
                "phase": t.phase,
                "step": t.step,
                "started_at": t.started_at,
                "tool": t.tool,
                "session_state": runtime.map(|r| r.state.phase()),
            })
        });
        let compaction = runtime.and_then(|rt| {
            if let Some(active) = &rt.compaction_active {
                Some(json!({
                    "active": true,
                    "kind": active.kind,
                    "trigger": active.trigger,
                    "stage": active.stage,
                    "started_at": active.started_at,
                    "pre_tokens": active.pre_tokens,
                }))
            } else {
                rt.last_compaction.clone()
            }
        });
        let pending_switch = runtime.and_then(|rt| rt.pending_switch.as_ref().map(|p| p.to_session_id.clone()));
        let pending_barge_in = runtime.and_then(|rt| rt.pending_barge_in.as_ref()).map(|pb| {
            json!({
                "barge_in_id": pb.barge_in_id,
                "utterance_id": pb.utterance_id,
                "entry_id": pb.entry_id,
                "source": pb.source,
            })
        });
        Ok(SessionView {
            persona_id: persona_id.to_string(),
            session_id: session_id.to_string(),
            display_name: session.display_name,
            kind: session.kind,
            parent_session_id: session.parent_session_id,
            seed_kind: session.seed_kind,
            schema_version: SCHEMA_VERSION,
            rev,
            context_rev: session.context_rev,
            active_turn,
            active_capture,
            compaction,
            queue,
            bindings,
            recent_utterances,
            last_events,
            loom_checkpoint: session.loom_checkpoint,
            last_context_tokens: session.last_context_tokens,
            pending_switch,
            metadata: session.metadata,
            pending_barge_in,
        })
    }

    pub(crate) fn open_persona_store(&self, persona_id: &str) -> Result<Arc<PersonaStore>, ProtocolError> {
        let mut inner = self.lock_inner()?;
        self.open_store_locked(&mut inner, persona_id)
    }

    fn find_persona_for_session(&self, session_id: &str) -> Result<String, ProtocolError> {
        let personas = list_personas(&self.paths).map_err(store_proto_err)?;
        for persona in personas {
            if !persona.schema_ok {
                continue;
            }
            let store = match open_persona(&self.paths, &persona.persona_id) {
                Ok(store) => store,
                Err(_) => continue,
            };
            if store.get_session(session_id).is_ok() {
                return Ok(persona.persona_id);
            }
        }
        Err(proto_err(
            "not_found",
            format!("session {session_id} not found in any persona"),
        ))
    }

    pub fn session_view(
        &self,
        persona_id: &str,
        session_id: &str,
    ) -> Result<SessionView, ProtocolError> {
        let inner = self.lock_inner()?;
        let store = match inner.stores.get(persona_id) {
            Some(store) => Arc::clone(store),
            None => Arc::new(open_persona(&self.paths, persona_id).map_err(store_proto_err)?),
        };
        self.build_session_view_locked(&inner, persona_id, &store, session_id)
    }

    fn handle_attach(
        &self,
        persona_id: Option<String>,
        session_id: String,
        since_rev: Option<u64>,
    ) -> Result<(Attachment, SessionView, Vec<SessionEvent>, bool), ProtocolError> {
        let persona_id = match persona_id {
            Some(p) => p,
            None => self.find_persona_for_session(&session_id)?,
        };
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona_id)?;
        // Refresh store cache entry if needed.
        inner.stores.insert(persona_id.clone(), Arc::clone(&store));
        store.get_session(&session_id).map_err(store_proto_err)?;
        let view = self.build_session_view_locked(&inner, &persona_id, &store, &session_id)?;
        let events = store.read_session_events(&session_id).map_err(store_proto_err)?;
        let latest = events.last().map(|e| e.rev).unwrap_or(0);
        let key = (persona_id.clone(), session_id.clone());
        let entry = inner.last_published.entry(key).or_insert(0);
        if *entry < latest {
            *entry = latest;
        }
        let (replay, gap) = match since_rev {
            None => (Vec::new(), false),
            Some(n) if n > latest => (Vec::new(), true),
            Some(n) => (
                events.into_iter().filter(|e| e.rev > n).collect::<Vec<_>>(),
                false,
            ),
        };
        let attachment = Attachment {
            persona_id,
            session_id,
            last_sent_rev: latest,
        };
        Ok((attachment, view, replay, gap))
    }

    pub fn process_client_message(
        self: &Arc<Self>,
        message: ClientMessage,
        attachment: &mut Option<Attachment>,
        conn_id: &str,
    ) -> Vec<ServerMessage> {
        if message.version() != PROTOCOL_VERSION {
            return vec![ServerMessage::error(
                None,
                "unsupported_version",
                format!(
                    "protocol version {} is unsupported (expected {})",
                    message.version(),
                    PROTOCOL_VERSION
                ),
            )];
        }
        match message {
            ClientMessage::Hello { client, .. } => {
                self.log(
                    LogLevel::Info,
                    "gateway",
                    "connection.hello",
                    None,
                    None,
                    vec![
                        ("conn_id", json!(conn_id)),
                        ("client", json!(client)),
                    ],
                );
                vec![ServerMessage::hello()]
            }
            ClientMessage::Attach {
                request_id,
                persona_id,
                session_id,
                since_rev,
                ..
            } => match self.handle_attach(persona_id, session_id, since_rev) {
                Ok((att, view, replay, gap)) => {
                    self.log(
                        LogLevel::Info,
                        "gateway",
                        "session.attached",
                        Some(&att.persona_id),
                        Some(&att.session_id),
                        vec![
                            ("request_id", json!(request_id)),
                            ("conn_id", json!(conn_id)),
                            ("since_rev", json!(since_rev)),
                            ("replay_count", json!(replay.len())),
                            ("gap", json!(gap)),
                        ],
                    );
                    *attachment = Some(att);
                    vec![ServerMessage::Attached {
                        v: PROTOCOL_VERSION,
                        request_id,
                        view,
                        replay,
                        gap,
                    }]
                }
                Err(err) => vec![ServerMessage::error(Some(request_id), err.code, err.message)],
            },
            ClientMessage::Command {
                request_id,
                persona_id,
                session_id,
                command,
                ..
            } => {
                let ctx = match attachment.as_ref() {
                    Some(att) => {
                        if let Some(p) = &persona_id {
                            if p != &att.persona_id {
                                return vec![ServerMessage::error(
                                    Some(request_id),
                                    "session_locked",
                                    format!(
                                        "connection is locked to persona {} (requested {p})",
                                        att.persona_id
                                    ),
                                )];
                            }
                        }
                        if let Some(s) = &session_id {
                            if s != &att.session_id {
                                return vec![ServerMessage::error(
                                    Some(request_id),
                                    "session_locked",
                                    format!(
                                        "connection is locked to session {} (requested {s}); use session.switch",
                                        att.session_id
                                    ),
                                )];
                            }
                        }
                        CmdContext {
                            persona_id: Some(att.persona_id.clone()),
                            session_id: Some(att.session_id.clone()),
                        }
                    }
                    None => CmdContext {
                        persona_id,
                        session_id,
                    },
                };
                self.log(
                    LogLevel::Info,
                    "gateway",
                    "command.received",
                    ctx.persona_id.as_deref(),
                    ctx.session_id.as_deref(),
                    vec![
                        ("request_id", json!(request_id)),
                        ("conn_id", json!(conn_id)),
                        ("command", json!(format!("{command:?}").split(' ').next().unwrap_or("command"))),
                    ],
                );
                match self.handle_command(command, ctx, attachment, conn_id, &request_id) {
                    Ok(result) => vec![ServerMessage::result(request_id, result)],
                    Err(err) => {
                        self.log(
                            LogLevel::Warn,
                            "gateway",
                            "command.failed",
                            None,
                            None,
                            vec![
                                ("request_id", json!(request_id)),
                                ("conn_id", json!(conn_id)),
                                ("code", json!(err.code)),
                                ("error", json!(err.message)),
                            ],
                        );
                        vec![ServerMessage::error(Some(request_id), err.code, err.message)]
                    }
                }
            }
        }
    }

    fn ctx_session(&self, ctx: &CmdContext) -> Result<(String, String), ProtocolError> {
        match (&ctx.persona_id, &ctx.session_id) {
            (Some(p), Some(s)) => Ok((p.clone(), s.clone())),
            _ => Err(proto_err(
                "not_attached",
                "command requires an attached session",
            )),
        }
    }

    fn publish_after_locked(
        &self,
        inner: &mut GatewayInner,
        persona_id: &str,
        sessions: &[String],
    ) -> Result<(), ProtocolError> {
        for session in sessions {
            self.publish_locked(inner, persona_id, session)?;
        }
        Ok(())
    }

    fn handle_command(
        self: &Arc<Self>,
        command: Command,
        ctx: CmdContext,
        attachment: &mut Option<Attachment>,
        conn_id: &str,
        request_id: &str,
    ) -> Result<Value, ProtocolError> {
        match command {
            Command::PersonaCreate {
                persona_id,
                display_name,
                defaults,
            } => {
                let mut inner = self.lock_inner()?;
                let defaults = defaults.unwrap_or_else(|| json!({}));
                let store = create_persona(
                    &self.paths,
                    &persona_id,
                    display_name.as_deref(),
                    defaults,
                )
                .map_err(store_proto_err)?;
                inner
                    .stores
                    .insert(persona_id.clone(), Arc::new(store));
                drop(inner);
                let info = inspect_persona(&self.paths, &persona_id).map_err(store_proto_err)?;
                self.log(
                    LogLevel::Info,
                    "gateway",
                    "persona.created",
                    Some(&persona_id),
                    None,
                    vec![("request_id", json!(request_id))],
                );
                serde_json::to_value(info)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::PersonaList => {
                let personas = list_personas(&self.paths).map_err(store_proto_err)?;
                serde_json::to_value(personas)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::PersonaShow { persona_id } => {
                let info = inspect_persona(&self.paths, &persona_id).map_err(store_proto_err)?;
                serde_json::to_value(info)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SessionCreate {
                persona_id,
                session_id,
                display_name,
                kind,
                owned_chat_session_id,
                system_text,
                turn_suffix_text,
                metadata,
            } => {
                let mut inner = self.lock_inner()?;
                let store = self.open_store_locked(&mut inner, &persona_id)?;
                let kind = match kind.as_deref() {
                    None => SessionKind::Chat,
                    Some(value) => SessionKind::parse(value).map_err(store_proto_err)?,
                };
                let mut req = CreateSessionRequest::new(
                    session_id.clone(),
                    display_name.unwrap_or_else(|| session_id.clone()),
                );
                req.kind = kind;
                req.owned_chat_session_id = owned_chat_session_id;
                req.system_text = system_text;
                req.turn_suffix_text = turn_suffix_text;
                req.metadata = metadata.unwrap_or_default();
                let record = store.create_session(req).map_err(store_proto_err)?;
                self.publish_locked(&mut inner, &persona_id, &session_id)?;
                drop(inner);
                self.log(
                    LogLevel::Info,
                    "gateway",
                    "session.created",
                    Some(&persona_id),
                    Some(&session_id),
                    vec![("request_id", json!(request_id))],
                );
                serde_json::to_value(record)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SessionList { persona_id } => {
                let mut inner = self.lock_inner()?;
                let store = self.open_store_locked(&mut inner, &persona_id)?;
                let sessions = store.list_sessions().map_err(store_proto_err)?;
                serde_json::to_value(sessions)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SessionShow {
                persona_id,
                session_id,
            } => {
                let inner = self.lock_inner()?;
                let store = match inner.stores.get(&persona_id) {
                    Some(s) => Arc::clone(s),
                    None => Arc::new(open_persona(&self.paths, &persona_id).map_err(store_proto_err)?),
                };
                let view = self.build_session_view_locked(&inner, &persona_id, &store, &session_id)?;
                serde_json::to_value(view)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SessionFork {
                persona_id,
                source_session_id,
                new_session_id,
                display_name,
                context_rev,
                system_text,
                turn_suffix_text,
                metadata,
            } => {
                let mut inner = self.lock_inner()?;
                let store = self.open_store_locked(&mut inner, &persona_id)?;
                let req = ForkSessionRequest {
                    source_session_id,
                    new_session_id: new_session_id.clone(),
                    display_name: display_name.unwrap_or_else(|| new_session_id.clone()),
                    context_rev,
                    system_text,
                    turn_suffix_text,
                    metadata: metadata.unwrap_or_default(),
                };
                let record = store.fork_session(req, None).map_err(store_proto_err)?;
                self.publish_locked(&mut inner, &persona_id, &new_session_id)?;
                serde_json::to_value(record)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SessionBootstrap {
                persona_id,
                new_session_id,
                display_name,
                kind,
                seed_kind,
                summary_text,
                system_text,
                turn_suffix_text,
                metadata,
            } => {
                let mut inner = self.lock_inner()?;
                let store = self.open_store_locked(&mut inner, &persona_id)?;
                let kind = match kind.as_deref() {
                    None => SessionKind::Chat,
                    Some(value) => SessionKind::parse(value).map_err(store_proto_err)?,
                };
                let seed = match seed_kind.as_deref().unwrap_or("context_blob") {
                    "context_blob" => BootstrapSeed::ContextBlob {
                        summary_text,
                        metadata: metadata.clone().unwrap_or_default(),
                    },
                    "summary" => BootstrapSeed::Summary {
                        summary_text,
                        metadata: metadata.clone().unwrap_or_default(),
                    },
                    "empty" => BootstrapSeed::Empty,
                    other => {
                        return Err(proto_err(
                            "invalid_request",
                            format!("invalid seed_kind {other:?}"),
                        ));
                    }
                };
                let req = BootstrapSessionRequest {
                    new_session_id: new_session_id.clone(),
                    display_name: display_name.unwrap_or_else(|| new_session_id.clone()),
                    kind,
                    owned_chat_session_id: None,
                    seed,
                    system_text,
                    turn_suffix_text,
                    metadata: metadata.unwrap_or_default(),
                };
                let record = store.bootstrap_session(req).map_err(store_proto_err)?;
                self.publish_locked(&mut inner, &persona_id, &new_session_id)?;
                serde_json::to_value(record)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SessionSwitch {
                session_id,
                persona_id,
                surface_id,
            } => {
                let target_persona = persona_id
                    .or_else(|| ctx.persona_id.clone())
                    .ok_or_else(|| proto_err("not_attached", "session.switch requires persona_id or attachment"))?;
                if let Some(att) = attachment.as_ref() {
                    if att.session_id != session_id {
                        let active = {
                            let inner = self.lock_inner()?;
                            inner
                                .sessions
                                .get(&(att.persona_id.clone(), att.session_id.clone()))
                                .map(|rt| rt.active_turn.is_some() || !rt.state.is_idle())
                                .unwrap_or(false)
                        };
                        if active {
                            // Finish the current turn cleanly (or cancel first),
                            // then apply the surface/connection switch at Idle.
                            return self.request_session_switch_pending(
                                &target_persona,
                                &att.session_id,
                                &session_id,
                                surface_id.as_deref(),
                                Some(conn_id),
                            );
                        }
                    }
                }
                let mut inner = self.lock_inner()?;
                let store = self.open_store_locked(&mut inner, &target_persona)?;
                store.get_session(&session_id).map_err(store_proto_err)?;
                let mut publish_sessions = vec![session_id.clone()];
                if let Some(att) = attachment.as_ref() {
                    if att.session_id != session_id {
                        publish_sessions.push(att.session_id.clone());
                    }
                }
                if let Some(surface) = surface_id.as_deref() {
                    let (_, sessions) = self.bind_surface_locked(
                        &mut inner,
                        &target_persona,
                        surface,
                        &session_id,
                        None,
                        None,
                        request_id,
                    )?;
                    for (p, s) in sessions {
                        if p == target_persona {
                            publish_sessions.push(s);
                        }
                    }
                }
                publish_sessions.sort();
                publish_sessions.dedup();
                self.publish_after_locked(&mut inner, &target_persona, &publish_sessions)?;
                let view = self.build_session_view_locked(&inner, &target_persona, &store, &session_id)?;
                if attachment.is_some() {
                    *attachment = Some(Attachment {
                        persona_id: target_persona.clone(),
                        session_id: session_id.clone(),
                        last_sent_rev: view.rev,
                    });
                }
                drop(inner);
                self.log(
                    LogLevel::Info,
                    "gateway",
                    "session.switched",
                    Some(&target_persona),
                    Some(&session_id),
                    vec![
                        ("request_id", json!(request_id)),
                        ("conn_id", json!(conn_id)),
                    ],
                );
                serde_json::to_value(view)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::Snapshot => {
                let (persona, session) = self.ctx_session(&ctx)?;
                let inner = self.lock_inner()?;
                let store = inner
                    .stores
                    .get(&persona)
                    .cloned()
                    .or_else(|| open_persona(&self.paths, &persona).ok().map(Arc::new))
                    .ok_or_else(|| proto_err("not_found", format!("persona {persona} not found")))?;
                let view = self.build_session_view_locked(&inner, &persona, &store, &session)?;
                serde_json::to_value(view)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SurfaceBind {
                surface_id,
                modality,
                owner_agent,
                session_id,
            } => {
                let (persona, attached_session) = self.ctx_session(&ctx)?;
                let target = session_id.unwrap_or(attached_session);
                let mut inner = self.lock_inner()?;
                let (record, sessions) = self.bind_surface_locked(
                    &mut inner,
                    &persona,
                    &surface_id,
                    &target,
                    modality.as_deref(),
                    owner_agent.as_deref(),
                    request_id,
                )?;
                self.publish_after_locked(
                    &mut inner,
                    &persona,
                    &sessions.into_iter().map(|(_, s)| s).collect::<Vec<_>>(),
                )?;
                serde_json::to_value(record)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SurfaceList => {
                let mut inner = self.lock_inner()?;
                let persona = if let Some(p) = &ctx.persona_id {
                    p.clone()
                } else {
                    // List surfaces across all personas and return flat list.
                    let mut all = Vec::new();
                    for summary in list_personas(&self.paths).map_err(store_proto_err)? {
                        if !summary.schema_ok {
                            continue;
                        }
                        if let Ok(store) = self.open_store_locked(&mut inner, &summary.persona_id) {
                            if let Ok(surfaces) = store.list_surfaces() {
                                all.extend(surfaces);
                            }
                        }
                    }
                    return serde_json::to_value(all)
                        .map_err(|e| proto_err("internal", format!("serialize: {e}")));
                };
                let store = self.open_store_locked(&mut inner, &persona)?;
                let surfaces = store.list_surfaces().map_err(store_proto_err)?;
                serde_json::to_value(surfaces)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::CaptureBegin {
                surface_id,
                sample_rate,
                channels,
            } => self.capture_begin(&ctx, &surface_id, sample_rate, channels, request_id, conn_id),
            Command::CaptureAppend {
                utterance_id,
                pcm_base64,
            } => self.capture_append(&ctx, &utterance_id, &pcm_base64),
            Command::CaptureCommit { utterance_id } => self.capture_commit(&ctx, &utterance_id),
            Command::CaptureAbort {
                utterance_id,
                reason,
            } => self.capture_abort(&ctx, &utterance_id, reason.as_deref().unwrap_or("user")),
            Command::CaptureUpload {
                surface_id,
                audio_base64,
                media_type,
                sample_rate,
                channels,
            } => self.capture_upload(
                &ctx,
                &surface_id,
                &audio_base64,
                media_type.as_deref(),
                sample_rate,
                channels,
                request_id,
            ),
            Command::TranscriptList { utterance_id } => {
                let (persona, session) = self.ctx_session(&ctx)?;
                let inner = self.lock_inner()?;
                let store = inner
                    .stores
                    .get(&persona)
                    .cloned()
                    .or_else(|| open_persona(&self.paths, &persona).ok().map(Arc::new))
                    .ok_or_else(|| proto_err("not_found", format!("persona {persona} not found")))?;
                let utterance = store.get_utterance(&utterance_id).map_err(store_proto_err)?;
                if utterance.session_id != session {
                    return Err(proto_err(
                        "not_found",
                        format!("utterance {utterance_id} does not belong to session {session}"),
                    ));
                }
                let revisions = store
                    .list_transcript_revisions(&utterance_id)
                    .map_err(store_proto_err)?;
                serde_json::to_value(json!({
                    "utterance": utterance,
                    "revisions": revisions,
                    "selected_revision_id": utterance.selected_revision_id,
                }))
                .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::TranscriptQuality {
                utterance_id,
                language,
            } => self.transcript_quality(&ctx, &utterance_id, language),
            Command::TranscriptSelect {
                utterance_id,
                revision_id,
            } => self.transcript_select(&ctx, &utterance_id, &revision_id),
            Command::QueueList { session_id } => self.queue_list(&ctx, session_id.as_deref()),
            Command::QueueEnqueue {
                utterance_id,
                kind,
                coalesce_group,
                cancel_group,
            } => self.queue_enqueue(
                &ctx,
                &utterance_id,
                kind.as_deref(),
                coalesce_group,
                cancel_group,
            ),
            Command::QueueCoalesce {
                coalesce_group,
                reason,
                session_id,
            } => self.queue_coalesce(&ctx, &coalesce_group, reason.as_deref(), session_id.as_deref()),
            Command::QueueCancelGroup {
                cancel_group,
                reason,
                session_id,
            } => self.queue_cancel_group(&ctx, &cancel_group, reason.as_deref(), session_id.as_deref()),
            Command::QueueCancelEntry { entry_id, reason } => {
                self.queue_cancel_entry(&ctx, &entry_id, reason.as_deref())
            }
            Command::QueueActivate { session_id } => {
                self.queue_activate(&ctx, session_id.as_deref())
            }
            Command::AsrJobs { session_id } => self.asr_jobs(&ctx, session_id.as_deref()),
            Command::AsrCancel { job_id, reason } => {
                self.asr_cancel(&ctx, &job_id, reason.as_deref().unwrap_or("user"))
            }
            Command::TurnText {
                text,
                surface_id,
                coalesce_group,
                cancel_group,
            } => {
                let (persona, session) = self.ctx_session(&ctx)?;
                self.submit_turn_text(
                    &persona,
                    &session,
                    &text,
                    surface_id.as_deref(),
                    coalesce_group,
                    cancel_group,
                )
            }
            Command::TurnCancel {
                reason,
                cancel_queued_group,
            } => {
                let (persona, session) = self.ctx_session(&ctx)?;
                self.request_turn_cancel(
                    &persona,
                    &session,
                    reason.as_deref().unwrap_or("user"),
                    cancel_queued_group.unwrap_or(false),
                )
            }
            Command::Interrupt {
                reason,
                cancel_queued_group,
            } => {
                let (persona, session) = self.ctx_session(&ctx)?;
                self.handle_interrupt(
                    &persona,
                    &session,
                    reason.as_deref().unwrap_or("interrupt"),
                    cancel_queued_group.unwrap_or(false),
                )
            }
            Command::BargeIn {
                text,
                utterance_id,
                audio_base64,
                media_type,
                surface_id,
                sample_rate,
                channels,
                reason,
                cancel_queued_group,
                cancel_group,
            } => {
                let (persona, session) = self.ctx_session(&ctx)?;
                self.submit_barge_in(
                    &persona,
                    &session,
                    crate::daemons::session::BargeInInput {
                        text,
                        utterance_id,
                        audio_base64,
                        media_type,
                        surface_id,
                        sample_rate,
                        channels,
                        reason,
                        cancel_queued_group: cancel_queued_group.unwrap_or(false),
                        cancel_group,
                    },
                )
            }
            Command::FeedbackList => {
                let persona = ctx
                    .persona_id
                    .clone()
                    .ok_or_else(|| proto_err("not_attached", "feedback_list requires persona context"))?;
                let store = self.open_persona_store(&persona)?;
                let catalog = crate::daemons::session::load_feedback_catalog(&store)
                    .map_err(|e| proto_err("store_error", e))?;
                serde_json::to_value(catalog)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::FeedbackSet {
                cue_id,
                spoken_text,
                display_text,
                channels,
                earcon_id,
                voice,
            } => {
                let persona = ctx
                    .persona_id
                    .clone()
                    .ok_or_else(|| proto_err("not_attached", "feedback_set requires persona context"))?;
                let input = crate::daemons::session::feedback_cue_to_input(
                    cue_id,
                    spoken_text,
                    display_text,
                    channels.as_deref(),
                    earcon_id,
                    voice,
                )
                .map_err(|e| proto_err("invalid_request", e))?;
                let store = self.open_persona_store(&persona)?;
                let cue = store.set_feedback_cue(input).map_err(store_proto_err)?;
                self.log(
                    LogLevel::Info,
                    "gateway",
                    "feedback.updated",
                    Some(&persona),
                    None,
                    vec![("cue_id", json!(cue.cue_id))],
                );
                serde_json::to_value(cue)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::FeedbackDelete { cue_id } => {
                let persona = ctx
                    .persona_id
                    .clone()
                    .ok_or_else(|| proto_err("not_attached", "feedback_delete requires persona context"))?;
                let store = self.open_persona_store(&persona)?;
                let deleted = store.delete_feedback_cue(&cue_id).map_err(store_proto_err)?;
                Ok(json!({"cue_id": cue_id, "deleted": deleted}))
            }
            Command::EarconList => {
                let earcons = crate::core::builtin_earcons();
                serde_json::to_value(earcons)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::SessionSettings { voice, turn_signal } => {
                let (persona, session) = self.ctx_session(&ctx)?;
                if let Some(value) = &voice {
                    if !value.is_null() {
                        let directive: crate::control::VoiceDirective =
                            serde_json::from_value(value.clone())
                                .map_err(|e| proto_err("invalid_request", format!("invalid voice: {e}")))?;
                        crate::core::validate_voice_directive(&directive)
                            .map_err(|e| proto_err("invalid_request", e))?;
                    }
                }
                if let Some(value) = &turn_signal {
                    if !value.is_null() {
                        let _signal: crate::loom::TurnSignal =
                            serde_json::from_value(value.clone())
                                .map_err(|e| proto_err("invalid_request", format!("invalid turn_signal: {e}")))?;
                    }
                }
                let mut inner = self.lock_inner()?;
                let store = self.open_store_locked(&mut inner, &persona)?;
                let record = store.get_session(&session).map_err(store_proto_err)?;
                let mut metadata = record.metadata.clone();
                if let Some(value) = voice {
                    if value.is_null() {
                        metadata.remove("voice");
                    } else {
                        metadata.insert("voice".to_string(), value);
                    }
                }
                if let Some(value) = turn_signal {
                    if value.is_null() {
                        metadata.remove("turn_signal");
                    } else {
                        metadata.insert("turn_signal".to_string(), value);
                    }
                }
                store
                    .update_session_metadata(&session, &metadata)
                    .map_err(store_proto_err)?;
                self.publish_locked(&mut inner, &persona, &session)?;
                let view = self.build_session_view_locked(&inner, &persona, &store, &session)?;
                drop(inner);
                serde_json::to_value(view)
                    .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
            Command::ContextCompact { mode } => {
                let (persona, session) = self.ctx_session(&ctx)?;
                self.start_admin_compaction(&persona, &session, mode.as_deref())
            }
            Command::LogTail { limit } => {
                let limit = limit.unwrap_or(50).min(500);
                let path = self.paths.daemon_log();
                let text = std::fs::read_to_string(&path).unwrap_or_default();
                let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
                let start = lines.len().saturating_sub(limit);
                let records: Vec<Value> = lines[start..]
                    .iter()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap_or_else(|_| json!({"raw": line})))
                    .collect();
                Ok(json!({"path": path.display().to_string(), "records": records}))
            }
            Command::ContextStats => {
                let (persona, session) = self.ctx_session(&ctx)?;
                let inner = self.lock_inner()?;
                let store = match inner.stores.get(&persona) {
                    Some(s) => Arc::clone(s),
                    None => Arc::new(open_persona(&self.paths, &persona).map_err(store_proto_err)?),
                };
                let record = store.get_session(&session).map_err(store_proto_err)?;
                let revisions = store.list_context_revisions(&session).map_err(store_proto_err)?;
                let cache_state = self
                    .cache
                    .state(&crate::daemons::session::cache_scope_id(&persona, &session));
                let runtime = inner.sessions.get(&(persona.clone(), session.clone()));
                let state_phase = runtime.map(|r| r.state.phase()).unwrap_or("idle");
                let last_usage = runtime.and_then(|r| r.last_usage.clone());
                let pending_switch = runtime
                    .and_then(|r| r.pending_switch.as_ref().map(|p| p.to_session_id.clone()));
                let pending_barge_in = runtime.and_then(|r| r.pending_barge_in.as_ref().map(|pb| json!({
                    "barge_in_id": pb.barge_in_id,
                    "utterance_id": pb.utterance_id,
                    "entry_id": pb.entry_id,
                    "source": pb.source,
                })));
                let compaction_active = runtime.and_then(|r| r.compaction_active.as_ref().map(|a| json!({
                    "kind": a.kind,
                    "trigger": a.trigger,
                    "stage": a.stage,
                    "started_at": a.started_at,
                    "pre_tokens": a.pre_tokens,
                })));
                let last_compaction = runtime.and_then(|r| r.last_compaction.clone());
                let compaction_stats = serde_json::to_value(&inner.compaction_stats).unwrap_or(Value::Null);
                serde_json::to_value(json!({
                    "persona_id": persona,
                    "session_id": session,
                    "context_rev": record.context_rev,
                    "loom_checkpoint": record.loom_checkpoint,
                    "last_context_tokens": record.last_context_tokens,
                    "state_phase": state_phase,
                    "pending_switch": pending_switch,
                    "pending_barge_in": pending_barge_in,
                    "compaction_active": compaction_active,
                    "last_compaction": last_compaction,
                    "compaction_stats": compaction_stats,
                    "last_usage": last_usage,
                    "cache": cache_state.map(|s| json!({
                        "session_id": session,
                        "session_key": s.session_key,
                        "context_rev": s.context_rev,
                        "last_good_checkpoint": s.last_good_checkpoint,
                        "last_good_position": s.last_good_position,
                        "status": match s.status {
                            crate::loom::CacheStatus::Ready => json!("ready"),
                            crate::loom::CacheStatus::RebuildingContext { reason } => json!({"rebuilding_context": {"reason": reason}}),
                        },
                    })),
                    "context_revisions": revisions,
                    "thresholds": {
                        "max_tokens": self.config.context.max_tokens,
                        "soft_ratio": self.config.context.soft_ratio,
                        "hard_ratio": self.config.context.hard_ratio,
                        "soft_threshold_tokens": self.config.context.soft_threshold_tokens(),
                        "hard_threshold_tokens": self.config.context.hard_threshold_tokens(),
                        "output_headroom_tokens": self.config.context.output_headroom_tokens,
                    },
                }))
                .map_err(|e| proto_err("internal", format!("serialize: {e}")))
            }
        }
    }

    fn resolve_session_arg(
        &self,
        ctx: &CmdContext,
        explicit: Option<&str>,
    ) -> Result<(String, String), ProtocolError> {
        if let (Some(p), Some(s)) = (&ctx.persona_id, &ctx.session_id) {
            if let Some(explicit) = explicit {
                if explicit != s {
                    return Err(proto_err(
                        "session_locked",
                        format!("connection is locked to session {s} (requested {explicit})"),
                    ));
                }
            }
            return Ok((p.clone(), s.clone()));
        }
        let session = explicit
            .or(ctx.session_id.as_deref())
            .ok_or_else(|| proto_err("not_attached", "command requires session_id"))?;
        let persona = match &ctx.persona_id {
            Some(p) => p.clone(),
            None => self.find_persona_for_session(session)?,
        };
        Ok((persona, session.to_string()))
    }

    pub(crate) fn require_surface_bound(
        store: &PersonaStore,
        surface_id: &str,
        session_id: &str,
    ) -> Result<SurfaceRecord, ProtocolError> {
        let surface = store.get_surface(surface_id).map_err(store_proto_err)?;
        if surface.bound_session_id.as_deref() != Some(session_id) {
            return Err(proto_err(
                "surface_not_bound",
                format!(
                    "surface {surface_id} is bound to {:?}, not {session_id}",
                    surface.bound_session_id
                ),
            ));
        }
        Ok(surface)
    }

    fn capture_begin(
        self: &Arc<Self>,
        ctx: &CmdContext,
        surface_id: &str,
        sample_rate: u32,
        channels: u16,
        request_id: &str,
        conn_id: &str,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        if sample_rate == 0 || sample_rate > 192_000 || channels == 0 || channels > 2 {
            return Err(proto_err(
                "invalid_request",
                "invalid capture geometry (sample_rate 1-192000, channels 1-2)",
            ));
        }
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        Self::require_surface_bound(&store, surface_id, &session)?;
        let surface_state = self.surface_state_locked(&mut inner, &store, &persona, surface_id)?;
        if matches!(surface_state, SurfaceState::Switching { .. }) {
            return Err(proto_err(
                "surface_switching",
                format!("surface {surface_id} is switching sessions; wait for the switch to complete"),
            ));
        }
        let surf_key = (persona.clone(), surface_id.to_string());
        if let Some(existing) = inner.surface_capture.get(&surf_key) {
            if inner.captures.contains_key(existing) {
                return Err(proto_err(
                    "capture_active",
                    format!("surface {surface_id} already has active capture {existing}"),
                ));
            }
        }
        let utterance_id = format!("utt-{}", Uuid::new_v4());
        let now = now_rfc3339();
        let mut draft = NewUtterance::new(utterance_id.clone(), session.clone());
        draft.surface_id = Some(surface_id.to_string());
        draft.sample_rate = Some(sample_rate);
        draft.channels = Some(channels);
        draft.status = Some(UtteranceStatus::Draft);
        let mut meta = Map::new();
        meta.insert("capture_started_at".to_string(), json!(now));
        draft.metadata = meta;
        store.create_utterance(draft).map_err(store_proto_err)?;

        let step = CaptureMachine.step(
            &CaptureState::Idle,
            CaptureEvent::Begin {
                utterance_id: utterance_id.clone(),
                session_id: session.clone(),
                surface_id: surface_id.to_string(),
            },
            &(),
        );
        let state = match step {
            StepResult::Transitioned(t) => t.next,
            StepResult::Rejected { reject, .. } => {
                return Err(proto_err("invalid_state", format!("{reject:?}")));
            }
        };
        let tmp_dir = ensure_private_dir(
            &self
                .paths
                .persona_audio_dir(&persona)
                .join(".tmp"),
        )
        .map_err(|e| GatewayError::Config(e.to_string()))
        .map_err(|e| proto_err("internal", e.to_string()))?;
        let _ = tmp_dir;
        let temp_path = self
            .paths
            .persona_audio_dir(&persona)
            .join(".tmp")
            .join(format!("{utterance_id}.pcm"));
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .write(true)
            .mode_private()
            .open(&temp_path)
            .map_err(|e| proto_err("internal", format!("cannot create capture temp file: {e}")))?;
        drop(file);
        inner.captures.insert(
            utterance_id.clone(),
            CaptureRuntime {
                persona_id: persona.clone(),
                session_id: session.clone(),
                surface_id: surface_id.to_string(),
                owner_conn_id: conn_id.to_string(),
                utterance_id: utterance_id.clone(),
                temp_path,
                sample_rate,
                channels,
                state,
                started_at: now,
            },
        );
        inner.surface_capture.insert(surf_key, utterance_id.clone());
        store
            .append_session_event(
                &session,
                "capture.started",
                json!({
                    "utterance_id": utterance_id,
                    "surface_id": surface_id,
                    "sample_rate": sample_rate,
                    "channels": channels,
                    "request_id": request_id,
                }),
            )
            .map_err(store_proto_err)?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        let timeout = self.options.capture_timeout;
        let gw = Arc::clone(self);
        let timeout_persona = persona.clone();
        let timeout_surface = surface_id.to_string();
        let timeout_utt = utterance_id.clone();
        tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            gw.timeout_capture(&timeout_persona, &timeout_surface, &timeout_utt);
        });
        self.log(
            LogLevel::Info,
            "capture",
            "capture.started",
            Some(&persona),
            Some(&session),
            vec![
                ("utterance_id", json!(utterance_id)),
                ("surface_id", json!(surface_id)),
                ("request_id", json!(request_id)),
            ],
        );
        Ok(json!({
            "utterance_id": utterance_id,
            "session_id": session,
            "surface_id": surface_id,
            "sample_rate": sample_rate,
            "channels": channels,
        }))
    }

    fn capture_append(
        &self,
        ctx: &CmdContext,
        utterance_id: &str,
        pcm_base64: &str,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(pcm_base64)
            .map_err(|e| proto_err("invalid_request", format!("invalid base64 PCM: {e}")))?;
        if bytes.is_empty() {
            return Err(proto_err("invalid_request", "empty PCM chunk"));
        }
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        let capture = inner
            .captures
            .get_mut(utterance_id)
            .ok_or_else(|| proto_err("not_found", format!("capture {utterance_id} not found")))?;
        if capture.persona_id != persona || capture.session_id != session {
            return Err(proto_err(
                "session_locked",
                "capture does not belong to attached session",
            ));
        }
        let current_bytes = match &capture.state {
            CaptureState::Capturing { bytes, .. } => *bytes,
            _ => 0,
        };
        let next_total = current_bytes.saturating_add(bytes.len() as u64);
        if next_total > self.options.max_capture_bytes as u64 {
            return Err(proto_err(
                "capture_too_large",
                format!("capture exceeds {} bytes", self.options.max_capture_bytes),
            ));
        }
        let step = CaptureMachine.step(
            &capture.state,
            CaptureEvent::Append {
                utterance_id: utterance_id.to_string(),
                bytes: bytes.len() as u64,
            },
            &(),
        );
        let new_state = match step {
            StepResult::Transitioned(t) => t.next,
            StepResult::Rejected { reject, .. } => {
                return Err(proto_err("invalid_state", format!("{reject:?}")));
            }
        };
        let temp_path = capture.temp_path.clone();
        let mut file = OpenOptions::new()
            .append(true)
            .open(&temp_path)
            .map_err(|e| proto_err("internal", format!("cannot append capture: {e}")))?;
        file.write_all(&bytes)
            .map_err(|e| proto_err("internal", format!("cannot write capture: {e}")))?;
        capture.state = new_state;
        let total = match &capture.state {
            CaptureState::Capturing { bytes, .. } => *bytes,
            _ => next_total,
        };
        let surface_id = capture.surface_id.clone();
        drop(inner);
        let _ = store;
        let _ = surface_id;
        Ok(json!({
            "utterance_id": utterance_id,
            "bytes_written": bytes.len(),
            "total_bytes": total,
        }))
    }

    fn abort_capture_locked(
        &self,
        inner: &mut GatewayInner,
        persona_id: &str,
        utterance_id: &str,
        event: CaptureEvent,
    ) -> Result<Option<Value>, ProtocolError> {
        let Some(capture) = inner.captures.get(utterance_id) else {
            return Err(proto_err("not_found", format!("capture {utterance_id} not found")));
        };
        let state = capture.state.clone();
        let step = CaptureMachine.step(&state, event, &());
        let (next_state, actions) = match step {
            StepResult::Transitioned(t) => (t.next, t.actions),
            StepResult::Rejected { reject, .. } => {
                return Err(proto_err("invalid_state", format!("{reject:?}")));
            }
        };
        let surface_id = capture.surface_id.clone();
        let session_id = capture.session_id.clone();
        let persona = capture.persona_id.clone();
        let temp_path = capture.temp_path.clone();
        let store = self.open_store_locked(inner, &persona)?;
        for action in actions {
            match action {
                CaptureAction::CleanupTemp { .. } => {
                    let _ = fs::remove_file(&temp_path);
                }
                CaptureAction::PersistAborted { utterance_id, .. } => {
                    let _ = store.set_utterance_status(&utterance_id, UtteranceStatus::Aborted);
                }
                CaptureAction::PersistFailed { utterance_id, .. } => {
                    let _ = store.set_utterance_status(&utterance_id, UtteranceStatus::Failed);
                }
                CaptureAction::EmitEvent {
                    event: event_type,
                    utterance_id: utt,
                    reason,
                } => {
                    store
                        .append_session_event(
                            &session_id,
                            event_type,
                            json!({
                                "utterance_id": utt,
                                "surface_id": surface_id,
                                "reason": reason,
                            }),
                        )
                        .map_err(store_proto_err)?;
                }
                _ => {}
            }
        }
        let _ = next_state;
        inner.captures.remove(utterance_id);
        let surf_key = (persona.clone(), surface_id.clone());
        if inner.surface_capture.get(&surf_key).map(String::as_str) == Some(utterance_id) {
            inner.surface_capture.remove(&surf_key);
        }
        self.publish_locked(inner, &persona, &session_id)?;
        let _ = persona_id;
        Ok(Some(json!({
            "utterance_id": utterance_id,
            "status": "aborted",
        })))
    }

    fn capture_abort(
        &self,
        ctx: &CmdContext,
        utterance_id: &str,
        reason: &str,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        let mut inner = self.lock_inner()?;
        let capture = inner
            .captures
            .get(utterance_id)
            .ok_or_else(|| proto_err("not_found", format!("capture {utterance_id} not found")))?;
        if capture.persona_id != persona || capture.session_id != session {
            return Err(proto_err("session_locked", "capture belongs to another session"));
        }
        self.abort_capture_locked(
            &mut inner,
            &persona,
            utterance_id,
            CaptureEvent::Abort {
                utterance_id: utterance_id.to_string(),
                reason: reason.to_string(),
            },
        )?
        .ok_or_else(|| proto_err("invalid_state", "could not abort capture"))
    }

    fn timeout_capture(self: &Arc<Self>, persona_id: &str, surface_id: &str, utterance_id: &str) {
        let Ok(mut inner) = self.lock_inner() else {
            return;
        };
        let still_active = inner
            .captures
            .get(utterance_id)
            .map(|c| matches!(c.state, CaptureState::Capturing { .. }))
            .unwrap_or(false);
        if !still_active {
            return;
        }
        let _ = surface_id;
        let _ = self.abort_capture_locked(
            &mut inner,
            persona_id,
            utterance_id,
            CaptureEvent::Timeout {
                utterance_id: utterance_id.to_string(),
            },
        );
        self.log(
            LogLevel::Warn,
            "capture",
            "capture.timeout",
            Some(persona_id),
            None,
            vec![("utterance_id", json!(utterance_id))],
        );
    }

    pub(crate) fn disconnect_connection(&self, conn_id: &str) {
        let Ok(mut inner) = self.lock_inner() else {
            return;
        };
        let owned: Vec<(String, String, String)> = inner
            .captures
            .values()
            .filter(|c| c.owner_conn_id == conn_id)
            .map(|c| (c.persona_id.clone(), c.utterance_id.clone(), c.session_id.clone()))
            .collect();
        for (persona, utterance_id, session) in owned {
            let _ = self.abort_capture_locked(
                &mut inner,
                &persona,
                &utterance_id,
                CaptureEvent::Disconnect {
                    utterance_id: utterance_id.clone(),
                },
            );
            self.log(
                LogLevel::Warn,
                "capture",
                "capture.disconnected",
                Some(&persona),
                Some(&session),
                vec![("utterance_id", json!(utterance_id))],
            );
        }
    }

    fn capture_commit(
        self: &Arc<Self>,
        ctx: &CmdContext,
        utterance_id: &str,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        let mut inner = self.lock_inner()?;
        let capture = inner
            .captures
            .get(utterance_id)
            .ok_or_else(|| proto_err("not_found", format!("capture {utterance_id} not found")))?;
        if capture.persona_id != persona || capture.session_id != session {
            return Err(proto_err("session_locked", "capture belongs to another session"));
        }
        let step = CaptureMachine.step(
            &capture.state,
            CaptureEvent::Commit {
                utterance_id: utterance_id.to_string(),
            },
            &(),
        );
        let finalizing_state = match step {
            StepResult::Transitioned(t) => t.next,
            StepResult::Rejected { reject, .. } => {
                return Err(proto_err("invalid_state", format!("{reject:?}")));
            }
        };
        let temp_path = capture.temp_path.clone();
        let surface_id = capture.surface_id.clone();
        let sample_rate = capture.sample_rate;
        let channels = capture.channels;
        let store = self.open_store_locked(&mut inner, &persona)?;
        if let Some(c) = inner.captures.get_mut(utterance_id) {
            c.state = finalizing_state;
        }
        let finalize_result: Result<(UtteranceRecord, SessionQueueEntry), ProtocolError> = (|| {
            let pcm = fs::read(&temp_path)
                .map_err(|e| proto_err("internal", format!("cannot read capture temp: {e}")))?;
            if pcm.is_empty() {
                return Err(proto_err("empty_capture", "captured audio is empty"));
            }
            let wav = encode_wav_pcm16(sample_rate, channels, &pcm)
                .map_err(|e| proto_err("invalid_audio", e.to_string()))?;
            let frames = (pcm.len() / (channels as usize * 2)) as u64;
            let duration_ms = (frames * 1000 / u64::from(sample_rate)) as u32;
            let stored = store
                .store_audio_artifact(utterance_id, "wav", &wav)
                .map_err(store_proto_err)?;
            let utterance = store
                .finalize_utterance(
                    utterance_id,
                    &stored,
                    Some(duration_ms),
                    Some(sample_rate),
                    Some(channels),
                )
                .map_err(store_proto_err)?;
            let queue_entry = store
                .enqueue_utterance(EnqueueRequest::new(
                    session.clone(),
                    utterance_id.to_string(),
                    "utterance",
                ))
                .map_err(store_proto_err)?;
            store
                .append_session_event(
                    &session,
                    "capture.committed",
                    json!({
                        "utterance_id": utterance_id,
                        "surface_id": surface_id,
                        "audio_path": stored.path,
                        "audio_sha256": stored.sha256,
                        "audio_bytes": stored.bytes,
                        "duration_ms": duration_ms,
                        "sample_rate": sample_rate,
                        "channels": channels,
                        "queue_entry_id": queue_entry.entry_id,
                    }),
                )
                .map_err(store_proto_err)?;
            Ok((utterance, queue_entry))
        })();

        let (utterance, queue_entry) = match finalize_result {
            Ok(v) => v,
            Err(err) => {
                // Machine FinalizeFailed -> Idle with cleanup + failed event.
                if let Some(c) = inner.captures.get(utterance_id) {
                    if let StepResult::Transitioned(t) = CaptureMachine.step(
                        &c.state,
                        CaptureEvent::FinalizeFailed {
                            utterance_id: utterance_id.to_string(),
                            error: err.message.clone(),
                        },
                        &(),
                    ) {
                        let _ = t;
                    }
                }
                let _ = fs::remove_file(&temp_path);
                inner.captures.remove(utterance_id);
                let surf_key = (persona.clone(), surface_id.clone());
                if inner.surface_capture.get(&surf_key).map(String::as_str) == Some(utterance_id) {
                    inner.surface_capture.remove(&surf_key);
                }
                let _ = store.set_utterance_status(utterance_id, UtteranceStatus::Failed);
                let _ = store.append_session_event(
                    &session,
                    "capture.failed",
                    json!({
                        "utterance_id": utterance_id,
                        "surface_id": surface_id,
                        "reason": err.message,
                    }),
                );
                let _ = self.publish_locked(&mut inner, &persona, &session);
                return Err(err);
            }
        };

        if let Some(c) = inner.captures.get(utterance_id) {
            if let StepResult::Transitioned(t) = CaptureMachine.step(
                &c.state,
                CaptureEvent::Finalized {
                    utterance_id: utterance_id.to_string(),
                },
                &(),
            ) {
                let _ = t;
            }
        }
        let _ = fs::remove_file(&temp_path);
        inner.captures.remove(utterance_id);
        let surf_key = (persona.clone(), surface_id.clone());
        if inner.surface_capture.get(&surf_key).map(String::as_str) == Some(utterance_id) {
            inner.surface_capture.remove(&surf_key);
        }
        let _ = store.append_session_event(
            &session,
            "capture.finalized",
            json!({"utterance_id": utterance_id, "surface_id": surface_id}),
        );

        let wav_bytes = fs::read(store.resolve_path(
            utterance
                .audio_path
                .as_deref()
                .ok_or_else(|| proto_err("internal", "finalized utterance missing audio_path"))?,
        ))
        .map_err(|e| proto_err("internal", format!("cannot read stored audio: {e}")))?;
        let job_id = self.spawn_asr_job_locked(
            &mut inner,
            &persona,
            &session,
            utterance_id,
            "quick-asr",
            AsrJobKind::Quick,
            None,
            &wav_bytes,
            "audio/wav",
            &format!("{utterance_id}.wav"),
        )?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        self.log(
            LogLevel::Info,
            "capture",
            "capture.committed",
            Some(&persona),
            Some(&session),
            vec![
                ("utterance_id", json!(utterance_id)),
                ("surface_id", json!(surface_id)),
                ("job_id", json!(job_id)),
            ],
        );
        Ok(json!({
            "utterance": utterance,
            "queue_entry": queue_entry,
            "job_id": job_id,
        }))
    }

    fn capture_upload(
        self: &Arc<Self>,
        ctx: &CmdContext,
        surface_id: &str,
        audio_base64: &str,
        media_type: Option<&str>,
        sample_rate: Option<u32>,
        channels: Option<u16>,
        request_id: &str,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(audio_base64)
            .map_err(|e| proto_err("invalid_request", format!("invalid base64 audio: {e}")))?;
        if bytes.len() > self.options.max_upload_bytes {
            return Err(proto_err(
                "capture_too_large",
                format!("upload exceeds {} bytes", self.options.max_upload_bytes),
            ));
        }
        let media = media_type.unwrap_or("audio/wav");
        let (wav_bytes, sample_rate, channels, duration_ms) = match media {
            "audio/wav" | "audio/x-wav" | "wav" => {
                let info = parse_wav_pcm16(&bytes)
                    .map_err(|e| proto_err("invalid_audio", e.to_string()))?;
                (bytes, info.sample_rate, info.channels, info.duration_ms as u32)
            }
            "audio/pcm" | "pcm" => {
                let sr = sample_rate.ok_or_else(|| {
                    proto_err("invalid_request", "PCM upload requires sample_rate")
                })?;
                let ch = channels
                    .ok_or_else(|| proto_err("invalid_request", "PCM upload requires channels"))?;
                if bytes.is_empty() {
                    return Err(proto_err("empty_capture", "uploaded audio is empty"));
                }
                let wav = encode_wav_pcm16(sr, ch, &bytes)
                    .map_err(|e| proto_err("invalid_audio", e.to_string()))?;
                let frames = (bytes.len() / (ch as usize * 2)) as u64;
                let dur = (frames * 1000 / u64::from(sr)) as u32;
                (wav, sr, ch, dur)
            }
            other => {
                return Err(proto_err(
                    "invalid_audio",
                    format!("unsupported media_type {other:?} (use audio/wav or audio/pcm)"),
                ));
            }
        };
        let utterance_id = format!("utt-{}", Uuid::new_v4());
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        Self::require_surface_bound(&store, surface_id, &session)?;
        let stored = store
            .store_audio_artifact(&utterance_id, "wav", &wav_bytes)
            .map_err(store_proto_err)?;
        let mut req = NewUtterance::new(utterance_id.clone(), session.clone());
        req.surface_id = Some(surface_id.to_string());
        req.duration_ms = Some(duration_ms);
        req.sample_rate = Some(sample_rate);
        req.channels = Some(channels);
        req.audio_path = Some(stored.path.clone());
        req.audio_sha256 = Some(stored.sha256.clone());
        req.audio_bytes = Some(stored.bytes);
        req.status = Some(UtteranceStatus::Captured);
        let utterance = store.create_utterance(req).map_err(store_proto_err)?;
        let queue_entry = store
            .enqueue_utterance(EnqueueRequest::new(
                session.clone(),
                utterance_id.clone(),
                "utterance",
            ))
            .map_err(store_proto_err)?;
        store
            .append_session_event(
                &session,
                "capture.uploaded",
                json!({
                    "utterance_id": utterance_id,
                    "surface_id": surface_id,
                    "media_type": "audio/wav",
                    "audio_path": stored.path,
                    "audio_sha256": stored.sha256,
                    "audio_bytes": stored.bytes,
                    "duration_ms": duration_ms,
                    "request_id": request_id,
                }),
            )
            .map_err(store_proto_err)?;
        let job_id = self.spawn_asr_job_locked(
            &mut inner,
            &persona,
            &session,
            &utterance_id,
            "quick-asr",
            AsrJobKind::Quick,
            None,
            &wav_bytes,
            "audio/wav",
            &format!("{utterance_id}.wav"),
        )?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        Ok(json!({
            "utterance": utterance,
            "queue_entry": queue_entry,
            "job_id": job_id,
        }))
    }

    pub(crate) fn spawn_asr_job_locked(
        self: &Arc<Self>,
        inner: &mut GatewayInner,
        persona_id: &str,
        session_id: &str,
        utterance_id: &str,
        alias: &str,
        kind: AsrJobKind,
        language: Option<String>,
        audio_bytes: &[u8],
        media_type: &str,
        filename: &str,
    ) -> Result<String, ProtocolError> {
        let store = self.open_store_locked(inner, persona_id)?;
        // Validate alias resolves before queuing the job.
        self.backend_validate_alias(alias)?;
        let job_id = format!("asr-{}", Uuid::new_v4());
        let created_at = now_rfc3339();
        if kind == AsrJobKind::Quick {
            store
                .set_utterance_status(utterance_id, UtteranceStatus::Transcribing)
                .map_err(store_proto_err)?;
        }
        let mut runtime = AsrJobRuntime {
            job_id: job_id.clone(),
            persona_id: persona_id.to_string(),
            session_id: session_id.to_string(),
            utterance_id: utterance_id.to_string(),
            alias: alias.to_string(),
            kind,
            state: JobState::Queued {
                job_id: JobId::new(job_id.clone()),
            },
            cancel: CancelToken::new(),
            status_tx: tokio::sync::watch::channel(false).0,
            revision_id: None,
            created_at,
        };
        store
            .append_session_event(
                session_id,
                "asr.queued",
                json!({
                    "job_id": job_id,
                    "utterance_id": utterance_id,
                    "alias": alias,
                    "kind": kind.as_str(),
                }),
            )
            .map_err(store_proto_err)?;
        let started = advance_job(&mut runtime.state, JobEvent::Start {
            job_id: JobId::new(job_id.clone()),
            attempt: 1,
        });
        if started.is_err() {
            return Err(proto_err("internal", "failed to start ASR job"));
        }
        store
            .append_session_event(
                session_id,
                "asr.started",
                json!({
                    "job_id": job_id,
                    "utterance_id": utterance_id,
                    "alias": alias,
                    "kind": kind.as_str(),
                }),
            )
            .map_err(store_proto_err)?;
        let cancel = runtime.cancel.clone();
        inner.asr_jobs.insert(job_id.clone(), runtime);
        let request = TranscribeRequest {
            alias: alias.to_string(),
            audio: AudioFile {
                filename: filename.to_string(),
                media_type: media_type.to_string(),
                bytes: audio_bytes.to_vec(),
            },
            language,
            prompt: None,
            temperature: None,
        };
        let gw = Arc::clone(self);
        let timeout = self.options.asr_timeout;
        let task_job_id = job_id.clone();
        tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => None,
                res = tokio::time::timeout(timeout, gw.backend.transcribe(request)) => Some(res),
            };
            let Some(result) = result else {
                return;
            };
            match result {
                Err(_elapsed) => {
                    gw.complete_asr_job(&task_job_id, AsrOutcome::Timeout);
                }
                Ok(Ok(transcribe)) => {
                    gw.complete_asr_job(&task_job_id, AsrOutcome::Succeeded(transcribe));
                }
                Ok(Err(err)) => {
                    gw.complete_asr_job(
                        &task_job_id,
                        AsrOutcome::Failed {
                            error: err.to_string(),
                            kind: err.kind().to_string(),
                        },
                    );
                }
            }
        });
        Ok(job_id)
    }

    fn backend_validate_alias(&self, alias: &str) -> Result<(), ProtocolError> {
        self.config
            .alias(alias)
            .map(|_| ())
            .ok_or_else(|| proto_err("unknown_alias", format!("unknown model alias {alias:?}")))
    }

    fn complete_asr_job(self: &Arc<Self>, job_id: &str, outcome: AsrOutcome) {
        let Ok(mut inner) = self.lock_inner() else {
            return;
        };
        let Some(job) = inner.asr_jobs.get(job_id) else {
            return;
        };
        let persona_id = job.persona_id.clone();
        let session_id = job.session_id.clone();
        let utterance_id = job.utterance_id.clone();
        let alias = job.alias.clone();
        let kind = job.kind;
        let attempt = 1u64;
        let current_state = job.state.clone();
        let event = match &outcome {
            AsrOutcome::Succeeded(_) => Some(JobEvent::Complete {
                job_id: JobId::new(job_id.to_string()),
                attempt,
            }),
            AsrOutcome::Timeout => Some(JobEvent::Timeout {
                job_id: JobId::new(job_id.to_string()),
                attempt,
            }),
            AsrOutcome::Failed { error, .. } => Some(JobEvent::Fail {
                job_id: JobId::new(job_id.to_string()),
                attempt,
                error: error.clone(),
            }),
        };
        let Some(event) = event else {
            return;
        };
        let next_state = match advance_job_return(&current_state, event) {
            Ok(next) => next,
            Err(reject) => {
                self.log(
                    LogLevel::Warn,
                    "asr",
                    "asr.stale_event_rejected",
                    Some(&persona_id),
                    Some(&session_id),
                    vec![
                        ("job_id", json!(job_id)),
                        ("reject", json!(format!("{reject:?}"))),
                    ],
                );
                return;
            }
        };
        if let Some(job) = inner.asr_jobs.get_mut(job_id) {
            job.state = next_state;
        }
        let Ok(store) = self.open_store_locked(&mut inner, &persona_id) else {
            return;
        };
        match outcome {
            AsrOutcome::Succeeded(result) => {
                let revision_kind = match kind {
                    AsrJobKind::Quick => TranscriptRevisionKind::QuickAsr,
                    AsrJobKind::Quality => TranscriptRevisionKind::QualityAsr,
                };
                let mut metadata = Map::new();
                metadata.insert("alias".to_string(), json!(alias));
                metadata.insert("deployment".to_string(), json!(result.deployment));
                metadata.insert("preset".to_string(), json!(result.preset));
                metadata.insert("job_id".to_string(), json!(job_id));
                metadata.insert(
                    "timings".to_string(),
                    serde_json::to_value(&result.timings).unwrap_or(Value::Null),
                );
                if let Some(metrics) = &result.metrics_header {
                    metadata.insert("metrics_header".to_string(), metrics.clone());
                }
                match store.add_transcript_revision(NewTranscriptRevision {
                    utterance_id: utterance_id.clone(),
                    kind: revision_kind,
                    text: result.text.clone(),
                    source_model: Some(result.alias.clone()),
                    source_ref: Some(job_id.to_string()),
                    metadata,
                }) {
                    Ok(revision) => {
                        if let Some(job) = inner.asr_jobs.get_mut(job_id) {
                            job.revision_id = Some(revision.revision_id.clone());
                        }
                        let _ = store.append_session_event(
                            &session_id,
                            "asr.completed",
                            json!({
                                "job_id": job_id,
                                "utterance_id": utterance_id,
                                "alias": alias,
                                "deployment": result.deployment,
                                "preset": result.preset,
                                "revision_id": revision.revision_id,
                                "timings": serde_json::to_value(&result.timings).unwrap_or(Value::Null),
                            }),
                        );
                        self.log(
                            LogLevel::Info,
                            "asr",
                            "asr.completed",
                            Some(&persona_id),
                            Some(&session_id),
                            vec![
                                ("job_id", json!(job_id)),
                                ("utterance_id", json!(utterance_id)),
                                ("revision_id", json!(revision.revision_id)),
                                ("alias", json!(alias)),
                            ],
                        );
                    }
                    Err(err) => {
                        if let Some(job) = inner.asr_jobs.get_mut(job_id) {
                            job.state = JobState::Failed {
                                job_id: JobId::new(job_id.to_string()),
                                error: err.to_string(),
                            };
                        }
                        if kind == AsrJobKind::Quick {
                            let _ = store.set_utterance_status(&utterance_id, UtteranceStatus::Failed);
                        }
                        let _ = store.append_session_event(
                            &session_id,
                            "asr.failed",
                            json!({
                                "job_id": job_id,
                                "utterance_id": utterance_id,
                                "alias": alias,
                                "reason": err.to_string(),
                            }),
                        );
                    }
                }
            }
            AsrOutcome::Timeout => {
                if kind == AsrJobKind::Quick {
                    let _ = store.set_utterance_status(&utterance_id, UtteranceStatus::Failed);
                }
                let _ = store.append_session_event(
                    &session_id,
                    "asr.failed",
                    json!({
                        "job_id": job_id,
                        "utterance_id": utterance_id,
                        "alias": alias,
                        "reason": "timeout",
                    }),
                );
                self.log(
                    LogLevel::Warn,
                    "asr",
                    "asr.timed_out",
                    Some(&persona_id),
                    Some(&session_id),
                    vec![
                        ("job_id", json!(job_id)),
                        ("utterance_id", json!(utterance_id)),
                    ],
                );
            }
            AsrOutcome::Failed { error, kind: error_kind } => {
                if kind == AsrJobKind::Quick {
                    let _ = store.set_utterance_status(&utterance_id, UtteranceStatus::Failed);
                }
                let _ = store.append_session_event(
                    &session_id,
                    "asr.failed",
                    json!({
                        "job_id": job_id,
                        "utterance_id": utterance_id,
                        "alias": alias,
                        "reason": error,
                        "error_kind": error_kind,
                    }),
                );
                self.log(
                    LogLevel::Warn,
                    "asr",
                    "asr.failed",
                    Some(&persona_id),
                    Some(&session_id),
                    vec![
                        ("job_id", json!(job_id)),
                        ("utterance_id", json!(utterance_id)),
                        ("reason", json!(error_kind)),
                    ],
                );
            }
        }
        if let Some(job) = inner.asr_jobs.get(job_id) {
            let _ = job.status_tx.send(true);
        }
        let _ = self.publish_locked(&mut inner, &persona_id, &session_id);
        drop(inner);
        self.advance_session(&persona_id, &session_id);
    }

    pub(crate) fn start_quality_asr_tool_job(
        self: &Arc<Self>,
        persona_id: &str,
        session_id: &str,
        utterance_id: &str,
        language: Option<String>,
    ) -> Result<(String, tokio::sync::watch::Receiver<bool>), ProtocolError> {
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, persona_id)?;
        let utterance = store.get_utterance(utterance_id).map_err(store_proto_err)?;
        if utterance.session_id != session_id {
            return Err(proto_err("not_found", "utterance does not belong to session"));
        }
        let audio_path = utterance
            .audio_path
            .as_deref()
            .ok_or_else(|| proto_err("no_audio", "utterance has no stored audio"))?;
        let bytes = fs::read(store.resolve_path(audio_path))
            .map_err(|e| proto_err("no_audio", format!("cannot read audio: {e}")))?;
        let (media_type, filename) = if audio_path.ends_with(".wav") {
            ("audio/wav", format!("{utterance_id}.wav"))
        } else {
            ("application/octet-stream", format!("{utterance_id}.bin"))
        };
        let job_id = self.spawn_asr_job_locked(
            &mut inner,
            persona_id,
            session_id,
            utterance_id,
            "quality-asr",
            AsrJobKind::Quality,
            language,
            &bytes,
            media_type,
            &filename,
        )?;
        let rx = inner
            .asr_jobs
            .get(&job_id)
            .map(|j| j.status_tx.subscribe())
            .ok_or_else(|| proto_err("internal", "ASR job disappeared"))?;
        self.publish_locked(&mut inner, persona_id, session_id)?;
        Ok((job_id, rx))
    }

    pub(crate) fn cancel_asr_job_internal(
        &self,
        job_id: &str,
        reason: &str,
    ) -> Result<AsrJobView, ProtocolError> {
        let mut inner = self.lock_inner()?;
        let job = inner
            .asr_jobs
            .get(job_id)
            .ok_or_else(|| proto_err("not_found", format!("ASR job {job_id} not found")))?;
        let persona_id = job.persona_id.clone();
        let session_id = job.session_id.clone();
        let utterance_id = job.utterance_id.clone();
        let kind = job.kind;
        let current_state = job.state.clone();
        let cancel = job.cancel.clone();
        let next = match advance_job_return(
            &current_state,
            JobEvent::Cancel {
                job_id: JobId::new(job_id.to_string()),
                reason: reason.to_string(),
            },
        ) {
            Ok(next) => next,
            Err(reject) => {
                return Err(proto_err(
                    "invalid_state",
                    format!("cannot cancel ASR job: {reject:?}"),
                ));
            }
        };
        if let Some(job) = inner.asr_jobs.get_mut(job_id) {
            job.state = next;
            let _ = job.status_tx.send(true);
        }
        cancel.cancel();
        let store = self.open_store_locked(&mut inner, &persona_id)?;
        if kind == AsrJobKind::Quick {
            let _ = store.set_utterance_status(&utterance_id, UtteranceStatus::Interrupted);
        }
        store
            .append_session_event(
                &session_id,
                "asr.cancelled",
                json!({
                    "job_id": job_id,
                    "utterance_id": utterance_id,
                    "reason": reason,
                }),
            )
            .map_err(store_proto_err)?;
        self.publish_locked(&mut inner, &persona_id, &session_id)?;
        let view = inner
            .asr_jobs
            .get(job_id)
            .map(|j| j.view())
            .ok_or_else(|| proto_err("internal", "job disappeared"))?;
        Ok(view)
    }

    fn transcript_quality(
        self: &Arc<Self>,
        ctx: &CmdContext,
        utterance_id: &str,
        language: Option<String>,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        let utterance = store.get_utterance(utterance_id).map_err(store_proto_err)?;
        if utterance.session_id != session {
            return Err(proto_err("not_found", "utterance does not belong to session"));
        }
        let audio_path = utterance
            .audio_path
            .as_deref()
            .ok_or_else(|| proto_err("no_audio", "utterance has no stored audio"))?;
        let bytes = fs::read(store.resolve_path(audio_path))
            .map_err(|e| proto_err("no_audio", format!("cannot read audio: {e}")))?;
        let (media_type, filename) = if audio_path.ends_with(".wav") {
            ("audio/wav", format!("{utterance_id}.wav"))
        } else {
            ("application/octet-stream", format!("{utterance_id}.bin"))
        };
        let job_id = self.spawn_asr_job_locked(
            &mut inner,
            &persona,
            &session,
            utterance_id,
            "quality-asr",
            AsrJobKind::Quality,
            language,
            &bytes,
            media_type,
            &filename,
        )?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        Ok(json!({"job_id": job_id}))
    }

    fn transcript_select(
        self: &Arc<Self>,
        ctx: &CmdContext,
        utterance_id: &str,
        revision_id: &str,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        let utterance = store.get_utterance(utterance_id).map_err(store_proto_err)?;
        if utterance.session_id != session {
            return Err(proto_err("not_found", "utterance does not belong to session"));
        }
        let result: SelectRevisionResult = store
            .select_transcript_revision(utterance_id, revision_id)
            .map_err(store_proto_err)?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        self.advance_session(&persona, &session);
        serde_json::to_value(result)
            .map_err(|e| proto_err("internal", format!("serialize: {e}")))
    }

    fn queue_list(
        &self,
        ctx: &CmdContext,
        session_id: Option<&str>,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.resolve_session_arg(ctx, session_id)?;
        let inner = self.lock_inner()?;
        let store = inner
            .stores
            .get(&persona)
            .cloned()
            .or_else(|| open_persona(&self.paths, &persona).ok().map(Arc::new))
            .ok_or_else(|| proto_err("not_found", format!("persona {persona} not found")))?;
        let queue = store.list_queue(&session).map_err(store_proto_err)?;
        serde_json::to_value(queue)
            .map_err(|e| proto_err("internal", format!("serialize: {e}")))
    }

    fn queue_enqueue(
        self: &Arc<Self>,
        ctx: &CmdContext,
        utterance_id: &str,
        kind: Option<&str>,
        coalesce_group: Option<String>,
        cancel_group: Option<String>,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        let mut req = EnqueueRequest::new(session.clone(), utterance_id.to_string(), kind.unwrap_or("utterance"));
        req.coalesce_group = coalesce_group;
        req.cancel_group = cancel_group;
        let entry = store.enqueue_utterance(req).map_err(store_proto_err)?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        self.advance_session(&persona, &session);
        serde_json::to_value(entry)
            .map_err(|e| proto_err("internal", format!("serialize: {e}")))
    }

    fn queue_coalesce(
        &self,
        ctx: &CmdContext,
        coalesce_group: &str,
        reason: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.resolve_session_arg(ctx, session_id)?;
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        let entries = store
            .coalesce_queue_group(&session, coalesce_group, reason)
            .map_err(store_proto_err)?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        serde_json::to_value(entries)
            .map_err(|e| proto_err("internal", format!("serialize: {e}")))
    }

    fn queue_cancel_group(
        self: &Arc<Self>,
        ctx: &CmdContext,
        cancel_group: &str,
        reason: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.resolve_session_arg(ctx, session_id)?;
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        let entries = store
            .cancel_queue_group(&session, cancel_group, reason)
            .map_err(store_proto_err)?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        self.advance_session(&persona, &session);
        serde_json::to_value(entries)
            .map_err(|e| proto_err("internal", format!("serialize: {e}")))
    }

    fn queue_cancel_entry(
        self: &Arc<Self>,
        ctx: &CmdContext,
        entry_id: &str,
        reason: Option<&str>,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.ctx_session(ctx)?;
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        let entry = store.get_queue_entry(entry_id).map_err(store_proto_err)?;
        if entry.session_id != session {
            return Err(proto_err("not_found", "queue entry does not belong to session"));
        }
        let updated = store.cancel_queue_entry(entry_id, reason).map_err(store_proto_err)?;
        self.publish_locked(&mut inner, &persona, &session)?;
        drop(inner);
        self.advance_session(&persona, &session);
        serde_json::to_value(updated)
            .map_err(|e| proto_err("internal", format!("serialize: {e}")))
    }

    fn queue_activate(
        self: &Arc<Self>,
        ctx: &CmdContext,
        session_id: Option<&str>,
    ) -> Result<Value, ProtocolError> {
        let (persona, session) = self.resolve_session_arg(ctx, session_id)?;
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, &persona)?;
        store.get_session(&session).map_err(store_proto_err)?;
        if let Some(rt) = inner.sessions.get(&(persona.clone(), session.clone())) {
            if !rt.state.is_idle() || rt.active_turn.is_some() {
                return Err(proto_err(
                    "turn_active",
                    "session already has an active turn",
                ));
            }
        }
        let entry = self.start_next_turn_locked(&mut inner, &persona, &session)?;
        drop(inner);
        match entry {
            Some(entry) => serde_json::to_value(entry)
                .map_err(|e| proto_err("internal", format!("serialize: {e}"))),
            None => {
                let queue = self
                    .open_persona_store(&persona)?
                    .list_queue(&session)
                    .map_err(store_proto_err)?;
                let has_queued = queue.iter().any(|e| e.state == crate::store::QueueState::Queued);
                if has_queued {
                    Err(proto_err(
                        "no_transcript",
                        "queued utterance has no selected transcript yet",
                    ))
                } else {
                    Ok(Value::Null)
                }
            }
        }
    }

    fn asr_jobs(
        &self,
        ctx: &CmdContext,
        session_id: Option<&str>,
    ) -> Result<Value, ProtocolError> {
        let (_persona, session) = self.resolve_session_arg(ctx, session_id)?;
        let inner = self.lock_inner()?;
        let mut jobs: Vec<AsrJobView> = inner
            .asr_jobs
            .values()
            .filter(|j| j.session_id == session)
            .map(|j| j.view())
            .collect();
        jobs.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.job_id.cmp(&b.job_id)));
        serde_json::to_value(jobs)
            .map_err(|e| proto_err("internal", format!("serialize: {e}")))
    }

    fn asr_cancel(
        &self,
        ctx: &CmdContext,
        job_id: &str,
        reason: &str,
    ) -> Result<Value, ProtocolError> {
        {
            let inner = self.lock_inner()?;
            let job = inner
                .asr_jobs
                .get(job_id)
                .ok_or_else(|| proto_err("not_found", format!("ASR job {job_id} not found")))?;
            if let Some(ctx_session) = &ctx.session_id {
                if &job.session_id != ctx_session {
                    return Err(proto_err("not_found", "ASR job belongs to another session"));
                }
            }
        }
        let view = self.cancel_asr_job_internal(job_id, reason)?;
        serde_json::to_value(view)
            .map_err(|e| proto_err("internal", format!("serialize: {e}")))
    }
}

impl Gateway {
    /// Subscribe first, then read replay from the session log so no event is
    /// lost between replay and live tail.
    pub(crate) fn open_sse_source(
        &self,
        persona_id: &str,
        session_id: &str,
        since_rev: Option<u64>,
    ) -> Result<(Vec<SessionEvent>, u64, broadcast::Receiver<GatewayEvent>), ProtocolError> {
        let rx = self.subscribe_events();
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, persona_id)?;
        store.get_session(session_id).map_err(store_proto_err)?;
        let events = store.read_session_events(session_id).map_err(store_proto_err)?;
        let latest = events.last().map(|e| e.rev).unwrap_or(0);
        if let Some(n) = since_rev {
            if n > latest {
                return Err(proto_err(
                    "gap",
                    format!("since_rev {n} is ahead of session log rev {latest}"),
                ));
            }
        }
        let key = (persona_id.to_string(), session_id.to_string());
        let entry = inner.last_published.entry(key).or_insert(0);
        if *entry < latest {
            *entry = latest;
        }
        let replay = match since_rev {
            Some(n) => events.into_iter().filter(|e| e.rev > n).collect(),
            None => Vec::new(),
        };
        Ok((replay, latest, rx))
    }
}

enum AsrOutcome {
    Succeeded(crate::loom::TranscribeResult),
    Failed { error: String, kind: String },
    Timeout,
}

fn advance_job(state: &mut JobState, event: JobEvent) -> Result<(), crate::core::JobReject> {
    let step = JobMachine.step(state, event, &());
    match step {
        StepResult::Transitioned(t) => {
            *state = t.next;
            Ok(())
        }
        StepResult::Rejected { reject, .. } => Err(reject),
    }
}

fn advance_job_return(
    state: &JobState,
    event: JobEvent,
) -> Result<JobState, crate::core::JobReject> {
    match JobMachine.step(state, event, &()) {
        StepResult::Transitioned(t) => Ok(t.next),
        StepResult::Rejected { reject, .. } => Err(reject),
    }
}


trait PrivateOpenOptions {
    fn mode_private(&mut self) -> &mut Self;
}

impl PrivateOpenOptions for OpenOptions {
    fn mode_private(&mut self) -> &mut Self {
        use std::os::unix::fs::OpenOptionsExt;
        self.mode(PRIVATE_FILE_MODE)
    }
}
