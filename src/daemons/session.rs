// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Session/turn/context task runner (design §5.2–§5.4, §6.4, §7).
//!
//! The gateway owns a serialized [`SessionRuntime`] per session. Queue work is
//! consumed by [`Gateway::advance_session`], which dequeues a ready entry and
//! spawns one tokio task per turn. The task drives the pure [`SessionMachine`]
//! through `Preparing -> Generating <-> ToolPending/ToolRunning -> Finalizing
//! -> ExtendingContext -> Idle` (with explicit `RebuildingContext` and
//! `Failed` states), performs Loom chat/SSE calls through the `LoomBackend`
//! port, dispatches typed tools, emits `response.final` to the independent
//! TTS speech actor, commits canonical history, and runs the caller-side
//! `<context-ack/>` extension + checkpoint pin/rebuild fallback.

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::sync::watch;
use uuid::Uuid;

use crate::config::{LogLevel, now_rfc3339};
use crate::control::{ControlSignal, FeedbackChannelSelection, VoiceDirective};
use crate::core::{
    CueChannels, EarconDef, FeedbackCueDef, FeedbackCueRef, OutcomeError, OutcomeKind,
    ResponseOutcome, SessionMachine, SessionState, StateMachine, StepResult, TurnAction, TurnEvent,
    TurnMachineEnv, builtin_earcons, cue_supports_channels, find_cue, find_earcon,
    merge_catalog, validate_final_outcome, validate_voice_directive,
};
use crate::daemons::gateway::{
    ActiveTurnRuntime, Gateway, GatewayInner, SessionRuntime, proto_err, store_proto_err,
};
use crate::daemons::speech::{ResolvedVoice, SpeechPlan};
use crate::loom::{
    CanonicalHistoryRenderer, CancelToken, ChatCountRequest, ChatMessage, ChatRequest, ChatSampling,
    ChatStreamEvent, EphemeralTurnContext, LoomError, LoomToolCall, PinRecord,
    TokenUsage, ToolSpec, TurnSignal, checkpoint_name,
};
use crate::protocol::records::{AssistantHistory, HistoryRecord};
use crate::store::{
    EnqueueRequest, FeedbackChannels, FeedbackCueInput, NewTranscriptRevision, NewUtterance,
    PersonaStore, QueueState, SessionQueueEntry, TranscriptRevisionKind, TurnOrigin, TurnStatus,
    UtteranceStatus, inspect_persona, read_session_text_file,
};

/// Ephemeral developer instruction appended to the caller-side extension
/// request. Never persisted in canonical history and never emitted in events.
pub const EXTENSION_INSTRUCTION: &str =
    "Context-extension turn: treat the conversation above as the canonical committed context. \
     Respond with only <context-ack/> and nothing user-visible.";

#[derive(Debug)]
struct TurnError {
    code: String,
    message: String,
    cancelled: bool,
}

impl TurnError {
    fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            cancelled: false,
        }
    }

    fn cancelled() -> Self {
        Self {
            code: "turn_cancelled".to_string(),
            message: "turn cancelled".to_string(),
            cancelled: true,
        }
    }
}

enum AttemptFailure {
    Turn(TurnError),
    CacheBeforeCommit { error: TurnError, reason: String },
}

struct AttemptSuccess {
    context_rev: u64,
    metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ToolFinishArgsRaw {
    #[serde(default)]
    outcome: Option<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    close_audio: Option<bool>,
    #[serde(default)]
    voice: Option<VoiceDirective>,
    #[serde(default)]
    earcons: Vec<String>,
    #[serde(default)]
    feedback: Vec<ToolFinishFeedbackRaw>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ToolFinishFeedbackRaw {
    id: String,
    #[serde(default)]
    channels: Option<String>,
}

struct TurnContext {
    system_text: String,
    history: Vec<HistoryRecord>,
    turn_signal: TurnSignal,
    turn_suffix: String,
    catalog: Vec<FeedbackCueDef>,
    earcons: Vec<EarconDef>,
    voice_ctx: VoiceContext,
    tool_specs: Vec<ToolSpec>,
    sampling: ChatSampling,
    current_transcript: String,
}

#[derive(Debug, Clone, Default)]
struct VoiceContext {
    alias_default: Option<String>,
    persona_default: Option<VoiceDirective>,
    session_tweak: Option<VoiceDirective>,
}

impl VoiceContext {
    fn resolve(&self, override_voice: Option<&VoiceDirective>) -> ResolvedVoice {
        let mut resolved = ResolvedVoice {
            id: self.alias_default.clone().unwrap_or_default(),
            instructions: None,
            speed: None,
            seed: None,
        };
        let layers: [Option<&VoiceDirective>; 3] = [
            self.persona_default.as_ref(),
            self.session_tweak.as_ref(),
            override_voice,
        ];
        for directive in layers.into_iter().flatten() {
                if let Some(id) = &directive.id {
                    resolved.id = id.clone();
                }
                if let Some(instructions) = &directive.instructions {
                    resolved.instructions = Some(instructions.clone());
                }
                if let Some(speed) = directive.speed {
                    resolved.speed = Some(speed);
                }
                if let Some(seed) = directive.seed {
                    resolved.seed = Some(seed);
                }
        }
        resolved
    }
}

fn channels_from_store(channels: FeedbackChannels) -> CueChannels {
    match channels {
        FeedbackChannels::Spoken => CueChannels::Spoken,
        FeedbackChannels::Displayed => CueChannels::Displayed,
        FeedbackChannels::Both => CueChannels::Both,
    }
}

fn channels_to_store(channels: CueChannels) -> FeedbackChannels {
    match channels {
        CueChannels::Spoken => FeedbackChannels::Spoken,
        CueChannels::Displayed => FeedbackChannels::Displayed,
        CueChannels::Both => FeedbackChannels::Both,
    }
}

pub(crate) fn load_feedback_catalog(store: &PersonaStore) -> Result<Vec<FeedbackCueDef>, String> {
    let stored = store.list_feedback_cues().map_err(|e| e.to_string())?;
    let defs: Vec<FeedbackCueDef> = stored
        .into_iter()
        .map(|cue| FeedbackCueDef {
            cue_id: cue.cue_id,
            spoken_text: cue.spoken_text,
            display_text: cue.display_text,
            channels: channels_from_store(cue.channels),
            earcon_id: cue.earcon_id,
            voice: cue
                .voice
                .and_then(|v| serde_json::from_value::<VoiceDirective>(v).ok()),
            builtin: false,
        })
        .collect();
    Ok(merge_catalog(defs))
}

pub(crate) fn feedback_cue_to_input(
    cue_id: String,
    spoken_text: Option<String>,
    display_text: Option<String>,
    channels: Option<&str>,
    earcon_id: Option<String>,
    voice: Option<Value>,
) -> Result<FeedbackCueInput, String> {
    let trimmed_id = cue_id.trim();
    if trimmed_id.is_empty() {
        return Err("cue_id must not be empty".to_string());
    }
    let channels = match channels {
        None => {
            if spoken_text.is_some() && display_text.is_some() {
                FeedbackChannels::Both
            } else if spoken_text.is_some() {
                FeedbackChannels::Spoken
            } else {
                FeedbackChannels::Displayed
            }
        }
        Some(value) => match CueChannels::parse(value) {
            Some(CueChannels::Spoken) => FeedbackChannels::Spoken,
            Some(CueChannels::Displayed) => FeedbackChannels::Displayed,
            Some(CueChannels::Both) => FeedbackChannels::Both,
            None => return Err("channels must be spoken, displayed, or both".to_string()),
        },
    };
    if spoken_text.is_none() && display_text.is_none() && earcon_id.is_none() {
        return Err("feedback cue must define spoken_text, display_text, or earcon_id".to_string());
    }
    if let Some(id) = &earcon_id {
        if !find_earcon(&builtin_earcons(), id) {
            return Err(format!("unknown earcon id {id:?}"));
        }
    }
    let voice = match voice {
        Some(Value::Null) | None => None,
        Some(value) => {
            let directive: VoiceDirective =
                serde_json::from_value(value.clone()).map_err(|e| format!("invalid voice: {e}"))?;
            validate_voice_directive(&directive)?;
            Some(serde_json::to_value(&directive).map_err(|e| e.to_string())?)
        }
    };
    Ok(FeedbackCueInput {
        cue_id: trimmed_id.to_string(),
        spoken_text,
        display_text,
        channels,
        voice,
        earcon_id,
        metadata: Map::new(),
    })
}

fn tool_specs(allowed: Option<&[String]>) -> Vec<ToolSpec> {
    let specs = vec![
        ToolSpec {
            name: "utterance.quality_transcribe".to_string(),
            description: "Run the configured quality transcription alias on a stored utterance clip, create a new quality_asr revision and select it. Returns revision_id and text.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "utterance_id": {"type": "string", "description": "Stored utterance id (defaults to the current turn utterance)"},
                    "language": {"type": "string", "description": "Optional language hint"}
                },
                "additionalProperties": false
            }),
        },
        ToolSpec {
            name: "utterance.revise_transcript".to_string(),
            description: "Create an immutable agent_correction transcript revision, select it, and return the revision id and resulting context_dirty flag.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "utterance_id": {"type": "string", "description": "Stored utterance id (defaults to the current turn utterance)"},
                    "text": {"type": "string", "description": "Corrected transcript text"}
                },
                "required": ["text"],
                "additionalProperties": false
            }),
        },
        ToolSpec {
            name: "session.switch".to_string(),
            description: "Request a cooperative switch to another session in this persona after the current turn finishes cleanly.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "Target session id"}
                },
                "required": ["session_id"],
                "additionalProperties": false
            }),
        },
        ToolSpec {
            name: "feedback.emit".to_string(),
            description: "Emit an ephemeral feedback progress cue from the typed feedback catalog (spoken and/or displayed; never part of history).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Feedback cue id from the catalog"},
                    "channels": {"type": "string", "enum": ["spoken", "displayed", "both"]}
                },
                "required": ["id"],
                "additionalProperties": false
            }),
        },
        ToolSpec {
            name: "earcon.play".to_string(),
            description: "Play a typed earcon from the catalog (catalog id only, never a path).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Earcon id from the catalog"}
                },
                "required": ["id"],
                "additionalProperties": false
            }),
        },
        ToolSpec {
            name: "turn.finish".to_string(),
            description: "Structured equivalent of the inline control outcome: finish the turn with outcome 'speak' (needs text) or 'silence' (no text), plus optional close_audio, voice, earcon, and feedback.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "outcome": {"type": "string", "enum": ["speak", "silence"]},
                    "text": {"type": "string"},
                    "close_audio": {"type": "boolean"},
                    "voice": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "string"},
                            "instructions": {"type": "string"},
                            "speed": {"type": "number"},
                            "seed": {"type": "integer"}
                        },
                        "additionalProperties": false
                    },
                    "earcons": {"type": "array", "items": {"type": "string"}}
                },
                "required": ["outcome"],
                "additionalProperties": false
            }),
        },
    ];
    match allowed {
        None => specs,
        Some(list) => specs
            .into_iter()
            .filter(|spec| list.iter().any(|name| name == &spec.name))
            .collect(),
    }
}

fn sampling_from_config(config: &crate::config::GabbyConfig, alias: &str) -> ChatSampling {
    let mut sampling = ChatSampling::default();
    if let Some(model_alias) = config.alias(alias) {
        let attrs = &model_alias.attributes;
        if let Some(v) = attrs.get("max_tokens").and_then(Value::as_u64) {
            sampling.max_tokens = Some(v.min(u32::MAX as u64) as u32);
        }
        if let Some(v) = attrs.get("temperature").and_then(Value::as_f64) {
            sampling.temperature = Some(v);
        }
        if let Some(v) = attrs.get("top_p").and_then(Value::as_f64) {
            sampling.top_p = Some(v);
        }
        if let Some(v) = attrs.get("top_k").and_then(Value::as_u64) {
            sampling.top_k = Some(v.min(u32::MAX as u64) as u32);
        }
        if let Some(v) = attrs.get("seed").and_then(Value::as_u64) {
            sampling.seed = Some(v);
        }
        if let Some(v) = attrs.get("enable_thinking").and_then(Value::as_bool) {
            sampling.enable_thinking = Some(v);
        }
        if let Some(v) = attrs.get("reasoning_effort").and_then(Value::as_str) {
            sampling.reasoning_effort = Some(v.to_string());
        }
        if let Some(v) = attrs.get("preserve_thinking").and_then(Value::as_bool) {
            sampling.preserve_thinking = Some(v);
        }
    }
    sampling
}

fn parse_voice_value(value: &Value) -> Option<VoiceDirective> {
    if value.is_null() {
        return None;
    }
    let directive: VoiceDirective = serde_json::from_value(value.clone()).ok()?;
    validate_voice_directive(&directive).ok()?;
    Some(directive)
}

fn load_voice_context(
    gw: &Gateway,
    persona_id: &str,
    session_metadata: &Map<String, Value>,
) -> VoiceContext {
    let alias_default = gw.speech.default_voice_id();
    let persona_default = inspect_persona(&gw.paths, persona_id)
        .ok()
        .and_then(|info| info.defaults.get("voice").cloned())
        .and_then(|v| parse_voice_value(&v));
    let session_tweak = session_metadata
        .get("voice")
        .and_then(parse_voice_value);
    VoiceContext {
        alias_default,
        persona_default,
        session_tweak,
    }
}

fn load_turn_signal(
    persona_defaults: &Value,
    session_metadata: &Map<String, Value>,
) -> TurnSignal {
    let value = session_metadata
        .get("turn_signal")
        .or_else(|| persona_defaults.get("turn_signal"))
        .cloned();
    match value {
        Some(v) if !v.is_null() => serde_json::from_value::<TurnSignal>(v).unwrap_or_default(),
        _ => TurnSignal::default(),
    }
}

fn load_turn_context(
    gw: &Gateway,
    store: &PersonaStore,
    persona_id: &str,
    session_id: &str,
    utterance_id: &str,
) -> Result<TurnContext, TurnError> {
    let session = store
        .get_session(session_id)
        .map_err(|e| TurnError::new("store_error", e.to_string()))?;
    let system_text =
        read_session_text_file(store, &session.system_path).map_err(|e| TurnError::new("store_error", e.to_string()))?;
    let turn_suffix = read_session_text_file(store, &session.turn_suffix_path)
        .map_err(|e| TurnError::new("store_error", e.to_string()))?;
    let persona_defaults = inspect_persona(&gw.paths, persona_id)
        .map(|info| info.defaults)
        .unwrap_or(Value::Null);
    let turn_signal = load_turn_signal(&persona_defaults, &session.metadata);
    let history = store
        .read_history(session_id)
        .map_err(|e| TurnError::new("store_error", e.to_string()))?;
    let utterance = store
        .get_utterance(utterance_id)
        .map_err(|e| TurnError::new("store_error", e.to_string()))?;
    let revision_id = utterance
        .selected_revision_id
        .as_deref()
        .ok_or_else(|| TurnError::new("no_transcript", "utterance has no selected transcript"))?;
    let revision = store
        .get_transcript_revision(revision_id)
        .map_err(|e| TurnError::new("store_error", e.to_string()))?;
    let catalog = load_feedback_catalog(store).map_err(|e| TurnError::new("store_error", e))?;
    let earcons = builtin_earcons();
    let voice_ctx = load_voice_context(gw, persona_id, &session.metadata);
    let tool_specs = tool_specs(turn_signal.allowed_tools.as_deref());
    let sampling = sampling_from_config(&gw.config, "chat");
    Ok(TurnContext {
        system_text,
        history,
        turn_signal,
        turn_suffix,
        catalog,
        earcons,
        voice_ctx,
        tool_specs,
        sampling,
        current_transcript: revision.text,
    })
}

fn emit_local_log(
    gw: &Gateway,
    level: LogLevel,
    component: &str,
    event: &str,
    persona: &str,
    session: &str,
    fields: Vec<(&str, Value)>,
) {
    gw.log(level, component, event, Some(persona), Some(session), fields);
}

fn drain_cache_events(gw: &Gateway, persona_id: &str, session_id: &str) {
    for event in gw.cache.take_events() {
        let value = serde_json::to_value(&event).unwrap_or(Value::Null);
        emit_local_log(
            gw,
            LogLevel::Info,
            "cache",
            "cache.event",
            persona_id,
            session_id,
            vec![("event", value)],
        );
    }
}

impl Gateway {
    pub(crate) fn runtime_mut<'a>(
        &self,
        inner: &'a mut GatewayInner,
        persona_id: &str,
        session_id: &str,
    ) -> &'a mut SessionRuntime {
        let min_interval = self.options.feedback_rate_limit.as_millis() as u64;
        inner
            .sessions
            .entry((persona_id.to_string(), session_id.to_string()))
            .or_insert_with(|| SessionRuntime::new(min_interval))
    }

    pub(crate) fn store_arc(&self, persona_id: &str) -> Result<Arc<PersonaStore>, crate::protocol::wire::ProtocolError> {
        let mut inner = self.lock_inner()?;
        self.open_store_locked(&mut inner, persona_id)
    }

    /// Append a session event and publish it to live subscribers.
    pub(crate) fn append_event(
        &self,
        persona_id: &str,
        session_id: &str,
        event_type: &str,
        data: Value,
    ) -> Result<(), crate::protocol::wire::ProtocolError> {
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, persona_id)?;
        store
            .append_session_event(session_id, event_type, data)
            .map_err(store_proto_err)?;
        self.publish_locked(&mut inner, persona_id, session_id)
    }

    /// Step the pure `SessionMachine` for a session and publish any phase
    /// events from its actions.
    pub(crate) fn apply_turn_event(
        &self,
        persona_id: &str,
        session_id: &str,
        event: TurnEvent,
    ) -> Result<SessionState, crate::protocol::wire::ProtocolError> {
        let env = TurnMachineEnv {
        max_tool_steps: self.options.tool_step_cap,
        };
        let event_kind = event.kind().to_string();
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, persona_id)?;
        let (current_state, turn_id, step_val, tool_val) = {
            let runtime = self.runtime_mut(&mut inner, persona_id, session_id);
            (
                runtime.state.clone(),
                runtime.state.turn_id().map(str::to_string),
                runtime.active_turn.as_ref().map(|a| a.step).unwrap_or(0),
                runtime.active_turn.as_ref().and_then(|a| a.tool.clone()),
            )
        };
        match SessionMachine.step(&current_state, event, &env) {
            StepResult::Transitioned(transition) => {
                let next = transition.next.clone();
                let mut phase_events: Vec<(&'static str, String, u32, Option<String>)> = Vec::new();
                {
                    let runtime = self.runtime_mut(&mut inner, persona_id, session_id);
                    runtime.state = next.clone();
                    if let Some(active) = runtime.active_turn.as_mut() {
                        active.phase = next.phase().to_string();
                        if let SessionState::Generating { step, .. }
                        | SessionState::ToolPending { step, .. }
                        | SessionState::ToolRunning { step, .. } = &next
                        {
                            active.step = *step;
                        }
                    }
                    let next_turn = next.turn_id().map(str::to_string);
                    let step_now = runtime.active_turn.as_ref().map(|a| a.step).unwrap_or(0);
                    let tool_now = runtime.active_turn.as_ref().and_then(|a| a.tool.clone());
                    for action in transition.actions {
                        if let TurnAction::EmitPhase { phase } = action {
                            phase_events.push((phase, next_turn.clone().unwrap_or_default(), step_now, tool_now.clone()));
                        }
                    }
                }
                for (phase, tid, step, tool) in phase_events {
                    store
                        .append_session_event(
                            session_id,
                            "turn.phase",
                            json!({
                                "turn_id": tid,
                                "phase": phase,
                                "session_phase": next.phase(),
                                "step": step,
                                "tool": tool,
                            }),
                        )
                        .map_err(store_proto_err)?;
                }
                self.publish_locked(&mut inner, persona_id, session_id)?;
                let _ = (turn_id, step_val, tool_val);
                Ok(next)
            }
            StepResult::Rejected { state, reject } => {
                let _ = state;
                self.log(
                    LogLevel::Warn,
                    "session",
                    "session.event_rejected",
                    Some(persona_id),
                    Some(session_id),
                    vec![
                        ("event", json!(event_kind)),
                        ("reject", json!(format!("{reject:?}"))),
                    ],
                );
                Err(proto_err("invalid_state", format!("turn state reject: {reject:?}")))
            }
        }
    }

    pub(crate) fn set_active_tool(
        &self,
        persona_id: &str,
        session_id: &str,
        tool: Option<String>,
    ) {
        if let Ok(mut inner) = self.lock_inner() {
            if let Some(runtime) = inner
                .sessions
                .get_mut(&(persona_id.to_string(), session_id.to_string()))
            {
                if let Some(active) = runtime.active_turn.as_mut() {
                    active.tool = tool;
                }
            }
        }
    }

    pub(crate) fn clear_active_turn(&self, persona_id: &str, session_id: &str) {
        if let Ok(mut inner) = self.lock_inner() {
            if let Some(runtime) = inner
                .sessions
                .get_mut(&(persona_id.to_string(), session_id.to_string()))
            {
                runtime.active_turn = None;
            }
        }
    }

    /// Try to start the next queued turn for a session. Returns the activated
    /// queue entry when a turn task was spawned. No-op when the session is not
    /// idle, when the queue head has no selected transcript yet, or empty.
    pub(crate) fn start_next_turn_locked(
        self: &Arc<Self>,
        inner: &mut GatewayInner,
        persona_id: &str,
        session_id: &str,
    ) -> Result<Option<SessionQueueEntry>, crate::protocol::wire::ProtocolError> {
        let store = self.open_store_locked(inner, persona_id)?;
        store.get_session(session_id).map_err(store_proto_err)?;
        {
            let min_interval = self.options.feedback_rate_limit.as_millis() as u64;
            let runtime = inner
                .sessions
                .entry((persona_id.to_string(), session_id.to_string()))
                .or_insert_with(|| SessionRuntime::new(min_interval));
            if !runtime.state.is_idle() || runtime.active_turn.is_some() {
                return Ok(None);
            }
        }
        let queue = store.list_queue(session_id).map_err(store_proto_err)?;
        let Some(head) = queue.into_iter().find(|e| e.state == QueueState::Queued) else {
            return Ok(None);
        };
        let utterance = store
            .get_utterance(&head.utterance_id)
            .map_err(store_proto_err)?;
        if utterance.session_id != session_id {
            return Err(proto_err(
                "invalid_state",
                "queue head utterance belongs to another session",
            ));
        }
        if utterance.selected_revision_id.is_none() {
            return Ok(None);
        }
        let turn_id = format!("turn-{}", Uuid::new_v4());
        let env = TurnMachineEnv {
            max_tool_steps: self.options.tool_step_cap,
        };
        let state = inner
            .sessions
            .get(&(persona_id.to_string(), session_id.to_string()))
            .map(|r| r.state.clone())
            .unwrap_or(SessionState::Idle);
        let preparing = match SessionMachine.step(
            &state,
            TurnEvent::StartTurn {
                turn_id: turn_id.clone(),
                entry_id: head.entry_id.clone(),
            },
            &env,
        ) {
            StepResult::Transitioned(t) => t.next,
            StepResult::Rejected { reject, .. } => {
                return Err(proto_err("invalid_state", format!("cannot start turn: {reject:?}")));
            }
        };
        let activated = store
            .activate_next_queued(session_id)
            .map_err(store_proto_err)?
            .ok_or_else(|| proto_err("internal", "queue head disappeared during activation"))?;
        if activated.entry_id != head.entry_id {
            return Err(proto_err(
                "internal",
                "activated entry does not match queue head",
            ));
        }
        let coalesced = if let Some(group) = activated.coalesce_group.as_deref() {
            store
                .coalesce_queue_group(session_id, group, Some("coalesced at turn dequeue"))
                .map_err(store_proto_err)?
        } else {
            Vec::new()
        };
        store
            .start_turn(
                session_id,
                &turn_id,
                TurnOrigin::Utterance,
                Some(&activated.utterance_id),
                Map::new(),
            )
            .map_err(store_proto_err)?;
        let cancel = CancelToken::new();
        let started_at = now_rfc3339();
        store
            .append_session_event(
                session_id,
                "turn.phase",
                json!({
                    "turn_id": turn_id,
                    "phase": "preparing",
                    "session_phase": "preparing",
                    "step": 0,
                    "tool": null,
                    "entry_id": activated.entry_id,
                    "utterance_id": activated.utterance_id,
                }),
            )
            .map_err(store_proto_err)?;
        {
            let runtime = self.runtime_mut(inner, persona_id, session_id);
            runtime.state = preparing;
            runtime.active_turn = Some(ActiveTurnRuntime {
                turn_id: turn_id.clone(),
                utterance_id: activated.utterance_id.clone(),
                entry_id: activated.entry_id.clone(),
                phase: "preparing".to_string(),
                step: 0,
                started_at,
                tool: None,
                cancel: cancel.clone(),
            });
        }
        self.publish_locked(inner, persona_id, session_id)?;
        emit_local_log(
            self,
            LogLevel::Info,
            "session",
            "turn.started",
            persona_id,
            session_id,
            vec![
                ("turn_id", json!(turn_id)),
                ("entry_id", json!(activated.entry_id)),
                ("utterance_id", json!(activated.utterance_id)),
                ("coalesced_entries", json!(coalesced.len())),
            ],
        );
        let gw = Arc::clone(self);
        let persona = persona_id.to_string();
        let session = session_id.to_string();
        let task_turn = turn_id;
        let task_entry = activated.entry_id.clone();
        let task_utt = activated.utterance_id.clone();
        tokio::spawn(async move {
            run_turn(gw, persona, session, task_turn, task_entry, task_utt, cancel).await;
        });
        Ok(Some(activated))
    }

    /// Advance a session's queue if it is idle and the queue head has a ready
    /// transcript. Safe to call repeatedly (ASR completion, text turn, select,
    /// turn completion, queue activate).
    pub(crate) fn advance_session(self: &Arc<Self>, persona_id: &str, session_id: &str) {
        let Ok(mut inner) = self.lock_inner() else {
            return;
        };
        if let Err(err) = self.start_next_turn_locked(&mut inner, persona_id, session_id) {
            // Queue-head races or missing sessions are not fatal here.
            if err.code != "not_found" {
                emit_local_log(
                    self,
                    LogLevel::Warn,
                    "session",
                    "session.advance_failed",
                    persona_id,
                    session_id,
                    vec![("code", json!(err.code)), ("error", json!(err.message))],
                );
            }
        }
    }

    pub(crate) fn submit_turn_text(
        self: &Arc<Self>,
        persona_id: &str,
        session_id: &str,
        text: &str,
        surface_id: Option<&str>,
        coalesce_group: Option<String>,
        cancel_group: Option<String>,
    ) -> Result<Value, crate::protocol::wire::ProtocolError> {
        let text_trimmed = text.trim();
        if text_trimmed.is_empty() {
            return Err(proto_err("invalid_request", "turn text must not be empty"));
        }
        let mut inner = self.lock_inner()?;
        let store = self.open_store_locked(&mut inner, persona_id)?;
        store.get_session(session_id).map_err(store_proto_err)?;
        if let Some(surface) = surface_id {
            Self::require_surface_bound(&store, surface, session_id)?;
        }
        let utterance_id = format!("utt-{}", Uuid::new_v4());
        let mut req = NewUtterance::new(utterance_id.clone(), session_id.to_string());
        req.surface_id = surface_id.map(str::to_string);
        req.status = Some(UtteranceStatus::Ready);
        let mut meta = Map::new();
        meta.insert("input_kind".to_string(), json!("text"));
        req.metadata = meta;
        store.create_utterance(req).map_err(store_proto_err)?;
        // Text submissions are stored as a user-authored transcript revision
        // (`agent_correction` kind with source_model "user" and explicit
        // `origin: "user_text"` metadata; immutable like every revision and
        // compatible with schema v1's revision-kind constraint).
        let mut revision_meta = Map::new();
        revision_meta.insert("origin".to_string(), json!("user_text"));
        revision_meta.insert("input_kind".to_string(), json!("text"));
        let revision = store
            .add_transcript_revision(NewTranscriptRevision {
                utterance_id: utterance_id.clone(),
                kind: TranscriptRevisionKind::AgentCorrection,
                text: text_trimmed.to_string(),
                source_model: Some("user".to_string()),
                source_ref: None,
                metadata: revision_meta,
            })
            .map_err(store_proto_err)?;
        let mut enqueue = EnqueueRequest::new(session_id.to_string(), utterance_id.clone(), "utterance");
        enqueue.coalesce_group = coalesce_group;
        enqueue.cancel_group = cancel_group;
        let queue_entry = store.enqueue_utterance(enqueue).map_err(store_proto_err)?;
        let utterance = store
            .get_utterance(&utterance_id)
            .map_err(store_proto_err)?;
        self.publish_locked(&mut inner, persona_id, session_id)?;
        drop(inner);
        self.advance_session(persona_id, session_id);
        Ok(json!({
            "utterance": utterance,
            "revision": revision,
            "queue_entry": queue_entry,
        }))
    }

    pub(crate) fn request_turn_cancel(
        &self,
        persona_id: &str,
        session_id: &str,
        reason: &str,
    ) -> Result<Value, crate::protocol::wire::ProtocolError> {
        let mut inner = self.lock_inner()?;
        let runtime = inner
            .sessions
            .get_mut(&(persona_id.to_string(), session_id.to_string()))
            .ok_or_else(|| proto_err("no_active_turn", "session has no active turn"))?;
        let Some(active) = runtime.active_turn.as_ref() else {
            return Err(proto_err("no_active_turn", "session has no active turn"));
        };
        let phase = runtime.state.phase();
        if matches!(
            runtime.state,
            SessionState::Finalizing { .. }
                | SessionState::ExtendingContext { .. }
                | SessionState::RebuildingContext { .. }
        ) {
            return Err(proto_err(
                "not_cancellable",
                format!("turn phase {phase} is non-cancellable and will finish first"),
            ));
        }
        let turn_id = active.turn_id.clone();
        let cancel = active.cancel.clone();
        cancel.cancel();
        let store = self.open_store_locked(&mut inner, persona_id)?;
        store
            .append_session_event(
                session_id,
                "turn.cancel_requested",
                json!({"turn_id": turn_id, "reason": reason}),
            )
            .map_err(store_proto_err)?;
        self.publish_locked(&mut inner, persona_id, session_id)?;
        Ok(json!({"turn_id": turn_id, "cancel_requested": true}))
    }

    pub(crate) fn apply_pending_switch(
        self: &Arc<Self>,
        persona_id: &str,
        session_id: &str,
        target_session_id: &str,
    ) {
        let result: Result<Vec<(String, String)>, crate::protocol::wire::ProtocolError> = (|| {
            let mut inner = self.lock_inner()?;
            let store = self.open_store_locked(&mut inner, persona_id)?;
            store
                .get_session(target_session_id)
                .map_err(store_proto_err)?;
            let surfaces: Vec<_> = store
                .list_surfaces()
                .map_err(store_proto_err)?
                .into_iter()
                .filter(|s| s.bound_session_id.as_deref() == Some(session_id))
                .collect();
            let mut switched_sessions = Vec::new();
            for surface in surfaces {
                let paper_state = inner
                    .surface_states
                    .get(&(persona_id.to_string(), surface.surface_id.clone()))
                    .cloned()
                    .unwrap_or_else(|| crate::core::SurfaceState::Bound {
                        session_id: session_id.to_string(),
                    });
                let command_id = format!("switch-{}-{}", session_id, surface.surface_id);
                if let StepResult::Transitioned(t) = crate::core::SurfaceBindingMachine.step(
                    &paper_state,
                    crate::core::SurfaceEvent::Switch {
                        to: target_session_id.to_string(),
                        command_id: command_id.clone(),
                    },
                    &(),
                ) {
                    let _ = crate::core::SurfaceBindingMachine.step(
                        &t.next,
                        crate::core::SurfaceEvent::SwitchCompleted { command_id },
                        &(),
                    );
                }
                store
                    .bind_surface(crate::store::BindSurfaceRequest {
                        surface_id: surface.surface_id.clone(),
                        modality: surface.modality.clone(),
                        owner_agent: surface.owner_agent.clone(),
                        session_id: target_session_id.to_string(),
                        metadata: surface.metadata.clone(),
                    })
                    .map_err(store_proto_err)?;
                inner.surface_states.insert(
                    (persona_id.to_string(), surface.surface_id.clone()),
                    crate::core::SurfaceState::Bound {
                        session_id: target_session_id.to_string(),
                    },
                );
                switched_sessions.push((persona_id.to_string(), target_session_id.to_string()));
                switched_sessions.push((persona_id.to_string(), session_id.to_string()));
            }
            store
                .append_session_event(
                    session_id,
                    "session.switch_applied",
                    json!({
                        "from_session_id": session_id,
                        "to_session_id": target_session_id,
                    }),
                )
                .map_err(store_proto_err)?;
            switched_sessions.sort();
            switched_sessions.dedup();
            for (persona, session) in &switched_sessions {
                self.publish_locked(&mut inner, persona, session)?;
            }
            Ok(switched_sessions)
        })();
        match result {
            Ok(_) => {
                emit_local_log(
                    self,
                    LogLevel::Info,
                    "session",
                    "session.switch_applied",
                    persona_id,
                    session_id,
                    vec![("to_session_id", json!(target_session_id))],
                );
            }
            Err(err) => {
                emit_local_log(
                    self,
                    LogLevel::Warn,
                    "session",
                    "session.switch_failed",
                    persona_id,
                    session_id,
                    vec![("to_session_id", json!(target_session_id)), ("error", json!(err.message))],
                );
            }
        }
    }
}

async fn run_turn(
    gw: Arc<Gateway>,
    persona_id: String,
    session_id: String,
    turn_id: String,
    entry_id: String,
    utterance_id: String,
    cancel: CancelToken,
) {
    let mut final_result: Result<AttemptSuccess, TurnError> = Err(TurnError::new(
        "internal",
        "turn task did not complete",
    ));
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match execute_turn_attempt(
            &gw,
            &persona_id,
            &session_id,
            &turn_id,
            &utterance_id,
            &cancel,
        )
        .await
        {
            Ok(success) => {
                final_result = Ok(success);
                break;
            }
            Err(AttemptFailure::Turn(error)) => {
                final_result = Err(error);
                break;
            }
            Err(AttemptFailure::CacheBeforeCommit { error, reason }) => {
                if let Err(err) = gw.apply_turn_event(
                    &persona_id,
                    &session_id,
                    TurnEvent::NeedRebuild {
                        reason: reason.clone(),
                    },
                ) {
                    final_result = Err(TurnError::new("state_error", err.message));
                    break;
                }
                let _ = gw.append_event(
                    &persona_id,
                    &session_id,
                    "context.rebuilding",
                    json!({
                        "turn_id": turn_id,
                        "reason": reason,
                        "error_code": error.code,
                    }),
                );
                emit_local_log(
                    &gw,
                    LogLevel::Warn,
                    "context",
                    "context.rebuilding",
                    &persona_id,
                    &session_id,
                    vec![
                        ("turn_id", json!(turn_id)),
                        ("reason", json!(reason)),
                    ],
                );
                let context_rev = gw
                    .store_arc(&persona_id)
                    .ok()
                    .and_then(|store| store.get_session(&session_id).ok())
                    .map(|s| s.context_rev)
                    .unwrap_or(0);
                match rebuild_context(&gw, &persona_id, &session_id, &turn_id, context_rev, &reason).await {
                    Ok(info) => {
                        let _ = gw.append_event(
                            &persona_id,
                            &session_id,
                            "context.rebuilt",
                            json!({
                                "turn_id": turn_id,
                                "context_rev": info.context_rev,
                                "checkpoint": info.checkpoint,
                                "position": info.position,
                            }),
                        );
                        let _ = gw.append_event(
                            &persona_id,
                            &session_id,
                            "checkpoint.pinned",
                            json!({
                                "turn_id": turn_id,
                                "context_rev": info.context_rev,
                                "checkpoint": info.checkpoint,
                                "position": info.position,
                            }),
                        );
                        let _ = gw.apply_turn_event(&persona_id, &session_id, TurnEvent::Rebuilt);
                        if attempt < 2 {
                            let _ = gw.apply_turn_event(
                                &persona_id,
                                &session_id,
                                TurnEvent::StartTurn {
                                    turn_id: turn_id.clone(),
                                    entry_id: entry_id.clone(),
                                },
                            );
                            if let Ok(mut inner) = gw.lock_inner() {
                                if let Some(runtime) = inner
                                    .sessions
                                    .get_mut(&(persona_id.clone(), session_id.clone()))
                                {
                                    if let Some(active) = runtime.active_turn.as_mut() {
                                        active.phase = "preparing".to_string();
                                        active.step = 0;
                                        active.tool = None;
                                    }
                                }
                            }
                            continue;
                        }
                        final_result = Err(TurnError::new(
                            "cache_rebuild_retry_exhausted",
                            "context rebuilt but the turn could not be retried",
                        ));
                        break;
                    }
                    Err(rebuild_err) => {
                        let _ = gw.append_event(
                            &persona_id,
                            &session_id,
                            "context.rebuild_failed",
                            json!({
                                "turn_id": turn_id,
                                "error": rebuild_err,
                            }),
                        );
                        emit_local_log(
                            &gw,
                            LogLevel::Error,
                            "context",
                            "context.rebuild_failed",
                            &persona_id,
                            &session_id,
                            vec![
                                ("turn_id", json!(turn_id)),
                                ("error", json!(rebuild_err)),
                            ],
                        );
                        let _ = gw.apply_turn_event(
                            &persona_id,
                            &session_id,
                            TurnEvent::Fail {
                                turn_id: Some(turn_id.clone()),
                                reason: format!("context rebuild failed: {rebuild_err}"),
                            },
                        );
                        let _ = gw.apply_turn_event(&persona_id, &session_id, TurnEvent::Recover);
                        final_result = Err(TurnError::new(
                            "context_rebuild_failed",
                            rebuild_err,
                        ));
                        break;
                    }
                }
            }
        }
    }

    match final_result {
        Ok(success) => {
            finalize_turn_success(&gw, &persona_id, &session_id, &turn_id, &entry_id, success).await
        }
        Err(error) => {
            finalize_turn_failure(&gw, &persona_id, &session_id, &turn_id, &entry_id, error).await
        }
    }
}

async fn finalize_turn_success(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    turn_id: &str,
    entry_id: &str,
    success: AttemptSuccess,
) {
    let mut pending_switch = None;
    let result: Result<(), crate::protocol::wire::ProtocolError> = (|| {
        let mut inner = gw.lock_inner()?;
        let store = gw.open_store_locked(&mut inner, persona_id)?;
        if let Ok(entry) = store.get_queue_entry(entry_id) {
            if entry.state == QueueState::Active {
                let _ = store.complete_queue_entry(entry_id);
            }
        }
        let _ = store.finish_turn(
            turn_id,
            TurnStatus::Completed,
            Some(turn_id),
            success.metadata.clone(),
        );
        {
            let runtime = gw.runtime_mut(&mut inner, persona_id, session_id);
            runtime.active_turn = None;
            pending_switch = runtime.pending_switch.take();
        }
        gw.publish_locked(&mut inner, persona_id, session_id)?;
        Ok(())
    })();
    if let Err(err) = result {
        emit_local_log(
            gw,
            LogLevel::Warn,
            "session",
            "turn.finalize_failed",
            persona_id,
            session_id,
            vec![("turn_id", json!(turn_id)), ("error", json!(err.message))],
        );
    }
    emit_local_log(
        gw,
        LogLevel::Info,
        "session",
        "turn.completed",
        persona_id,
        session_id,
        vec![
            ("turn_id", json!(turn_id)),
            ("context_rev", json!(success.context_rev)),
        ],
    );
    if let Some(target) = pending_switch {
        gw.apply_pending_switch(persona_id, session_id, &target);
    }
    gw.advance_session(persona_id, session_id);
}

async fn finalize_turn_failure(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    turn_id: &str,
    entry_id: &str,
    error: TurnError,
) {
    gw.speech
        .interrupt_session(persona_id, session_id, "turn_failed");
    let result: Result<(), crate::protocol::wire::ProtocolError> = (|| {
        {
            let mut inner = gw.lock_inner()?;
            let store = gw.open_store_locked(&mut inner, persona_id)?;
            if let Ok(entry) = store.get_queue_entry(entry_id) {
                if entry.state == QueueState::Active {
                    let _ = store.cancel_queue_entry(
                        entry_id,
                        Some(&format!("turn failed: {}", error.code)),
                    );
                }
            }
            let status = if error.cancelled {
                TurnStatus::Cancelled
            } else {
                TurnStatus::Failed
            };
            let mut metadata = Map::new();
            metadata.insert("error_code".to_string(), json!(error.code));
            metadata.insert("error".to_string(), json!(error.message));
            let _ = store.finish_turn(turn_id, status, None, metadata);
            let _ = store.append_session_event(
                session_id,
                "error",
                json!({
                    "source": "turn",
                    "turn_id": turn_id,
                    "code": error.code,
                    "message": error.message,
                    "cancelled": error.cancelled,
                }),
            );
            gw.publish_locked(&mut inner, persona_id, session_id)?;
        }
        // Ensure the machine returns to Idle from whichever active state it
        // was in (Failed -> Recover, active -> Fail -> Recover).
        let state_is_idle = gw
            .lock_inner()
            .ok()
            .and_then(|inner| {
                inner
                    .sessions
                    .get(&(persona_id.to_string(), session_id.to_string()))
                    .map(|r| r.state.is_idle())
            })
            .unwrap_or(false);
        if !state_is_idle {
            let _ = gw.apply_turn_event(
                persona_id,
                session_id,
                TurnEvent::Fail {
                    turn_id: Some(turn_id.to_string()),
                    reason: format!("{}: {}", error.code, error.message),
                },
            );
            let _ = gw.apply_turn_event(persona_id, session_id, TurnEvent::Recover);
        }
        gw.clear_active_turn(persona_id, session_id);
        Ok(())
    })();
    if let Err(err) = result {
        emit_local_log(
            gw,
            LogLevel::Warn,
            "session",
            "turn.finalize_failed",
            persona_id,
            session_id,
            vec![("turn_id", json!(turn_id)), ("error", json!(err.message))],
        );
    }
    emit_local_log(
        gw,
        if error.cancelled {
            LogLevel::Info
        } else {
            LogLevel::Warn
        },
        "session",
        if error.cancelled {
            "turn.cancelled"
        } else {
            "turn.failed"
        },
        persona_id,
        session_id,
        vec![
            ("turn_id", json!(turn_id)),
            ("error_code", json!(error.code)),
            ("error", json!(error.message)),
        ],
    );
    gw.advance_session(persona_id, session_id);
}

struct StreamFailure {
    error: TurnError,
    maybe_loom: Option<LoomError>,
}

fn control_error_summary(err: &crate::control::ControlDecodeError) -> &'static str {
    use crate::control::ControlDecodeError as E;
    match err {
        E::UnterminatedTag => "unterminated control tag",
        E::NestedTag => "nested tag inside control element",
        E::TagTooLong => "control tag too long",
        E::Malformed(_) => "malformed control syntax",
        E::UnknownControl { .. } => "unknown control element",
        E::UnknownAttribute { .. } => "unknown control attribute",
        E::MissingAttribute { .. } => "missing control attribute",
        E::DuplicateAttribute { .. } => "duplicate control attribute",
        E::InvalidAttributeValue { .. } => "invalid control attribute value",
        E::MalformedEntity(_) => "malformed entity",
        E::UnterminatedQuote => "unterminated attribute quote",
        E::Poisoned => "decoder poisoned",
        E::Finished => "decoder already finished",
        E::UnsupportedSchemaVersion { .. } => "unsupported control schema version",
    }
}

fn stream_failure_from_loom(err: LoomError) -> StreamFailure {
    if matches!(err, LoomError::Cancelled) {
        return StreamFailure {
            error: TurnError::cancelled(),
            maybe_loom: None,
        };
    }
    if let LoomError::Control(decode_err) = &err {
        return StreamFailure {
            error: TurnError::new(
                "control_boundary",
                format!(
                    "control-channel boundary error (fail closed): {}",
                    control_error_summary(decode_err)
                ),
            ),
            maybe_loom: Some(err),
        };
    }
    StreamFailure {
        error: TurnError::new(err.kind(), err.to_string()),
        maybe_loom: Some(err),
    }
}

fn classify_stream_failure(
    gw: &Gateway,
    persona_id: &str,
    session_id: &str,
    failure: StreamFailure,
) -> AttemptFailure {
    if let Some(loom_err) = failure.maybe_loom {
        if gw.cache.handle_chat_error(session_id, &loom_err, false).is_some() {
            drain_cache_events(gw, persona_id, session_id);
            return AttemptFailure::CacheBeforeCommit {
                error: failure.error,
                reason: format!("{}: {loom_err}", loom_err.kind()),
            };
        }
    }
    AttemptFailure::Turn(failure.error)
}

async fn claim_auto_feedback(
    gw: &Gateway,
    persona_id: &str,
    session_id: &str,
) -> bool {
    let Ok(mut inner) = gw.lock_inner() else {
        return false;
    };
    let runtime = gw.runtime_mut(&mut inner, persona_id, session_id);
    let now_ms = runtime.started.elapsed().as_millis() as u64;
    runtime.feedback_throttle.allow(now_ms)
}

async fn emit_feedback_cue_event(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    turn_id: Option<&str>,
    cue_id: &str,
    channels: Option<FeedbackChannelSelection>,
    source: &str,
    catalog: &[FeedbackCueDef],
    earcons: &[EarconDef],
    voice_ctx: &VoiceContext,
) -> Result<FeedbackCueRef, String> {
    let cue = find_cue(catalog, cue_id).ok_or_else(|| format!("unknown feedback cue {cue_id:?}"))?;
    let resolved_channels = match channels {
        None => cue.channels,
        Some(FeedbackChannelSelection::Spoken) => CueChannels::Spoken,
        Some(FeedbackChannelSelection::Displayed) => CueChannels::Displayed,
        Some(FeedbackChannelSelection::Both) => CueChannels::Both,
    };
    if !cue_supports_channels(cue, resolved_channels) {
        return Err(format!(
            "feedback cue {cue_id:?} does not support requested channels {}",
            resolved_channels.as_str()
        ));
    }
    if let Some(earcon_id) = &cue.earcon_id {
        if !find_earcon(earcons, earcon_id) {
            return Err(format!("feedback cue {cue_id:?} references unknown earcon {earcon_id:?}"));
        }
    }
    let cue_ref = FeedbackCueRef {
        cue_id: cue_id.to_string(),
        channels: resolved_channels,
        spoken_text: cue.spoken_text.clone(),
        display_text: cue.display_text.clone(),
        earcon_id: cue.earcon_id.clone(),
        voice: cue.voice.clone(),
    };
    gw.append_event(
        persona_id,
        session_id,
        "feedback.cue",
        json!({
            "cue_id": cue_id,
            "channels": resolved_channels.as_str(),
            "spoken_text": cue_ref.spoken_text,
            "display_text": cue_ref.display_text,
            "earcon_id": cue_ref.earcon_id,
            "voice": cue_ref.voice,
            "source": source,
            "turn_id": turn_id,
            "ephemeral": true,
        }),
    )
    .map_err(|e| e.message)?;
    if resolved_channels.allows_spoken() {
        if let Some(spoken) = &cue_ref.spoken_text {
            let voice = voice_ctx.resolve(cue_ref.voice.as_ref());
            gw.speech.speak_feedback(SpeechPlan {
                kind: "feedback",
                persona_id: persona_id.to_string(),
                session_id: session_id.to_string(),
                turn_id: turn_id.map(str::to_string),
                utterance_id: None,
                cue_id: Some(cue_id.to_string()),
                input: spoken.clone(),
                voice,
                alias: gw.speech.tts_alias().to_string(),
            });
        }
    }
    Ok(cue_ref)
}

async fn emit_earcon_event(
    gw: &Gateway,
    persona_id: &str,
    session_id: &str,
    turn_id: Option<&str>,
    earcon_id: &str,
    source: &str,
    earcons: &[EarconDef],
) -> Result<(), String> {
    if !find_earcon(earcons, earcon_id) {
        return Err(format!("unknown earcon id {earcon_id:?}"));
    }
    gw.append_event(
        persona_id,
        session_id,
        "earcon.play",
        json!({
            "id": earcon_id,
            "source": source,
            "turn_id": turn_id,
        }),
    )
    .map_err(|e| e.message)?;
    Ok(())
}

async fn emit_outcome_ephemerals(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    turn_id: &str,
    outcome: &ResponseOutcome,
    catalog: &[FeedbackCueDef],
    earcons: &[EarconDef],
    voice_ctx: &VoiceContext,
) -> Result<(), String> {
    for earcon in &outcome.earcons {
        emit_earcon_event(gw, persona_id, session_id, Some(turn_id), earcon, "model", earcons).await?;
    }
    for cue in &outcome.feedback {
        // Already resolved/validated by validate_final_outcome; emit the same
        // typed ephemeral event and route the spoken channel to the speech
        // actor without re-validating through the catalog.
        let cue_ref = cue.clone();
        gw.append_event(
            persona_id,
            session_id,
            "feedback.cue",
            json!({
                "cue_id": cue_ref.cue_id,
                "channels": cue_ref.channels.as_str(),
                "spoken_text": cue_ref.spoken_text,
                "display_text": cue_ref.display_text,
                "earcon_id": cue_ref.earcon_id,
                "voice": cue_ref.voice,
                "source": "model",
                "turn_id": turn_id,
                "ephemeral": true,
            }),
        )
        .map_err(|e| e.message)?;
        if cue_ref.channels.allows_spoken() {
            if let Some(spoken) = &cue_ref.spoken_text {
                let voice = voice_ctx.resolve(cue_ref.voice.as_ref());
                gw.speech.speak_feedback(SpeechPlan {
                    kind: "feedback",
                    persona_id: persona_id.to_string(),
                    session_id: session_id.to_string(),
                    turn_id: Some(turn_id.to_string()),
                    utterance_id: None,
                    cue_id: Some(cue_ref.cue_id.clone()),
                    input: spoken.clone(),
                    voice,
                    alias: gw.speech.tts_alias().to_string(),
                });
            }
        }
    }
    let _ = (catalog, earcons);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_asr_job(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    job_id: &str,
    mut status_rx: watch::Receiver<bool>,
    cancel: &CancelToken,
    turn_id: &str,
    catalog: &[FeedbackCueDef],
    earcons: &[EarconDef],
    voice_ctx: &VoiceContext,
) -> Result<Value, (String, String)> {
    let deadline = tokio::time::Instant::now() + gw.options.tool_timeout;
    let delay = gw.options.auto_feedback_delay;
    let mut feedback_sleep = Box::pin(tokio::time::sleep(delay));
    let mut feedback_fired = delay.is_zero();
    loop {
        let job = {
            let inner = gw.lock_inner().map_err(|e| ("internal".to_string(), e.message))?;
            inner.asr_jobs.get(job_id).map(|j| j.view())
        };
        let Some(job) = job else {
            return Err(("not_found".to_string(), format!("ASR job {job_id} disappeared")));
        };
        match job.status {
            crate::daemons::AsrJobStatus::Succeeded => {
                return Ok(json!({
                    "ok": true,
                    "job_id": job.job_id,
                    "utterance_id": job.utterance_id,
                    "revision_id": job.revision_id,
                    "error": job.error,
                }));
            }
            crate::daemons::AsrJobStatus::Failed => {
                return Err((
                    "asr_failed".to_string(),
                    job.error.unwrap_or_else(|| "quality transcription failed".to_string()),
                ));
            }
            crate::daemons::AsrJobStatus::Cancelled => {
                return Err((
                    "asr_cancelled".to_string(),
                    job.error.unwrap_or_else(|| "quality transcription cancelled".to_string()),
                ));
            }
            _ => {}
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                let _ = gw.cancel_asr_job_internal(job_id, "turn_cancelled");
                return Err(("cancelled".to_string(), "turn cancelled".to_string()));
            }
            res = tokio::time::timeout_at(deadline, status_rx.changed()) => {
                match res {
                    Err(_) => {
                        let _ = gw.cancel_asr_job_internal(job_id, "tool_timeout");
                        return Err(("tool_timeout".to_string(), "quality transcription timed out".to_string()));
                    }
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            _ = &mut feedback_sleep, if !feedback_fired => {
                feedback_fired = true;
                if claim_auto_feedback(gw, persona_id, session_id).await {
                    let _ = emit_feedback_cue_event(
                        gw,
                        persona_id,
                        session_id,
                        Some(turn_id),
                        "checking-heard",
                        None,
                        "automatic",
                        catalog,
                        earcons,
                        voice_ctx,
                    ).await;
                }
            }
        }
    }
}

struct ToolDispatchOutcome {
    result: Value,
    status: &'static str,
    finish: Option<ResponseOutcome>,
    updated_transcript: Option<String>,
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_tool(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    turn_id: &str,
    current_utterance_id: &str,
    _current_transcript: &str,
    tool_name: &str,
    arguments: &str,
    cancel: &CancelToken,
    catalog: &[FeedbackCueDef],
    earcons: &[EarconDef],
    voice_ctx: &VoiceContext,
) -> ToolDispatchOutcome {
    let args_value: Value = if arguments.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str::<Value>(arguments) {
            Ok(v @ Value::Object(_)) => v,
            Ok(_) => {
                return tool_error("invalid_arguments", "tool arguments must be a JSON object");
            }
            Err(err) => {
                return tool_error("invalid_arguments", &format!("invalid JSON arguments: {err}"));
            }
        }
    };
    let obj = args_value.as_object().cloned().unwrap_or_default();
    match tool_name {
        "utterance.quality_transcribe" => {
            let target_utt = obj
                .get("utterance_id")
                .and_then(Value::as_str)
                .unwrap_or(current_utterance_id)
                .to_string();
            let language = obj.get("language").and_then(Value::as_str).map(str::to_string);
            let store = match gw.store_arc(persona_id) {
                Ok(store) => store,
                Err(err) => return tool_error("internal", &err.message),
            };
            let utterance = match store.get_utterance(&target_utt) {
                Ok(u) if u.session_id == session_id => u,
                Ok(_) => return tool_error("not_found", "utterance belongs to another session"),
                Err(err) => return tool_error("not_found", &err.to_string()),
            };
            if utterance.audio_path.is_none() {
                return tool_error("no_audio", "utterance has no stored audio for quality transcription");
            }
            let (job_id, rx) = match gw.start_quality_asr_tool_job(
                persona_id,
                session_id,
                &target_utt,
                language,
            ) {
                Ok(pair) => pair,
                Err(err) => return tool_error(&err.code, &err.message),
            };
            match wait_for_asr_job(
                gw,
                persona_id,
                session_id,
                &job_id,
                rx,
                cancel,
                turn_id,
                catalog,
                earcons,
                voice_ctx,
            )
            .await
            {
                Ok(mut result) => {
                    let revision_id = result
                        .get("revision_id")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let Some(revision_id) = revision_id else {
                        return tool_error("asr_failed", "quality transcription produced no revision");
                    };
                    // Select the new quality revision so the turn uses the
                    // corrected transcript.
                    match store.select_transcript_revision(&target_utt, &revision_id) {
                        Ok(selected) => {
                            if let Ok(mut inner) = gw.lock_inner() {
                                let _ = gw.publish_locked(&mut inner, persona_id, session_id);
                            }
                            result["selected"] = json!(true);
                            result["context_dirty"] = json!(selected.context_dirty);
                            result["text"] = json!(selected.revision.text);
                            let updated = if target_utt == current_utterance_id {
                                Some(selected.revision.text)
                            } else {
                                None
                            };
                            ToolDispatchOutcome {
                                result,
                                status: "ok",
                                finish: None,
                                updated_transcript: updated,
                            }
                        }
                        Err(err) => tool_error("store_error", &err.to_string()),
                    }
                }
                Err((code, message)) => tool_error(&code, &message),
            }
        }
        "utterance.revise_transcript" => {
            let target_utt = obj
                .get("utterance_id")
                .and_then(Value::as_str)
                .unwrap_or(current_utterance_id)
                .to_string();
            let Some(text) = obj.get("text").and_then(Value::as_str) else {
                return tool_error("invalid_arguments", "text is required");
            };
            let text = text.trim();
            if text.is_empty() {
                return tool_error("invalid_arguments", "text must not be empty");
            }
            let store = match gw.store_arc(persona_id) {
                Ok(store) => store,
                Err(err) => return tool_error("internal", &err.message),
            };
            match store.get_utterance(&target_utt) {
                Ok(u) if u.session_id == session_id => {}
                Ok(_) => return tool_error("not_found", "utterance belongs to another session"),
                Err(err) => return tool_error("not_found", &err.to_string()),
            }
            let revision = match store.add_transcript_revision(NewTranscriptRevision {
                utterance_id: target_utt.clone(),
                kind: TranscriptRevisionKind::AgentCorrection,
                text: text.to_string(),
                source_model: Some("chat".to_string()),
                source_ref: Some(turn_id.to_string()),
                metadata: Map::new(),
            }) {
                Ok(rev) => rev,
                Err(err) => return tool_error("store_error", &err.to_string()),
            };
            let selected = match store.select_transcript_revision(&target_utt, &revision.revision_id) {
                Ok(sel) => sel,
                Err(err) => return tool_error("store_error", &err.to_string()),
            };
            if let Ok(mut inner) = gw.lock_inner() {
                let _ = gw.publish_locked(&mut inner, persona_id, session_id);
            }
            let updated = if target_utt == current_utterance_id {
                Some(selected.revision.text.clone())
            } else {
                None
            };
            ToolDispatchOutcome {
                result: json!({
                    "ok": true,
                    "utterance_id": target_utt,
                    "revision_id": selected.revision.revision_id,
                    "text": selected.revision.text,
                    "selected": true,
                    "context_dirty": selected.context_dirty,
                }),
                status: "ok",
                finish: None,
                updated_transcript: updated,
            }
        }
        "session.switch" => {
            let Some(target) = obj.get("session_id").and_then(Value::as_str) else {
                return tool_error("invalid_arguments", "session_id is required");
            };
            let target = target.trim();
            if target.is_empty() {
                return tool_error("invalid_arguments", "session_id must not be empty");
            }
            if target == session_id {
                return tool_error("invalid_target", "target session is the current session");
            }
            let store = match gw.store_arc(persona_id) {
                Ok(store) => store,
                Err(err) => return tool_error("internal", &err.message),
            };
            if let Err(err) = store.get_session(target) {
                return tool_error("not_found", &err.to_string());
            }
            if let Ok(mut inner) = gw.lock_inner() {
                let runtime = gw.runtime_mut(&mut inner, persona_id, session_id);
                runtime.pending_switch = Some(target.to_string());
                if let Ok(store) = gw.open_store_locked(&mut inner, persona_id) {
                    let _ = store.append_session_event(
                        session_id,
                        "session.switch_requested",
                        json!({
                            "turn_id": turn_id,
                            "from_session_id": session_id,
                            "to_session_id": target,
                        }),
                    );
                }
                let _ = gw.publish_locked(&mut inner, persona_id, session_id);
            }
            ToolDispatchOutcome {
                result: json!({
                    "ok": true,
                    "target_session_id": target,
                    "applied": "after_turn",
                }),
                status: "ok",
                finish: None,
                updated_transcript: None,
            }
        }
        "feedback.emit" => {
            let Some(cue_id) = obj.get("id").and_then(Value::as_str) else {
                return tool_error("invalid_arguments", "id is required");
            };
            let channels = match obj.get("channels").and_then(Value::as_str) {
                None => None,
                Some(value) => match FeedbackChannelSelection::parse(value) {
                    Some(c) => Some(c),
                    None => return tool_error("invalid_arguments", "channels must be spoken, displayed, or both"),
                },
            };
            match emit_feedback_cue_event(
                gw,
                persona_id,
                session_id,
                Some(turn_id),
                cue_id,
                channels,
                "model",
                catalog,
                earcons,
                voice_ctx,
            )
            .await
            {
                Ok(cue) => ToolDispatchOutcome {
                    result: json!({
                        "ok": true,
                        "cue_id": cue.cue_id,
                        "channels": cue.channels.as_str(),
                    }),
                    status: "ok",
                    finish: None,
                    updated_transcript: None,
                },
                Err(message) => tool_error("unknown_cue", &message),
            }
        }
        "earcon.play" => {
            let Some(id) = obj.get("id").and_then(Value::as_str) else {
                return tool_error("invalid_arguments", "id is required");
            };
            match emit_earcon_event(gw, persona_id, session_id, Some(turn_id), id, "model", earcons).await {
                Ok(()) => ToolDispatchOutcome {
                    result: json!({"ok": true, "id": id}),
                    status: "ok",
                    finish: None,
                    updated_transcript: None,
                },
                Err(message) => tool_error("unknown_earcon", &message),
            }
        }
        "turn.finish" => {
            let parsed: ToolFinishArgsRaw = match serde_json::from_value(args_value.clone()) {
                Ok(v) => v,
                Err(err) => return tool_error("invalid_arguments", &format!("invalid turn.finish arguments: {err}")),
            };
            let outcome_kind = parsed.outcome.as_deref().unwrap_or("");
            let text = parsed.text.unwrap_or_default();
            let trimmed = text.trim();
            let mut outcome = match outcome_kind {
                "silence" => {
                    if !trimmed.is_empty() {
                        return tool_error("invalid_arguments", "silence outcome must not include text");
                    }
                    ResponseOutcome::silence(parsed.close_audio.unwrap_or(false))
                }
                "speak" => {
                    if trimmed.is_empty() {
                        return tool_error("invalid_arguments", "speak outcome requires non-empty text");
                    }
                    ResponseOutcome::speak(trimmed.to_string(), parsed.close_audio.unwrap_or(false))
                }
                _ => return tool_error("invalid_arguments", "outcome must be 'speak' or 'silence'"),
            };
            if let Some(voice) = parsed.voice {
                if let Err(err) = validate_voice_directive(&voice) {
                    return tool_error("invalid_arguments", &err);
                }
                outcome.voice = Some(voice);
            }
            for earcon in &parsed.earcons {
                if !find_earcon(earcons, earcon) {
                    return tool_error("unknown_earcon", &format!("unknown earcon id {earcon:?}"));
                }
                if !outcome.earcons.contains(earcon) {
                    outcome.earcons.push(earcon.clone());
                }
            }
            for fb in &parsed.feedback {
                let channels = match fb.channels.as_deref() {
                    None => None,
                    Some(value) => match FeedbackChannelSelection::parse(value) {
                        Some(c) => Some(c),
                        None => return tool_error("invalid_arguments", "channels must be spoken, displayed, or both"),
                    },
                };
                let cue = match find_cue(catalog, &fb.id) {
                    Some(c) => c,
                    None => return tool_error("unknown_cue", &format!("unknown feedback cue {:?}", fb.id)),
                };
                let resolved = match channels {
                    None => cue.channels,
                    Some(FeedbackChannelSelection::Spoken) => CueChannels::Spoken,
                    Some(FeedbackChannelSelection::Displayed) => CueChannels::Displayed,
                    Some(FeedbackChannelSelection::Both) => CueChannels::Both,
                };
                if !cue_supports_channels(cue, resolved) {
                    return tool_error("invalid_arguments", "feedback cue does not support requested channels");
                }
                outcome.feedback.push(FeedbackCueRef {
                    cue_id: cue.cue_id.clone(),
                    channels: resolved,
                    spoken_text: cue.spoken_text.clone(),
                    display_text: cue.display_text.clone(),
                    earcon_id: cue.earcon_id.clone(),
                    voice: cue.voice.clone(),
                });
            }
            ToolDispatchOutcome {
                result: json!({"ok": true, "finished": true}),
                status: "ok",
                finish: Some(outcome),
                updated_transcript: None,
            }
        }
        other => tool_error("unknown_tool", &format!("unknown tool {other:?}")),
    }
}

fn tool_error(code: &str, message: &str) -> ToolDispatchOutcome {
    ToolDispatchOutcome {
        result: json!({
            "ok": false,
            "error": {"code": code, "message": message}
        }),
        status: "error",
        finish: None,
        updated_transcript: None,
    }
}

struct StepAccum {
    text: String,
    signals: Vec<ControlSignal>,
    tool_calls: Vec<LoomToolCall>,
    usage: TokenUsage,
    timings: Option<crate::loom::RequestTimings>,
    finish_reason: Option<String>,
    request_id: Option<String>,
    reasoning_chars: usize,
}

fn classify_tool_call_ids(turn_id: &str, step: u32, calls: &[LoomToolCall]) -> Vec<String> {
    calls
        .iter()
        .enumerate()
        .map(|(i, call)| match call.id.as_deref() {
            Some(id) if !id.trim().is_empty() => id.to_string(),
            _ => format!("call-{turn_id}-{step}-{i}"),
        })
        .collect()
}

fn resolve_chat_request(
    gw: &Gateway,
    session_id: &str,
    context_rev: u64,
    mut request: ChatRequest,
) -> ChatRequest {
    let _route = gw.cache.prepare_request(session_id, context_rev, &mut request);
    // Loom's retained-conversation contract: send the full canonical
    // conversation on every request; X-Loom-Session supplies the retained
    // prefix while X-Loom-Checkpoint is reserved for explicit rewind/fork.
    request.checkpoint = None;
    request
}

async fn execute_turn_attempt(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    turn_id: &str,
    utterance_id: &str,
    cancel: &CancelToken,
) -> Result<AttemptSuccess, AttemptFailure> {
    if cancel.is_cancelled() {
        return Err(AttemptFailure::Turn(TurnError::cancelled()));
    }
    let store = match gw.store_arc(persona_id) {
        Ok(store) => store,
        Err(err) => return Err(AttemptFailure::Turn(TurnError::new("store_error", err.message))),
    };
    let session_record = match store.get_session(session_id) {
        Ok(s) => s,
        Err(err) => return Err(AttemptFailure::Turn(TurnError::new("store_error", err.to_string()))),
    };
    let context_rev_at_start = session_record.context_rev;
    let mut ctx = match load_turn_context(gw, &store, persona_id, session_id, utterance_id) {
        Ok(ctx) => ctx,
        Err(err) => return Err(AttemptFailure::Turn(err)),
    };
    let ephemeral = EphemeralTurnContext {
        turn_suffix: ctx.turn_suffix.clone(),
        turn_signal: Some(ctx.turn_signal.clone()),
        include_line_discipline: true,
    };
    let request = match CanonicalHistoryRenderer::render_request(
        "chat",
        &ctx.system_text,
        &ctx.history,
        &ephemeral,
        Some(&ctx.current_transcript),
        ctx.tool_specs.clone(),
        ctx.sampling.clone(),
    ) {
        Ok(req) => req,
        Err(err) => return Err(AttemptFailure::Turn(TurnError::new("render_error", err.to_string()))),
    };
    let request = resolve_chat_request(gw, session_id, context_rev_at_start, request);
    let count_request = ChatCountRequest::from(&request);
    let input_tokens = match gw
        .backend
        .count_chat_input(count_request)
        .await
    {
        Ok(count) => count,
        Err(err) => {
            return Err(classify_stream_failure(
                gw,
                persona_id,
                session_id,
                stream_failure_from_loom(err),
            ));
        }
    };
    let _ = gw.append_event(
        persona_id,
        session_id,
        "turn.tokens",
        json!({
            "turn_id": turn_id,
            "phase": "preparing",
            "input_tokens": input_tokens,
        }),
    );
    emit_local_log(
        gw,
        LogLevel::Info,
        "session",
        "turn.tokens",
        persona_id,
        session_id,
        vec![
            ("turn_id", json!(turn_id)),
            ("input_tokens", json!(input_tokens)),
        ],
    );
    if cancel.is_cancelled() {
        return Err(AttemptFailure::Turn(TurnError::cancelled()));
    }
    if let Err(err) = gw.apply_turn_event(
        persona_id,
        session_id,
        TurnEvent::Prepared {
            turn_id: turn_id.to_string(),
        },
    ) {
        return Err(AttemptFailure::Turn(TurnError::new("state_error", err.message)));
    }

    let mut messages: Vec<ChatMessage> = request.messages.clone();
    let mut total_usage = TokenUsage::default();
    let mut step_index: u32 = 0;
    let mut last_voice: Option<VoiceDirective> = None;
    let mut pending_finish: Option<ResponseOutcome> = None;
    let mut final_outcome: Option<ResponseOutcome> = None;
    let mut tool_rounds: u32 = 0;
    let mut model_request_count: u32 = 0;

    let outcome = loop {
        if cancel.is_cancelled() {
            return Err(AttemptFailure::Turn(TurnError::cancelled()));
        }
        let step_request = ChatRequest {
            alias: "chat".to_string(),
            messages: messages.clone(),
            tools: ctx.tool_specs.clone(),
            sampling: ctx.sampling.clone(),
            session_key: request.session_key.clone(),
            checkpoint: None,
        };
        let stream = match open_chat_stream_with_feedback(
            gw,
            persona_id,
            session_id,
            turn_id,
            step_index,
            step_request,
            cancel,
            &ctx.catalog,
            &ctx.earcons,
            &ctx.voice_ctx,
        )
        .await
        {
            Ok((stream, step_request_id)) => (stream, step_request_id),
            Err(failure) => {
                return Err(classify_stream_failure(gw, persona_id, session_id, failure));
            }
        };
        let (mut stream, step_request_id) = stream;
        model_request_count += 1;
        let mut step = StepAccum {
            text: String::new(),
            signals: Vec::new(),
            tool_calls: Vec::new(),
            usage: TokenUsage::default(),
            timings: None,
            finish_reason: None,
            request_id: step_request_id,
            reasoning_chars: 0,
        };
        let deadline = tokio::time::Instant::now() + gw.options.turn_timeout;
        let delay = gw.options.auto_feedback_delay;
        let mut feedback_sleep = Box::pin(tokio::time::sleep(delay));
        let mut feedback_fired = delay.is_zero();
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(AttemptFailure::Turn(TurnError::cancelled()));
                }
                res = tokio::time::timeout_at(deadline, stream.recv()) => {
                    match res {
                        Err(_) => {
                            return Err(AttemptFailure::Turn(TurnError::new("model_timeout", "model stream timed out")));
                        }
                        Ok(None) => break,
                        Ok(Some(Err(err))) => {
                            return Err(classify_stream_failure(
                                gw,
                                persona_id,
                                session_id,
                                stream_failure_from_loom(err),
                            ));
                        }
                        Ok(Some(Ok(event))) => {
                            match event {
                                ChatStreamEvent::ResponseStarted { id, model: _ } => {
                                    step.request_id = id;
                                }
                                ChatStreamEvent::ReasoningDelta { text } => {
                                    step.reasoning_chars += text.chars().count();
                                }
                                ChatStreamEvent::FreeTextDelta { text } => {
                                    step.text.push_str(&text);
                                }
                                ChatStreamEvent::Control(signal) => {
                                    step.signals.push(signal);
                                }
                                ChatStreamEvent::ToolCalls { calls } => {
                                    step.tool_calls.extend(calls);
                                }
                                ChatStreamEvent::Usage { usage, timings } => {
                                    total_usage.prompt_tokens += usage.prompt_tokens;
                                    total_usage.completion_tokens += usage.completion_tokens;
                                    total_usage.total_tokens += usage.total_tokens;
                                    total_usage.cached_tokens += usage.cached_tokens;
                                    step.usage.prompt_tokens += usage.prompt_tokens;
                                    step.usage.completion_tokens += usage.completion_tokens;
                                    step.usage.total_tokens += usage.total_tokens;
                                    step.usage.cached_tokens += usage.cached_tokens;
                                    step.timings = Some(timings);
                                }
                                ChatStreamEvent::Finished { finish_reason } => {
                                    step.finish_reason = Some(finish_reason);
                                }
                                ChatStreamEvent::Error { error } => {
                                    return Err(classify_stream_failure(
                                        gw,
                                        persona_id,
                                        session_id,
                                        stream_failure_from_loom(error),
                                    ));
                                }
                                ChatStreamEvent::Cancelled => {
                                    return Err(AttemptFailure::Turn(TurnError::cancelled()));
                                }
                            }
                        }
                    }
                }
                _ = &mut feedback_sleep, if !feedback_fired => {
                    feedback_fired = true;
                    if claim_auto_feedback(gw, persona_id, session_id).await {
                        let _ = emit_feedback_cue_event(
                            gw,
                            persona_id,
                            session_id,
                            Some(turn_id),
                            "thinking",
                            None,
                            "automatic",
                            &ctx.catalog,
                            &ctx.earcons,
                            &ctx.voice_ctx,
                        ).await;
                    }
                }
            }
        }
        if step.finish_reason.is_none() {
            return Err(AttemptFailure::Turn(TurnError::new(
                "protocol",
                "model stream ended without a finish event",
            )));
        }
        let _ = gw.append_event(
            persona_id,
            session_id,
            "turn.usage",
            json!({
                "turn_id": turn_id,
                "step": step_index,
                "request_id": step.request_id,
                "usage": {
                    "prompt_tokens": step.usage.prompt_tokens,
                    "completion_tokens": step.usage.completion_tokens,
                    "total_tokens": step.usage.total_tokens,
                    "cached_tokens": step.usage.cached_tokens,
                },
                "timings": step.timings,
                "reasoning_chars": step.reasoning_chars,
                "finish_reason": step.finish_reason,
            }),
        );
        if let Ok(mut inner) = gw.lock_inner() {
            let runtime = gw.runtime_mut(&mut inner, persona_id, session_id);
            runtime.last_usage = Some(total_usage.clone());
        }

        if !step.tool_calls.is_empty() {
            if step.signals.iter().any(|s| matches!(s, ControlSignal::SilentResponse)) {
                return Err(AttemptFailure::Turn(TurnError::new(
                    "control_outcome_invalid",
                    "<silent-response/> cannot accompany tool calls",
                )));
            }
            // Handle intermediate ephemeral controls (feedback/earcon/voice/
            // close-audio); discard intermediate free text (never history).
            for signal in &step.signals {
                match signal {
                    ControlSignal::Feedback { id, channels } => {
                        if let Err(message) = emit_feedback_cue_event(
                            gw,
                            persona_id,
                            session_id,
                            Some(turn_id),
                            id,
                            *channels,
                            "model",
                            &ctx.catalog,
                            &ctx.earcons,
                            &ctx.voice_ctx,
                        )
                        .await
                        {
                            return Err(AttemptFailure::Turn(TurnError::new(
                                "control_outcome_invalid",
                                message,
                            )));
                        }
                    }
                    ControlSignal::Earcon { id } => {
                        if let Err(message) = emit_earcon_event(
                            gw,
                            persona_id,
                            session_id,
                            Some(turn_id),
                            id,
                            "model",
                            &ctx.earcons,
                        )
                        .await
                        {
                            return Err(AttemptFailure::Turn(TurnError::new(
                                "control_outcome_invalid",
                                message,
                            )));
                        }
                    }
                    ControlSignal::Voice(directive) => {
                        if last_voice.is_some() {
                            return Err(AttemptFailure::Turn(TurnError::new(
                                "control_outcome_invalid",
                                "multiple <voice> directives",
                            )));
                        }
                        last_voice = Some(directive.clone());
                    }
                    ControlSignal::CloseAudio => {}
                    ControlSignal::SilentResponse => unreachable!("checked above"),
                    ControlSignal::ContextAck => {
                        return Err(AttemptFailure::Turn(TurnError::new(
                            "control_outcome_invalid",
                            "unexpected <context-ack/> in a normal turn response",
                        )));
                    }
                }
            }
            let call_count = step.tool_calls.len() as u32;
            if let Err(err) = gw.apply_turn_event(
                persona_id,
                session_id,
                TurnEvent::ToolCalls {
                    turn_id: turn_id.to_string(),
                    calls: call_count,
                },
            ) {
                // Step-cap / state rejects become explicit turn failure.
                let code = if err.message.contains("StepCapExceeded") {
                    "tool_step_cap"
                } else {
                    "state_error"
                };
                return Err(AttemptFailure::Turn(TurnError::new(code, err.message)));
            }
            tool_rounds += 1;
            let call_ids = classify_tool_call_ids(turn_id, step_index, &step.tool_calls);
            let mut wire_calls = Vec::new();
            for (call, call_id) in step.tool_calls.iter().zip(call_ids.iter()) {
                let mut c = call.clone();
                c.id = Some(call_id.clone());
                if c.index.is_none() {
                    c.index = Some(0);
                }
                wire_calls.push(c);
            }
            messages.push(ChatMessage::assistant_with_tool_calls(None, wire_calls));
            for (call, call_id) in step.tool_calls.iter().zip(call_ids.iter()) {
                if cancel.is_cancelled() {
                    return Err(AttemptFailure::Turn(TurnError::cancelled()));
                }
                gw.set_active_tool(persona_id, session_id, Some(call.function.name.clone()));
                if let Err(err) = gw.apply_turn_event(
                    persona_id,
                    session_id,
                    TurnEvent::BeginToolCall {
                        turn_id: turn_id.to_string(),
                        call_id: call_id.clone(),
                    },
                ) {
                    return Err(AttemptFailure::Turn(TurnError::new("state_error", err.message)));
                }
                let _ = gw.append_event(
                    persona_id,
                    session_id,
                    "tool.started",
                    json!({
                        "turn_id": turn_id,
                        "call_id": call_id,
                        "tool": call.function.name,
                        "step": step_index,
                    }),
                );
                emit_local_log(
                    gw,
                    LogLevel::Info,
                    "tool",
                    "tool.started",
                    persona_id,
                    session_id,
                    vec![
                        ("turn_id", json!(turn_id)),
                        ("call_id", json!(call_id)),
                        ("tool", json!(call.function.name)),
                    ],
                );
                let outcome = dispatch_tool(
                    gw,
                    persona_id,
                    session_id,
                    turn_id,
                    utterance_id,
                    &ctx.current_transcript,
                    &call.function.name,
                    &call.function.arguments,
                    cancel,
                    &ctx.catalog,
                    &ctx.earcons,
                    &ctx.voice_ctx,
                )
                .await;
                if let Some(updated) = outcome.updated_transcript.clone() {
                    ctx.current_transcript = updated;
                }
                if let Some(finish) = outcome.finish.clone() {
                    pending_finish = Some(finish);
                }
                let result_text = serde_json::to_string(&outcome.result)
                    .unwrap_or_else(|_| "{\"ok\":false,\"error\":{\"code\":\"serialize\"}}".to_string());
                messages.push(ChatMessage::tool(call_id.clone(), result_text));
                let _ = gw.append_event(
                    persona_id,
                    session_id,
                    "tool.finished",
                    json!({
                        "turn_id": turn_id,
                        "call_id": call_id,
                        "tool": call.function.name,
                        "status": outcome.status,
                        "result": outcome.result,
                    }),
                );
                emit_local_log(
                    gw,
                    if outcome.status == "ok" { LogLevel::Info } else { LogLevel::Warn },
                    "tool",
                    "tool.finished",
                    persona_id,
                    session_id,
                    vec![
                        ("turn_id", json!(turn_id)),
                        ("call_id", json!(call_id)),
                        ("tool", json!(call.function.name)),
                        ("status", json!(outcome.status)),
                    ],
                );
                if let Err(err) = gw.apply_turn_event(
                    persona_id,
                    session_id,
                    TurnEvent::FinishToolCall {
                        turn_id: turn_id.to_string(),
                        call_id: call_id.clone(),
                    },
                ) {
                    return Err(AttemptFailure::Turn(TurnError::new("state_error", err.message)));
                }
                gw.set_active_tool(persona_id, session_id, None);
            }
            if let Some(finish) = pending_finish.take() {
                final_outcome = Some(finish);
                break final_outcome.clone().unwrap();
            }
            // Continue to the next generating step; FSM incremented step count.
            if let Ok(inner) = gw.lock_inner() {
                if let Some(runtime) = inner
                    .sessions
                    .get(&(persona_id.to_string(), session_id.to_string()))
                {
                    if let SessionState::Generating { step, .. } = &runtime.state {
                        step_index = *step;
                    }
                }
            }
            continue;
        }

        // No tool calls: validate this step's content/control signals into a
        // canonical final outcome (fail closed on invalid combinations).
        let mut signals = step.signals.clone();
        if last_voice.is_some()
            && !signals.iter().any(|s| matches!(s, ControlSignal::Voice(_)))
        {
            if let Some(voice) = &last_voice {
                signals.push(ControlSignal::Voice(voice.clone()));
            }
        }
        let validated = match validate_final_outcome(
            &step.text,
            &signals,
            &ctx.catalog,
            &ctx.earcons,
        ) {
            Ok(outcome) => outcome,
            Err(err) => {
                let code = match &err {
                    OutcomeError::UnexpectedContextAck => "unexpected_context_ack",
                    OutcomeError::UnknownFeedbackCue { .. }
                    | OutcomeError::UnsupportedFeedbackChannel { .. }
                    | OutcomeError::InvalidFeedback(_) => "control_outcome_invalid",
                    OutcomeError::UnknownEarcon { .. } => "control_outcome_invalid",
                    _ => "control_outcome_invalid",
                };
                return Err(AttemptFailure::Turn(TurnError::new(
                    code,
                    err.to_string(),
                )));
            }
        };
        final_outcome = Some(validated);
        break final_outcome.clone().unwrap();
    };

    // Finalizing: validate/emit response.final to the user-agent speech actor
    // (TTS synthesis overlaps context commit/extension), then commit canonical
    // history and extend/pin context.
    if final_outcome.is_none() {
        return Err(AttemptFailure::Turn(TurnError::new(
            "empty_response",
            "turn produced no final outcome",
        )));
    }
    let final_outcome = final_outcome.unwrap();
    if let Err(err) = gw.apply_turn_event(
        persona_id,
        session_id,
        TurnEvent::FinalOutcome {
            turn_id: turn_id.to_string(),
        },
    ) {
        return Err(AttemptFailure::Turn(TurnError::new("state_error", err.message)));
    }
    emit_outcome_ephemerals(
        gw,
        persona_id,
        session_id,
        turn_id,
        &final_outcome,
        &ctx.catalog,
        &ctx.earcons,
        &ctx.voice_ctx,
    )
    .await
    .map_err(|message| {
        AttemptFailure::Turn(TurnError::new("control_outcome_invalid", message))
    })?;
    let resolved_voice = ctx.voice_ctx.resolve(final_outcome.voice.as_ref());
    let voice_json = serde_json::to_value(&resolved_voice).unwrap_or(Value::Null);
    let speech_plan = match &final_outcome.outcome {
        OutcomeKind::Speak { text } => json!({
            "alias": gw.speech.tts_alias(),
            "input": text,
            "voice": voice_json,
        }),
        OutcomeKind::Silence => Value::Null,
    };
    let outcome_kind = match &final_outcome.outcome {
        OutcomeKind::Speak { .. } => "speak",
        OutcomeKind::Silence => "silence",
    };
    let _ = gw.append_event(
        persona_id,
        session_id,
        "response.final",
        json!({
            "turn_id": turn_id,
            "utterance_id": utterance_id,
            "outcome": final_outcome.outcome,
            "outcome_kind": outcome_kind,
            "close_audio": final_outcome.close_audio,
            "voice": voice_json,
            "earcons": final_outcome.earcons,
            "feedback": final_outcome.feedback,
            "speech_plan": speech_plan,
        }),
    );
    if let OutcomeKind::Speak { text } = &final_outcome.outcome {
        gw.speech.speak_response(SpeechPlan {
            kind: "response",
            persona_id: persona_id.to_string(),
            session_id: session_id.to_string(),
            turn_id: Some(turn_id.to_string()),
            utterance_id: Some(utterance_id.to_string()),
            cue_id: None,
            input: text.clone(),
            voice: resolved_voice,
            alias: gw.speech.tts_alias().to_string(),
        });
    }

    // Final transcript selection at commit time (takes tool/UI corrections).
    let commit_transcript = match store.get_utterance(utterance_id) {
        Ok(utt) => match utt.selected_revision_id.as_deref() {
            Some(rev_id) => store
                .get_transcript_revision(rev_id)
                .map(|r| r.text)
                .unwrap_or_else(|_| ctx.current_transcript.clone()),
            None => ctx.current_transcript.clone(),
        },
        Err(_) => ctx.current_transcript.clone(),
    };
    let assistant_history = match &final_outcome.outcome {
        OutcomeKind::Speak { text } => AssistantHistory::Speak {
            text: text.clone(),
            close_audio: final_outcome.close_audio,
        },
        OutcomeKind::Silence => AssistantHistory::Silence {
            close_audio: final_outcome.close_audio,
        },
    };
    let mut records = ctx.history.clone();
    records.push(HistoryRecord::turn(
        turn_id,
        commit_transcript.clone(),
        Some(utterance_id.to_string()),
        assistant_history,
        Map::new(),
    ));
    let next_context_rev = context_rev_at_start.saturating_add(1);
    let checkpoint = checkpoint_name(session_id, next_context_rev);
    let token_count = input_tokens
        .saturating_add(total_usage.completion_tokens)
        .min(u32::MAX as u64) as u32;
    let mut commit_meta = Map::new();
    commit_meta.insert("turn_id".to_string(), json!(turn_id));
    commit_meta.insert("input_tokens".to_string(), json!(input_tokens));
    commit_meta.insert(
        "completion_tokens".to_string(),
        json!(total_usage.completion_tokens),
    );
    commit_meta.insert("cached_tokens".to_string(), json!(total_usage.cached_tokens));
    commit_meta.insert("tool_rounds".to_string(), json!(tool_rounds));
    commit_meta.insert("model_steps".to_string(), json!(model_request_count));
    let context_revision = match store.commit_context_rev(crate::store::CommitContextRequest {
        session_id: session_id.to_string(),
        kind: crate::store::ContextRevisionKind::Turn,
        records,
        token_count: Some(token_count),
        loom_checkpoint: Some(checkpoint.clone()),
        metadata: commit_meta,
    }) {
        Ok(rev) => rev,
        Err(err) => {
            return Err(AttemptFailure::Turn(TurnError::new(
                "context_commit_failed",
                err.to_string(),
            )));
        }
    };
    if let Ok(mut inner) = gw.lock_inner() {
        let _ = gw.publish_locked(&mut inner, persona_id, session_id);
    }
    if let Err(err) = gw.apply_turn_event(
        persona_id,
        session_id,
        TurnEvent::ContextCommitted {
            turn_id: turn_id.to_string(),
            context_rev: context_revision.context_rev,
        },
    ) {
        return Err(AttemptFailure::Turn(TurnError::new("state_error", err.message)));
    }

    // Caller-side context extension: require a control-only `<context-ack/>`
    // reply to the canonical committed history, then pin/advance checkpoint.
    let mut metadata = Map::new();
    metadata.insert("input_tokens".to_string(), json!(input_tokens));
    metadata.insert(
        "completion_tokens".to_string(),
        json!(total_usage.completion_tokens),
    );
    metadata.insert("tool_rounds".to_string(), json!(tool_rounds));
    metadata.insert("model_steps".to_string(), json!(model_request_count));
    metadata.insert("context_rev".to_string(), json!(context_revision.context_rev));
    match run_extension_ack(gw, persona_id, session_id, context_revision.context_rev).await {
        Ok(pin) => {
            let _ = gw.append_event(
                persona_id,
                session_id,
                "checkpoint.pinned",
                json!({
                    "turn_id": turn_id,
                    "context_rev": pin.context_rev,
                    "checkpoint": pin.checkpoint,
                    "position": pin.position,
                }),
            );
            if let Err(err) = gw.apply_turn_event(
                persona_id,
                session_id,
                TurnEvent::ContextExtended {
                    turn_id: turn_id.to_string(),
                },
            ) {
                return Err(AttemptFailure::Turn(TurnError::new("state_error", err.message)));
            }
            metadata.insert("context_extension".to_string(), json!("acknowledged"));
            Ok(AttemptSuccess {
                context_rev: context_revision.context_rev,
                metadata,
            })
        }
        Err(extension_error) => {
            emit_local_log(
                gw,
                LogLevel::Warn,
                "context",
                "context.extension_failed",
                persona_id,
                session_id,
                vec![
                    ("turn_id", json!(turn_id)),
                    ("context_rev", json!(context_revision.context_rev)),
                    ("error", json!(extension_error)),
                ],
            );
            if let Err(err) = gw.apply_turn_event(
                persona_id,
                session_id,
                TurnEvent::NeedRebuild {
                    reason: format!("context extension failed: {extension_error}"),
                },
            ) {
                return Err(AttemptFailure::Turn(TurnError::new("state_error", err.message)));
            }
            let _ = gw.append_event(
                persona_id,
                session_id,
                "context.rebuilding",
                json!({
                    "turn_id": turn_id,
                    "context_rev": context_revision.context_rev,
                    "reason": extension_error,
                }),
            );
            match rebuild_context(
                gw,
                persona_id,
                session_id,
                turn_id,
                context_revision.context_rev,
                &extension_error,
            )
            .await
            {
                Ok(pin) => {
                    let _ = gw.append_event(
                        persona_id,
                        session_id,
                        "context.rebuilt",
                        json!({
                            "turn_id": turn_id,
                            "context_rev": pin.context_rev,
                            "checkpoint": pin.checkpoint,
                            "position": pin.position,
                        }),
                    );
                    let _ = gw.append_event(
                        persona_id,
                        session_id,
                        "checkpoint.pinned",
                        json!({
                            "turn_id": turn_id,
                            "context_rev": pin.context_rev,
                            "checkpoint": pin.checkpoint,
                            "position": pin.position,
                        }),
                    );
                    if let Err(err) = gw.apply_turn_event(
                        persona_id,
                        session_id,
                        TurnEvent::Rebuilt,
                    ) {
                        return Err(AttemptFailure::Turn(TurnError::new("state_error", err.message)));
                    }
                    metadata.insert("context_extension".to_string(), json!("rebuilt"));
                    Ok(AttemptSuccess {
                        context_rev: context_revision.context_rev,
                        metadata,
                    })
                }
                Err(rebuild_error) => {
                    let _ = gw.append_event(
                        persona_id,
                        session_id,
                        "context.rebuild_failed",
                        json!({
                            "turn_id": turn_id,
                            "context_rev": context_revision.context_rev,
                            "error": rebuild_error,
                        }),
                    );
                    emit_local_log(
                        gw,
                        LogLevel::Error,
                        "context",
                        "context.rebuild_failed",
                        persona_id,
                        session_id,
                        vec![
                            ("turn_id", json!(turn_id)),
                            ("error", json!(rebuild_error)),
                        ],
                    );
                    let _ = gw.apply_turn_event(
                        persona_id,
                        session_id,
                        TurnEvent::Fail {
                            turn_id: Some(turn_id.to_string()),
                            reason: format!("context rebuild failed: {rebuild_error}"),
                        },
                    );
                    let _ = gw.apply_turn_event(persona_id, session_id, TurnEvent::Recover);
                    metadata.insert("context_extension".to_string(), json!("rebuild_failed"));
                    metadata.insert("context_rebuild_error".to_string(), json!(rebuild_error));
                    Ok(AttemptSuccess {
                        context_rev: context_revision.context_rev,
                        metadata,
                    })
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn open_chat_stream_with_feedback(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    turn_id: &str,
    step_index: u32,
    request: ChatRequest,
    cancel: &CancelToken,
    catalog: &[FeedbackCueDef],
    earcons: &[EarconDef],
    voice_ctx: &VoiceContext,
) -> Result<(crate::loom::ChatEventStream, Option<String>), StreamFailure> {
    let deadline = tokio::time::Instant::now() + gw.options.turn_timeout;
    let delay = gw.options.auto_feedback_delay;
    let mut feedback_sleep = Box::pin(tokio::time::sleep(delay));
    let mut feedback_fired = delay.is_zero();
    let chat_fut = gw.backend.chat_stream(request.clone(), cancel.clone());
    tokio::pin!(chat_fut);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(StreamFailure {
                    error: TurnError::cancelled(),
                    maybe_loom: None,
                });
            }
            res = tokio::time::timeout_at(deadline, &mut chat_fut) => {
                match res {
                    Err(_) => {
                        return Err(StreamFailure {
                            error: TurnError::new("model_timeout", "model request timed out"),
                            maybe_loom: None,
                        });
                    }
                    Ok(Ok(stream)) => {
                        let _ = gw.append_event(
                            persona_id,
                            session_id,
                            "turn.model",
                            json!({
                                "turn_id": turn_id,
                                "step": step_index,
                                "alias": "chat",
                            }),
                        );
                        return Ok((stream, None));
                    }
                    Ok(Err(err)) => return Err(stream_failure_from_loom(err)),
                }
            }
            _ = &mut feedback_sleep, if !feedback_fired => {
                feedback_fired = true;
                if claim_auto_feedback(gw, persona_id, session_id).await {
                    let _ = emit_feedback_cue_event(
                        gw,
                        persona_id,
                        session_id,
                        Some(turn_id),
                        "thinking",
                        None,
                        "automatic",
                        catalog,
                        earcons,
                        voice_ctx,
                    ).await;
                }
            }
        }
    }
}

async fn run_ack_request(
    gw: &Arc<Gateway>,
    mut request: ChatRequest,
    timeout: Duration,
) -> Result<(), String> {
    request.tools.clear();
    request.sampling.enable_thinking = Some(false);
    request.checkpoint = None;
    let cancel = CancelToken::new();
    let fut = async {
        let mut stream = gw
            .backend
            .chat_stream(request, cancel)
            .await
            .map_err(|e| format!("{}: {e}", e.kind()))?;
        let mut text = String::new();
        let mut signals: Vec<ControlSignal> = Vec::new();
        let mut tool_calls = 0usize;
        let mut saw_finished = false;
        while let Some(item) = stream.recv().await {
            match item {
                Ok(ChatStreamEvent::ResponseStarted { .. }) => {}
                Ok(ChatStreamEvent::ReasoningDelta { .. }) => {}
                Ok(ChatStreamEvent::FreeTextDelta { text: delta }) => text.push_str(&delta),
                Ok(ChatStreamEvent::Control(signal)) => signals.push(signal),
                Ok(ChatStreamEvent::ToolCalls { calls }) => tool_calls += calls.len(),
                Ok(ChatStreamEvent::Usage { .. }) => {}
                Ok(ChatStreamEvent::Finished { .. }) => saw_finished = true,
                Ok(ChatStreamEvent::Error { error }) => {
                    return Err(format!("{}: {error}", error.kind()));
                }
                Ok(ChatStreamEvent::Cancelled) => return Err("cancelled".to_string()),
                Err(error) => return Err(format!("{}: {error}", error.kind())),
            }
        }
        if !saw_finished {
            return Err("stream ended without finish event".to_string());
        }
        if tool_calls > 0 {
            return Err(format!("expected context ack but got {tool_calls} tool call(s)"));
        }
        if !text.trim().is_empty() {
            return Err("expected control-only context ack but got free text".to_string());
        }
        if signals.len() != 1 || !matches!(signals[0], ControlSignal::ContextAck) {
            return Err(format!(
                "expected a single <context-ack/> control signal, got {} signal(s)",
                signals.len()
            ));
        }
        Ok(())
    };
    match tokio::time::timeout(timeout, fut).await {
        Ok(result) => result,
        Err(_) => Err("context ack request timed out".to_string()),
    }
}

fn canonical_ack_request(
    gw: &Arc<Gateway>,
    store: &PersonaStore,
    session_id: &str,
    context_rev: u64,
) -> Result<ChatRequest, String> {
    let session = store.get_session(session_id).map_err(|e| e.to_string())?;
    let system_text = read_session_text_file(store, &session.system_path).map_err(|e| e.to_string())?;
    let history = store.read_history(session_id).map_err(|e| e.to_string())?;
    let ephemeral = EphemeralTurnContext {
        include_line_discipline: false,
        ..Default::default()
    };
    let mut messages = CanonicalHistoryRenderer::render_messages(
        &system_text,
        &history,
        &ephemeral,
        None,
    )
    .map_err(|e| e.to_string())?;
    messages.push(ChatMessage::developer(EXTENSION_INSTRUCTION));
    let mut request = ChatRequest::new("chat", messages);
    request.sampling = sampling_from_config(&gw.config, "chat");
    let _route = gw.cache.prepare_request(session_id, context_rev, &mut request);
    request.checkpoint = None;
    Ok(request)
}

async fn run_extension_ack(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    new_context_rev: u64,
) -> Result<PinRecord, String> {
    let store = gw.store_arc(persona_id).map_err(|e| e.message)?;
    let request = canonical_ack_request(gw, &store, session_id, new_context_rev)?;
    run_ack_request(gw, request, gw.options.extension_timeout).await?;
    let pin = gw
        .cache
        .pin_after_commit(session_id, new_context_rev)
        .await
        .map_err(|e| format!("{}: {e}", e.kind()))?;
    drain_cache_events(gw, persona_id, session_id);
    Ok(pin)
}

async fn rebuild_context(
    gw: &Arc<Gateway>,
    persona_id: &str,
    session_id: &str,
    _turn_id: &str,
    context_rev: u64,
    reason: &str,
) -> Result<PinRecord, String> {
    gw.cache.mark_rebuilding(session_id, reason);
    drain_cache_events(gw, persona_id, session_id);
    let store = gw.store_arc(persona_id).map_err(|e| e.message)?;
    let request = canonical_ack_request(gw, &store, session_id, context_rev)?;
    run_ack_request(gw, request, gw.options.extension_timeout).await?;
    let pin = gw
        .cache
        .pin_after_commit(session_id, context_rev)
        .await
        .map_err(|e| format!("{}: {e}", e.kind()))?;
    drain_cache_events(gw, persona_id, session_id);
    Ok(pin)
}
