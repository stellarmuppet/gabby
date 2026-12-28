// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! User-agent interaction/speech actor: owns TTS synthesis/streaming off the
//! core session actor's critical path (design §5.5, §6.1, §7). It consumes a
//! structured speech plan from `response.final` / ephemeral feedback cues,
//! calls the configured `tts` alias through the `LoomBackend` port, and emits
//! live-only `playback.started/audio/finished/interrupted/failed` events to
//! attached user agents. Context extension/commit in the session runner
//! proceeds concurrently with this synthesis.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::config::{GabbyConfig, JsonlLogger, LogLevel, LogRecord};
use crate::daemons::gateway::GatewayEvent;
use crate::loom::{CancelToken, LoomBackend, SpeechFormat, SpeechRequest, SpeechStreamEvent};
use crate::protocol::records::SessionEvent;
use tokio::sync::broadcast;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResolvedVoice {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpeechPlan {
    pub kind: &'static str,
    pub persona_id: String,
    pub session_id: String,
    pub turn_id: Option<String>,
    pub utterance_id: Option<String>,
    pub cue_id: Option<String>,
    pub input: String,
    pub voice: ResolvedVoice,
    pub alias: String,
}

struct ActivePlayback {
    playback_id: String,
    kind: &'static str,
    cancel: CancelToken,
}

#[derive(Default)]
struct SpeechInner {
    active: HashMap<(String, String), Vec<ActivePlayback>>,
}

pub struct SpeechActor {
    backend: Arc<dyn LoomBackend>,
    config: GabbyConfig,
    events_tx: broadcast::Sender<GatewayEvent>,
    logger: Option<Arc<JsonlLogger>>,
    inner: Mutex<SpeechInner>,
}

impl SpeechActor {
    pub fn new(
        backend: Arc<dyn LoomBackend>,
        config: GabbyConfig,
        events_tx: broadcast::Sender<GatewayEvent>,
        logger: Option<Arc<JsonlLogger>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            backend,
            config,
            events_tx,
            logger,
            inner: Mutex::new(SpeechInner::default()),
        })
    }

    pub fn tts_alias(&self) -> &'static str {
        "tts"
    }

    /// Resolve the configured tts alias; returns an explicit error when the
    /// alias is missing from configuration.
    pub fn default_voice_id(&self) -> Option<String> {
        self.config
            .alias("tts")
            .and_then(|alias| alias.attributes.get("voice"))
            .and_then(Value::as_str)
            .map(str::to_string)
    }

    pub fn tts_alias_configured(&self) -> bool {
        self.config.alias("tts").is_some()
    }

    fn log(
        &self,
        level: LogLevel,
        event: &str,
        persona_id: Option<&str>,
        session_id: Option<&str>,
        fields: Vec<(&str, Value)>,
    ) {
        let Some(logger) = &self.logger else {
            return;
        };
        let mut record = LogRecord::new(level, "speech", event);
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

    fn emit_live(&self, persona_id: &str, session_id: &str, event_type: &str, data: Value) {
        let mut event = SessionEvent::new(session_id, 0, event_type, data);
        event.rev = 0;
        let _ = self.events_tx.send(GatewayEvent {
            persona_id: persona_id.to_string(),
            event,
            live_only: true,
        });
    }

    fn remove_active(&self, key: &(String, String), playback_id: &str) {
        if let Ok(mut inner) = self.inner.lock() {
            if let Some(list) = inner.active.get_mut(key) {
                list.retain(|p| p.playback_id != playback_id);
                if list.is_empty() {
                    inner.active.remove(key);
                }
            }
        }
    }

    fn active_playbacks(&self, persona_id: &str, session_id: &str) -> Vec<(String, &'static str)> {
        let key = (persona_id.to_string(), session_id.to_string());
        self.inner
            .lock()
            .ok()
            .and_then(|inner| {
                inner.active.get(&key).map(|list| {
                    list.iter()
                        .map(|p| (p.playback_id.clone(), p.kind))
                        .collect()
                })
            })
            .unwrap_or_default()
    }

    /// Cancel all active playbacks for a session (used by barge-in/interrupt
    /// and by a new final response replacing an older one).
    pub fn interrupt_session(&self, persona_id: &str, session_id: &str, reason: &str) -> usize {
        let key = (persona_id.to_string(), session_id.to_string());
        let tokens: Vec<(String, &'static str, CancelToken)> = {
            let Ok(mut inner) = self.inner.lock() else {
                return 0;
            };
            match inner.active.remove(&key) {
                Some(list) => list
                    .into_iter()
                    .map(|p| (p.playback_id, p.kind, p.cancel))
                    .collect(),
                None => Vec::new(),
            }
        };
        let count = tokens.len();
        for (playback_id, kind, cancel) in tokens {
            cancel.cancel();
            self.emit_live(
                persona_id,
                session_id,
                "playback.interrupted",
                json!({
                    "playback_id": &playback_id,
                    "kind": kind,
                    "reason": reason,
                }),
            );
        }
        count
    }

    /// Start TTS synthesis for a final spoken response. Returns the assigned
    /// playback id; the synthesis task runs in the background so the session
    /// runner can immediately extend/commit canonical context.
    pub fn speak_response(self: &Arc<Self>, plan: SpeechPlan) -> String {
        // A new final response supersedes any earlier playback for the session.
        if !self.active_playbacks(&plan.persona_id, &plan.session_id).is_empty() {
            self.interrupt_session(&plan.persona_id, &plan.session_id, "superseded");
        }
        self.spawn_plan(plan)
    }

    /// Speak the spoken channel of an ephemeral feedback cue (if any).
    pub fn speak_feedback(self: &Arc<Self>, plan: SpeechPlan) {
        if plan.input.trim().is_empty() {
            return;
        }
        let _ = self.spawn_plan(plan);
    }

    fn spawn_plan(self: &Arc<Self>, plan: SpeechPlan) -> String {
        let playback_id = format!("pb-{}", uuid::Uuid::new_v4());
        let cancel = CancelToken::new();
        let key = (plan.persona_id.clone(), plan.session_id.clone());
        if let Ok(mut inner) = self.inner.lock() {
            inner
                .active
                .entry(key.clone())
                .or_default()
                .push(ActivePlayback {
                    playback_id: playback_id.clone(),
                    kind: plan.kind,
                    cancel: cancel.clone(),
                });
        }
        let actor = Arc::clone(self);
        let task_playback_id = playback_id.clone();
        tokio::spawn(async move {
            actor
                .run_playback(task_playback_id, plan, cancel)
                .await;
        });
        playback_id
    }

    async fn run_playback(&self, playback_id: String, plan: SpeechPlan, cancel: CancelToken) {
        let key = (plan.persona_id.clone(), plan.session_id.clone());
        let alias = plan.alias.clone();
        let voice_json = serde_json::to_value(&plan.voice).unwrap_or(Value::Null);
        self.emit_live(
            &plan.persona_id,
            &plan.session_id,
            "playback.started",
            json!({
                "playback_id": &playback_id,
                "kind": plan.kind,
                "turn_id": plan.turn_id,
                "utterance_id": plan.utterance_id,
                "cue_id": plan.cue_id,
                "alias": alias,
                "voice": voice_json,
                "sample_rate": 24000,
                "channels": 1,
            }),
        );
        self.log(
            LogLevel::Info,
            "playback.started",
            Some(&plan.persona_id),
            Some(&plan.session_id),
            vec![
                ("playback_id", json!(&playback_id)),
                ("kind", json!(plan.kind)),
                ("alias", json!(alias)),
                ("turn_id", json!(plan.turn_id)),
            ],
        );
        if !self.tts_alias_configured() {
            self.remove_active(&key, &playback_id);
            self.emit_live(
                &plan.persona_id,
                &plan.session_id,
                "playback.failed",
                json!({
                    "playback_id": &playback_id,
                    "kind": plan.kind,
                    "error": "tts alias is not configured",
                    "error_kind": "unknown_alias",
                }),
            );
            return;
        }
        let request = SpeechRequest {
            alias,
            input: plan.input.clone(),
            voice: plan.voice.id.clone(),
            instructions: plan.voice.instructions.clone(),
            speed: plan.voice.speed,
            seed: plan.voice.seed,
            format: SpeechFormat::Sse,
        };
        let stream_result = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                self.remove_active(&key, &playback_id);
                self.emit_live(
                    &plan.persona_id,
                    &plan.session_id,
                    "playback.interrupted",
                    json!({"playback_id": &playback_id, "kind": plan.kind, "reason": "cancelled"}),
                );
                return;
            }
            res = self.backend.synthesize(request, cancel.clone()) => res,
        };
        let mut stream = match stream_result {
            Ok(stream) => stream,
            Err(err) => {
                self.remove_active(&key, &playback_id);
                let error_kind = err.kind();
                let cancelled = matches!(err, crate::loom::LoomError::Cancelled);
                if cancelled {
                    self.emit_live(
                        &plan.persona_id,
                        &plan.session_id,
                        "playback.interrupted",
                        json!({"playback_id": &playback_id, "kind": plan.kind, "reason": "cancelled"}),
                    );
                } else {
                    self.emit_live(
                        &plan.persona_id,
                        &plan.session_id,
                        "playback.failed",
                        json!({
                            "playback_id": &playback_id,
                            "kind": plan.kind,
                            "error": err.to_string(),
                            "error_kind": error_kind,
                        }),
                    );
                    self.log(
                        LogLevel::Warn,
                        "playback.failed",
                        Some(&plan.persona_id),
                        Some(&plan.session_id),
                        vec![
                            ("playback_id", json!(&playback_id)),
                            ("error_kind", json!(error_kind)),
                            ("error", json!(err.to_string())),
                        ],
                    );
                }
                return;
            }
        };
        let mut total_frames: u64 = 0;
        #[allow(unused_assignments)]
        let mut metrics: Option<Value> = None;
        loop {
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    self.remove_active(&key, &playback_id);
                    self.emit_live(
                        &plan.persona_id,
                        &plan.session_id,
                        "playback.interrupted",
                        json!({"playback_id": &playback_id, "kind": plan.kind, "reason": "cancelled"}),
                    );
                    return;
                }
                next = stream.recv() => next,
            };
            match next {
                Some(Ok(SpeechStreamEvent::AudioDelta {
                    pcm,
                    position,
                    frames,
                    sample_rate,
                    channels,
                })) => {
                    total_frames = total_frames
                        .max(position.unwrap_or(total_frames) + frames.unwrap_or(0));
                    let encoded = base64::engine::general_purpose::STANDARD.encode(&pcm);
                    self.emit_live(
                        &plan.persona_id,
                        &plan.session_id,
                        "playback.audio",
                        json!({
                            "playback_id": &playback_id,
                            "kind": plan.kind,
                            "pcm_base64": encoded,
                            "pcm_bytes": pcm.len(),
                            "position": position,
                            "frames": frames,
                            "sample_rate": sample_rate,
                            "channels": channels,
                        }),
                    );
                }
                Some(Ok(SpeechStreamEvent::Done { frames, metrics: m })) => {
                    total_frames = total_frames.max(frames);
                    metrics = m;
                    break;
                }
                Some(Ok(SpeechStreamEvent::Cancelled)) => {
                    self.remove_active(&key, &playback_id);
                    self.emit_live(
                        &plan.persona_id,
                        &plan.session_id,
                        "playback.interrupted",
                        json!({"playback_id": &playback_id, "kind": plan.kind, "reason": "cancelled"}),
                    );
                    return;
                }
                Some(Err(err)) => {
                    self.remove_active(&key, &playback_id);
                    let error_kind = err.kind();
                    if matches!(err, crate::loom::LoomError::Cancelled) {
                        self.emit_live(
                            &plan.persona_id,
                            &plan.session_id,
                            "playback.interrupted",
                            json!({"playback_id": &playback_id, "kind": plan.kind, "reason": "cancelled"}),
                        );
                    } else {
                        self.emit_live(
                            &plan.persona_id,
                            &plan.session_id,
                            "playback.failed",
                            json!({
                                "playback_id": &playback_id,
                                "kind": plan.kind,
                                "error": err.to_string(),
                                "error_kind": error_kind,
                            }),
                        );
                        self.log(
                            LogLevel::Warn,
                            "playback.failed",
                            Some(&plan.persona_id),
                            Some(&plan.session_id),
                            vec![
                                ("playback_id", json!(&playback_id)),
                                ("error_kind", json!(error_kind)),
                                ("error", json!(err.to_string())),
                            ],
                        );
                    }
                    return;
                }
                None => {
                    self.remove_active(&key, &playback_id);
                    self.emit_live(
                        &plan.persona_id,
                        &plan.session_id,
                        "playback.failed",
                        json!({
                            "playback_id": &playback_id,
                            "kind": plan.kind,
                            "error": "speech stream ended without done event",
                            "error_kind": "protocol",
                        }),
                    );
                    return;
                }
            }
        }
        self.remove_active(&key, &playback_id);
        self.emit_live(
            &plan.persona_id,
            &plan.session_id,
            "playback.finished",
            json!({
                "playback_id": &playback_id,
                "kind": plan.kind,
                "turn_id": plan.turn_id,
                "utterance_id": plan.utterance_id,
                "cue_id": plan.cue_id,
                "frames": total_frames,
                "metrics": metrics,
            }),
        );
        self.log(
            LogLevel::Info,
            "playback.finished",
            Some(&plan.persona_id),
            Some(&plan.session_id),
            vec![
                ("playback_id", json!(&playback_id)),
                ("kind", json!(plan.kind)),
                ("frames", json!(total_frames)),
            ],
        );
    }
}
