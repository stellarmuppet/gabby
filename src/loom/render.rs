// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Canonical history renderer: turns committed `history.jsonl` records plus
//! ephemeral turn context into structured chat messages with preserved message
//! boundaries. Free text (transcripts, responses, summaries) appears only in
//! its own message content; ephemeral instructions/line discipline/turn
//! signals never enter history and are rendered as separate developer
//! segments.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::control::line_discipline::line_discipline_text;
use crate::control::VoiceDirective;
use crate::loom::port::{ChatMessage, ChatRequest, ChatSampling, ToolSpec};
use crate::protocol::records::{AssistantHistory, HistoryRecord, RecordError};

#[derive(Debug, Error)]
pub enum RenderError {
    #[error("history record error: {0}")]
    Record(#[from] RecordError),
    #[error("failed to serialize turn signal: {0}")]
    Signal(#[source] serde_json::Error),
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResponseStyle {
    Natural,
    Concise,
    Warm,
    Playful,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FollowUpHint {
    None,
    AskFollowUp,
    OfferChoice,
    KeepListening,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResponseModality {
    Spoken,
    SpokenAndDisplayed,
    DisplayedAllowed,
}

impl Default for ResponseModality {
    fn default() -> Self {
        ResponseModality::Spoken
    }
}

/// Typed ephemeral turn signal (state-machine directives; never persisted in
/// history). Textual rendering is JSON under a separate developer segment and
/// contains no transcript/response free text.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TurnSignal {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_style: Option<ResponseStyle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_sentences: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follow_up: Option<FollowUpHint>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub close_mic: bool,
    #[serde(default)]
    pub response_modality: ResponseModality,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voice: Option<VoiceDirective>,
}

/// Ephemeral turn context assembled from session `turn_suffix.txt`, typed turn
/// signal, and line-discipline schema. Never persisted into history.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EphemeralTurnContext {
    #[serde(default)]
    pub turn_suffix: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_signal: Option<TurnSignal>,
    #[serde(default)]
    pub include_line_discipline: bool,
}

impl Default for EphemeralTurnContext {
    fn default() -> Self {
        Self {
            turn_suffix: String::new(),
            turn_signal: None,
            include_line_discipline: true,
        }
    }
}

impl EphemeralTurnContext {
    /// Convert to a typed `TurnSignal` struct (the state machine fills this).
    pub fn signal_map(&self) -> Map<String, Value> {
        match &self.turn_signal {
            Some(signal) => serde_json::to_value(signal)
                .ok()
                .and_then(|v| v.as_object().cloned())
                .unwrap_or_default(),
            None => Map::new(),
        }
    }
}

pub struct CanonicalHistoryRenderer;

impl CanonicalHistoryRenderer {
    /// Render system prompt + committed history + ephemeral developer
    /// segments + current user utterance into ordered chat messages.
    pub fn render_messages(
        system_text: &str,
        history: &[HistoryRecord],
        ephemeral: &EphemeralTurnContext,
        current_utterance: Option<&str>,
    ) -> Result<Vec<ChatMessage>, RenderError> {
        let mut messages = Vec::new();
        if !system_text.is_empty() {
            messages.push(ChatMessage::system(system_text));
        }
        for record in history {
            record.validate()?;
            match record {
                HistoryRecord::Turn {
                    turn_id,
                    user_text,
                    assistant,
                    metadata,
                    ..
                } => {
                    messages.push(ChatMessage::user(user_text.clone()));
                    match assistant {
                        AssistantHistory::Speak { text, .. } => {
                            messages.push(ChatMessage::assistant(text.clone()));
                        }
                        AssistantHistory::Silence { .. } => {
                            // Validated silence policy: structured silence is
                            // rendered as an empty assistant turn, never as
                            // injected control markup in free text.
                            let _ = (turn_id, metadata);
                            messages.push(ChatMessage::assistant(""));
                        }
                    }
                }
                HistoryRecord::BargeIn {
                    user_text, metadata, ..
                } => {
                    let _ = metadata;
                    // Separate developer context marker; never shares the
                    // transcript string.
                    messages.push(ChatMessage::developer(
                        "The user interrupted the previous assistant turn.",
                    ));
                    messages.push(ChatMessage::user(user_text.clone()));
                }
                HistoryRecord::Compaction {
                    summary_text, metadata, ..
                } => {
                    let _ = metadata;
                    // Separate context record/message holding the opaque blob.
                    messages.push(ChatMessage::developer(summary_text.clone()));
                }
            }
        }
        if !ephemeral.turn_suffix.is_empty() {
            messages.push(ChatMessage::developer(ephemeral.turn_suffix.clone()));
        }
        if ephemeral.include_line_discipline {
            messages.push(ChatMessage::developer(line_discipline_text()));
        }
        if let Some(signal) = &ephemeral.turn_signal {
            let rendered = render_turn_signal(signal)?;
            messages.push(ChatMessage::developer(rendered));
        }
        if let Some(utterance) = current_utterance {
            messages.push(ChatMessage::user(utterance));
        }
        if messages.is_empty() {
            // A valid chat request requires at least one message.
            messages.push(ChatMessage::system(""));
        }
        Ok(messages)
    }

    pub fn render_request(
        alias: &str,
        system_text: &str,
        history: &[HistoryRecord],
        ephemeral: &EphemeralTurnContext,
        current_utterance: Option<&str>,
        tools: Vec<ToolSpec>,
        sampling: ChatSampling,
    ) -> Result<ChatRequest, RenderError> {
        let messages =
            Self::render_messages(system_text, history, ephemeral, current_utterance)?;
        Ok(ChatRequest {
            alias: alias.to_string(),
            messages,
            tools,
            sampling,
            session_key: None,
            checkpoint: None,
        })
    }
}

/// Render a typed TurnSignal as a separate instruction segment (structured
/// JSON values only; no transcript/response free text).
pub fn render_turn_signal(signal: &TurnSignal) -> Result<String, RenderError> {
    let value = serde_json::to_value(signal).map_err(RenderError::Signal)?;
    Ok(format!("Turn signal (JSON): {value}"))
}
