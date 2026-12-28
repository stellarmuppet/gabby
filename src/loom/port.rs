// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! `LoomBackend` port: typed chat streaming, input token counting, named
//! checkpoints, transcription, speech synthesis, and health/status. The
//! default adapter is HTTP/SSE against local `loom-serve`; an in-process
//! adapter can implement the same trait later. Assistant content leaving this
//! port is already split by the inner-most control-channel decoder into opaque
//! free text and typed `ControlSignal`s; raw tagged control text never crosses
//! this port.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio::sync::mpsc;

use crate::control::{ControlDecodeError, ControlSignal};
use crate::loom::cancel::CancelToken;
use crate::loom::models::BoxFuture;

#[derive(Debug, Clone, PartialEq, Error)]
pub enum LoomError {
    #[error("configuration error: {0}")]
    Config(String),
    #[error("unknown model alias {0:?}")]
    UnknownAlias(String),
    #[error("HTTP transport error: {0}")]
    Transport(String),
    #[error("request cancelled")]
    Cancelled,
    #[error("request timed out: {0}")]
    Timeout(String),
    #[error("invalid Loom request ({code}): {message}")]
    InvalidRequest {
        code: String,
        message: String,
    },
    #[error("Loom resource not found: {message}")]
    NotFound { message: String },
    #[error("Loom conflict ({code}): {message}")]
    Conflict { code: String, message: String },
    #[error("Loom busy ({code}): {message}")]
    Busy { code: String, message: String },
    #[error("Loom unavailable ({code}): {message}")]
    Unavailable { code: String, message: String },
    #[error("Loom HTTP {status}: {message}")]
    HttpStatus {
        status: u16,
        code: Option<String>,
        error_type: Option<String>,
        message: String,
    },
    #[error("remote stream error ({error_type}): {message}")]
    RemoteError {
        error_type: String,
        code: Option<String>,
        message: String,
    },
    #[error("Loom protocol error ({context}): {message}")]
    Protocol { context: String, message: String },
    #[error("control-channel boundary error: {0}")]
    Control(#[from] ControlDecodeError),
}

impl LoomError {
    pub fn kind(&self) -> &'static str {
        match self {
            LoomError::Config(_) => "config",
            LoomError::UnknownAlias(_) => "unknown_alias",
            LoomError::Transport(_) => "transport",
            LoomError::Cancelled => "cancelled",
            LoomError::Timeout(_) => "timeout",
            LoomError::InvalidRequest { .. } => "invalid_request",
            LoomError::NotFound { .. } => "not_found",
            LoomError::Conflict { .. } => "conflict",
            LoomError::Busy { .. } => "busy",
            LoomError::Unavailable { .. } => "unavailable",
            LoomError::HttpStatus { .. } => "http_status",
            LoomError::RemoteError { .. } => "remote_error",
            LoomError::Protocol { .. } => "protocol",
            LoomError::Control(_) => "control_boundary",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChatRole {
    System,
    Developer,
    User,
    Assistant,
    Tool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LoomFunctionCall {
    pub name: String,
    pub arguments: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LoomToolCall {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(rename = "type", default = "function_type")]
    pub call_type: String,
    pub function: LoomFunctionCall,
}

fn function_type() -> String {
    "function".to_string()
}

impl LoomToolCall {
    pub fn new(id: Option<String>, name: impl Into<String>, arguments: impl Into<String>) -> Self {
        Self {
            index: None,
            id,
            call_type: function_type(),
            function: LoomFunctionCall {
                name: name.into(),
                arguments: arguments.into(),
            },
        }
    }
}

/// One structured chat message segment. Message boundaries are preserved;
/// transcripts/instructions/model text are never concatenated into one string.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChatMessage {
    pub role: ChatRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<LoomToolCall>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_content: Option<String>,
}

impl ChatMessage {
    fn base(role: ChatRole, content: impl Into<String>) -> Self {
        Self {
            role,
            content: Some(content.into()),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            reasoning_content: None,
        }
    }

    pub fn system(content: impl Into<String>) -> Self {
        Self::base(ChatRole::System, content)
    }

    pub fn developer(content: impl Into<String>) -> Self {
        Self::base(ChatRole::Developer, content)
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self::base(ChatRole::User, content)
    }

    pub fn assistant(content: impl Into<String>) -> Self {
        Self::base(ChatRole::Assistant, content)
    }

    pub fn assistant_with_tool_calls(
        content: Option<String>,
        tool_calls: Vec<LoomToolCall>,
    ) -> Self {
        Self {
            role: ChatRole::Assistant,
            content,
            name: None,
            tool_calls: Some(tool_calls),
            tool_call_id: None,
            reasoning_content: None,
        }
    }

    pub fn tool(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: ChatRole::Tool,
            content: Some(content.into()),
            name: None,
            tool_calls: None,
            tool_call_id: Some(tool_call_id.into()),
            reasoning_content: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ChatSampling {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_k: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_thinking: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preserve_thinking: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChatRequest {
    pub alias: String,
    pub messages: Vec<ChatMessage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ToolSpec>,
    #[serde(default)]
    pub sampling: ChatSampling,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<String>,
}

impl ChatRequest {
    pub fn new(alias: impl Into<String>, messages: Vec<ChatMessage>) -> Self {
        Self {
            alias: alias.into(),
            messages,
            tools: Vec::new(),
            sampling: ChatSampling::default(),
            session_key: None,
            checkpoint: None,
        }
    }
}

/// Input-token count request (stateless; must not carry session/checkpoint).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChatCountRequest {
    pub alias: String,
    pub messages: Vec<ChatMessage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ToolSpec>,
    #[serde(default)]
    pub sampling: ChatSampling,
}

impl From<&ChatRequest> for ChatCountRequest {
    fn from(req: &ChatRequest) -> Self {
        Self {
            alias: req.alias.clone(),
            messages: req.messages.clone(),
            tools: req.tools.clone(),
            sampling: req.sampling.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TokenUsage {
    #[serde(default)]
    pub prompt_tokens: u64,
    #[serde(default)]
    pub completion_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
    #[serde(default)]
    pub cached_tokens: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RequestTimings {
    #[serde(default)]
    pub cache_n: Option<u64>,
    #[serde(default)]
    pub prompt_n: Option<u64>,
    #[serde(default)]
    pub prompt_ms: Option<f64>,
    #[serde(default)]
    pub prompt_per_second: Option<f64>,
    #[serde(default)]
    pub predicted_n: Option<u64>,
    #[serde(default)]
    pub predicted_ms: Option<f64>,
    #[serde(default)]
    pub predicted_per_second: Option<f64>,
    #[serde(default)]
    pub queue_ms: Option<f64>,
    #[serde(default)]
    pub draft_n: Option<u64>,
    #[serde(default)]
    pub draft_n_accepted: Option<u64>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Typed events leaving the model adapter boundary. Assistant content is
/// already control-decoded: `FreeTextDelta` is opaque free text and
/// `Control` is a typed signal. Reasoning and tool calls remain separate
/// typed channels.
#[derive(Debug, Clone, PartialEq)]
pub enum ChatStreamEvent {
    ResponseStarted {
        id: Option<String>,
        model: Option<String>,
    },
    ReasoningDelta {
        text: String,
    },
    FreeTextDelta {
        text: String,
    },
    Control(ControlSignal),
    ToolCalls {
        calls: Vec<LoomToolCall>,
    },
    Usage {
        usage: TokenUsage,
        timings: RequestTimings,
    },
    Finished {
        finish_reason: String,
    },
    Error {
        error: LoomError,
    },
    Cancelled,
}

pub type ChatEventStream = mpsc::Receiver<Result<ChatStreamEvent, LoomError>>;
pub type SpeechEventStream = mpsc::Receiver<Result<SpeechStreamEvent, LoomError>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointRequest {
    pub alias: String,
    pub name: String,
    /// Required for pin; optional/ignored for delete/suspend.
    pub session_key: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CheckpointInfo {
    pub checkpoint: String,
    #[serde(default)]
    pub position: Option<u64>,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub host_snapshot_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioFile {
    pub filename: String,
    pub media_type: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TranscribeRequest {
    pub alias: String,
    pub audio: AudioFile,
    pub language: Option<String>,
    pub prompt: Option<String>,
    pub temperature: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TranscribeTimings {
    #[serde(default)]
    pub service_ms: Option<f64>,
    #[serde(default)]
    pub first_transcript_ms: Option<f64>,
    #[serde(default)]
    pub input_audio_ms: Option<f64>,
    #[serde(default)]
    pub service_realtime_factor: Option<f64>,
    #[serde(default)]
    pub decode_ms: Option<f64>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TranscribeResult {
    pub alias: String,
    pub deployment: String,
    pub preset: String,
    pub text: String,
    pub timings: TranscribeTimings,
    pub metrics_header: Option<Value>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SpeechFormat {
    /// SSE `speech.audio.delta`/`speech.audio.done` events with base64 PCM16.
    Sse,
    /// Binary `audio/pcm` response stream (24 kHz mono PCM16).
    Pcm,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpeechRequest {
    pub alias: String,
    pub input: String,
    pub voice: String,
    pub instructions: Option<String>,
    pub speed: Option<f64>,
    pub seed: Option<u64>,
    pub format: SpeechFormat,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SpeechStreamEvent {
    AudioDelta {
        pcm: Vec<u8>,
        position: Option<u64>,
        frames: Option<u64>,
        sample_rate: u32,
        channels: u16,
    },
    Done {
        frames: u64,
        metrics: Option<Value>,
    },
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeploymentStatus {
    pub id: String,
    pub registration: String,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub device: Option<String>,
    #[serde(default)]
    pub pool: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AliasHealth {
    pub alias: String,
    pub deployment: String,
    pub preset: String,
    pub endpoint: String,
    pub ready: bool,
    pub registration: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoomHealth {
    pub endpoints: BTreeMap<String, Vec<DeploymentStatus>>,
    pub aliases: BTreeMap<String, AliasHealth>,
    pub all_aliases_ready: bool,
}

/// Port for Loom backend operations. All application code talks to aliases
/// through this trait; the default implementation is HTTP/SSE (`LoomHttpClient`).
pub trait LoomBackend: Send + Sync {
    fn chat_stream<'a>(
        &'a self,
        request: ChatRequest,
        cancel: CancelToken,
    ) -> BoxFuture<'a, Result<ChatEventStream, LoomError>>;

    fn count_chat_input<'a>(
        &'a self,
        request: ChatCountRequest,
    ) -> BoxFuture<'a, Result<u64, LoomError>>;

    fn pin_checkpoint<'a>(
        &'a self,
        request: CheckpointRequest,
    ) -> BoxFuture<'a, Result<CheckpointInfo, LoomError>>;

    fn delete_checkpoint<'a>(
        &'a self,
        request: CheckpointRequest,
    ) -> BoxFuture<'a, Result<CheckpointInfo, LoomError>>;

    fn suspend_checkpoint<'a>(
        &'a self,
        request: CheckpointRequest,
    ) -> BoxFuture<'a, Result<CheckpointInfo, LoomError>>;

    fn transcribe<'a>(
        &'a self,
        request: TranscribeRequest,
    ) -> BoxFuture<'a, Result<TranscribeResult, LoomError>>;

    fn synthesize<'a>(
        &'a self,
        request: SpeechRequest,
        cancel: CancelToken,
    ) -> BoxFuture<'a, Result<SpeechEventStream, LoomError>>;

    fn health<'a>(&'a self) -> BoxFuture<'a, Result<LoomHealth, LoomError>>;
}
