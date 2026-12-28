// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! HTTP/SSE adapter for local `loom-serve` implementing [`LoomBackend`].
//!
//! - Selects deployments explicitly via `X-Loom-Model` + `model` body field
//!   resolved from logical aliases (`chat`, `quick-asr`, `quality-asr`, `tts`).
//! - Chat streaming parses SSE chunks into typed `ChatStreamEvent`s and runs
//!   the inner-most control-channel decoder on assistant content deltas.
//! - Cancellation closes the HTTP stream and emits `Cancelled`.
//! - No TLS features are enabled (local HTTP only).

use std::collections::BTreeMap;
use std::time::Duration;

use base64::Engine;
use futures_util::StreamExt;
use reqwest::Response;
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::config::GabbyConfig;
use crate::control::{BoundaryEvent, ControlChannelDecoder};
use crate::loom::cancel::CancelToken;
use crate::loom::models::{validate_checkpoint_name, BoxFuture, ModelRegistry, ResolvedModel};
use crate::loom::port::{
    AliasHealth, AudioFile, ChatCountRequest, ChatEventStream, ChatMessage, ChatRequest,
    ChatSampling, ChatStreamEvent, CheckpointInfo, CheckpointRequest, DeploymentStatus,
    LoomBackend, LoomError, LoomHealth, RequestTimings, SpeechEventStream, SpeechFormat,
    SpeechRequest, SpeechStreamEvent, TokenUsage, ToolSpec, TranscribeRequest, TranscribeResult,
    TranscribeTimings,
};
use crate::loom::sse::SseParser;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_CONTROL_TIMEOUT: Duration = Duration::from_secs(60);

pub struct LoomHttpClient {
    client: reqwest::Client,
    models: ModelRegistry,
    control_timeout: Duration,
}

impl LoomHttpClient {
    pub fn new(models: ModelRegistry) -> Result<Self, LoomError> {
        Self::with_timeouts(models, DEFAULT_CONNECT_TIMEOUT, DEFAULT_CONTROL_TIMEOUT)
    }

    pub fn with_timeouts(
        models: ModelRegistry,
        connect_timeout: Duration,
        control_timeout: Duration,
    ) -> Result<Self, LoomError> {
        let client = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .build()
            .map_err(|e| LoomError::Transport(format!("failed to build HTTP client: {e}")))?;
        Ok(Self {
            client,
            models,
            control_timeout,
        })
    }

    pub fn from_config(config: &GabbyConfig) -> Result<Self, LoomError> {
        Self::new(ModelRegistry::from_config(config)?)
    }

    pub fn models(&self) -> &ModelRegistry {
        &self.models
    }

    fn resolve(&self, alias: &str) -> Result<ResolvedModel, LoomError> {
        self.models.resolve(alias).cloned()
    }
}

fn map_transport(context: &str, err: reqwest::Error) -> LoomError {
    if err.is_timeout() {
        LoomError::Timeout(format!("{context}: {err}"))
    } else {
        LoomError::Transport(format!("{context}: {err}"))
    }
}

fn json_protocol(context: &str, err: serde_json::Error) -> LoomError {
    LoomError::Protocol {
        context: context.to_string(),
        message: err.to_string(),
    }
}

async fn response_error(response: Response, context: &str) -> LoomError {
    let status = response.status().as_u16();
    let body = match response.bytes().await {
        Ok(bytes) => bytes,
        Err(err) => {
            return LoomError::HttpStatus {
                status,
                code: None,
                error_type: None,
                message: format!("{context}: failed to read error body: {err}"),
            };
        }
    };
    parse_error_body(status, &body)
}

fn parse_error_body(status: u16, body: &[u8]) -> LoomError {
    let text = String::from_utf8_lossy(body).to_string();
    let parsed: Option<(String, Option<String>, Option<String>)> = serde_json::from_str::<Value>(&text)
        .ok()
        .and_then(|v| {
            let err = v.get("error")?;
            let message = err.get("message")?.as_str()?.to_string();
            let code = err.get("code").and_then(Value::as_str).map(str::to_string);
            let error_type = err.get("type").and_then(Value::as_str).map(str::to_string);
            Some((message, code, error_type))
        });
    let (message, code, error_type) = match parsed {
        Some((message, code, error_type)) => (message, code, error_type),
        None => {
            let message = if text.trim().is_empty() {
                format!("HTTP {status}")
            } else {
                text.trim().to_string()
            };
            return LoomError::HttpStatus {
                status,
                code: None,
                error_type: None,
                message,
            };
        }
    };
    match status {
        404 => LoomError::NotFound { message },
        400 => LoomError::InvalidRequest {
            code: code.unwrap_or_else(|| "INVALID_ARGUMENT".to_string()),
            message,
        },
        409 => {
            let code = code.unwrap_or_else(|| "CONFLICT".to_string());
            if code == "ALREADY_EXISTS" {
                LoomError::Conflict { code, message }
            } else {
                LoomError::Busy { code, message }
            }
        }
        503 => LoomError::Unavailable {
            code: code.unwrap_or_else(|| "UNAVAILABLE".to_string()),
            message,
        },
        _ => LoomError::HttpStatus {
            status,
            code,
            error_type,
            message,
        },
    }
}

fn parse_sse_error(data: &str) -> Option<LoomError> {
    let value: Value = serde_json::from_str(data).ok()?;
    let err = value.get("error")?;
    let message = err
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("remote stream error")
        .to_string();
    let code = err.get("code").and_then(Value::as_str).map(str::to_string);
    let error_type = err
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("loom_output_error")
        .to_string();
    Some(LoomError::RemoteError {
        error_type,
        code,
        message,
    })
}

fn tools_json(tools: &[ToolSpec]) -> Result<Value, LoomError> {
    let mut out = Vec::with_capacity(tools.len());
    for tool in tools {
        out.push(serde_json::json!({
            "type": "function",
            "function": {
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.parameters,
            }
        }));
    }
    Ok(Value::Array(out))
}

fn insert_sampling(map: &mut Map<String, Value>, sampling: &ChatSampling) {
    if let Some(v) = sampling.max_tokens {
        map.insert("max_tokens".to_string(), Value::from(v));
    }
    if let Some(v) = sampling.temperature {
        map.insert("temperature".to_string(), Value::from(v));
    }
    if let Some(v) = sampling.top_p {
        map.insert("top_p".to_string(), Value::from(v));
    }
    if let Some(v) = sampling.top_k {
        map.insert("top_k".to_string(), Value::from(v));
    }
    if let Some(v) = sampling.seed {
        map.insert("seed".to_string(), Value::from(v));
    }
    if let Some(v) = sampling.enable_thinking {
        map.insert("enable_thinking".to_string(), Value::from(v));
    }
    if let Some(v) = &sampling.reasoning_effort {
        map.insert(
            "reasoning_effort".to_string(),
            Value::String(v.clone()),
        );
    }
    if let Some(v) = sampling.preserve_thinking {
        map.insert("preserve_thinking".to_string(), Value::from(v));
    }
}

fn chat_body(
    model: &ResolvedModel,
    messages: &[ChatMessage],
    tools: &[ToolSpec],
    sampling: &ChatSampling,
    stream: bool,
) -> Result<Value, LoomError> {
    let mut map = Map::new();
    map.insert("model".to_string(), Value::String(model.deployment.clone()));
    map.insert(
        "messages".to_string(),
        serde_json::to_value(messages).map_err(|e| json_protocol("messages", e))?,
    );
    if !tools.is_empty() {
        map.insert("tools".to_string(), tools_json(tools)?);
    }
    insert_sampling(&mut map, sampling);
    if stream {
        map.insert("stream".to_string(), Value::Bool(true));
        map.insert(
            "stream_options".to_string(),
            serde_json::json!({"include_usage": true}),
        );
    }
    Ok(Value::Object(map))
}

fn parse_usage(value: &Value) -> Result<TokenUsage, LoomError> {
    let obj = value.as_object().ok_or_else(|| LoomError::Protocol {
        context: "chat usage".to_string(),
        message: "usage must be an object".to_string(),
    })?;
    let get_u64 = |key: &str| -> Result<u64, LoomError> {
        obj.get(key)
            .and_then(Value::as_u64)
            .ok_or_else(|| LoomError::Protocol {
                context: "chat usage".to_string(),
                message: format!("usage.{key} must be a nonnegative integer"),
            })
    };
    let cached_tokens = obj
        .get("prompt_tokens_details")
        .and_then(|details| details.get("cached_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Ok(TokenUsage {
        prompt_tokens: get_u64("prompt_tokens")?,
        completion_tokens: get_u64("completion_tokens")?,
        total_tokens: get_u64("total_tokens")?,
        cached_tokens,
    })
}

fn parse_timings(value: &Value) -> Result<RequestTimings, LoomError> {
    if value.is_null() {
        return Ok(RequestTimings::default());
    }
    serde_json::from_value(value.clone()).map_err(|e| json_protocol("chat timings", e))
}

fn parse_tool_call(value: &Value) -> Result<crate::loom::port::LoomToolCall, LoomError> {
    let obj = value.as_object().ok_or_else(|| LoomError::Protocol {
        context: "chat tool_calls".to_string(),
        message: "tool call must be an object".to_string(),
    })?;
    let index = match obj.get("index") {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => Some(
            n.as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| LoomError::Protocol {
                    context: "chat tool_calls".to_string(),
                    message: "tool call index must be a u32".to_string(),
                })?,
        ),
        Some(_) => {
            return Err(LoomError::Protocol {
                context: "chat tool_calls".to_string(),
                message: "tool call index must be an integer".to_string(),
            });
        }
    };
    let id = match obj.get("id") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        Some(_) => {
            return Err(LoomError::Protocol {
                context: "chat tool_calls".to_string(),
                message: "tool call id must be a non-empty string".to_string(),
            });
        }
    };
    let call_type = match obj.get("type") {
        None | Some(Value::Null) => "function".to_string(),
        Some(Value::String(s)) => s.clone(),
        Some(_) => {
            return Err(LoomError::Protocol {
                context: "chat tool_calls".to_string(),
                message: "tool call type must be a string".to_string(),
            });
        }
    };
    if call_type != "function" {
        return Err(LoomError::Protocol {
            context: "chat tool_calls".to_string(),
            message: format!("unsupported tool call type {call_type:?}"),
        });
    }
    let function = obj
        .get("function")
        .and_then(Value::as_object)
        .ok_or_else(|| LoomError::Protocol {
            context: "chat tool_calls".to_string(),
            message: "tool call function must be an object".to_string(),
        })?;
    let name = function
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| LoomError::Protocol {
            context: "chat tool_calls".to_string(),
            message: "tool call function.name must be a non-empty string".to_string(),
        })?
        .to_string();
    let arguments = function
        .get("arguments")
        .and_then(Value::as_str)
        .ok_or_else(|| LoomError::Protocol {
            context: "chat tool_calls".to_string(),
            message: "tool call function.arguments must be a string".to_string(),
        })?
        .to_string();
    Ok(crate::loom::port::LoomToolCall {
        index,
        id,
        call_type,
        function: crate::loom::port::LoomFunctionCall { name, arguments },
    })
}

fn push_boundary_events(
    events: Vec<BoundaryEvent>,
    out: &mut Vec<ChatStreamEvent>,
) -> Result<(), LoomError> {
    for event in events {
        match event {
            BoundaryEvent::TextDelta(text) => {
                if !text.is_empty() {
                    out.push(ChatStreamEvent::FreeTextDelta { text });
                }
            }
            BoundaryEvent::Control(signal) => out.push(ChatStreamEvent::Control(signal)),
        }
    }
    Ok(())
}

fn finish_boundary(
    decoder: &mut ControlChannelDecoder,
    boundary_finished: &mut bool,
    out: &mut Vec<ChatStreamEvent>,
) -> Result<(), LoomError> {
    if *boundary_finished {
        return Ok(());
    }
    let events = decoder.finish().map_err(LoomError::Control)?;
    *boundary_finished = true;
    push_boundary_events(events, out)
}

fn handle_chat_chunk(
    data: &str,
    model_deployment: &str,
    decoder: &mut ControlChannelDecoder,
    started: &mut bool,
    boundary_finished: &mut bool,
) -> Result<Vec<ChatStreamEvent>, LoomError> {
    let mut out = Vec::new();
    if let Some(err) = parse_sse_error(data) {
        return Err(err);
    }
    let value: Value = serde_json::from_str(data).map_err(|e| json_protocol("chat sse", e))?;
    let obj = value.as_object().ok_or_else(|| LoomError::Protocol {
        context: "chat sse".to_string(),
        message: "chunk must be a JSON object".to_string(),
    })?;
    if let Some(object) = obj.get("object").and_then(Value::as_str) {
        if object != "chat.completion.chunk" {
            return Err(LoomError::Protocol {
                context: "chat sse".to_string(),
                message: format!("unexpected chunk object {object:?}"),
            });
        }
    }
    if !*started {
        *started = true;
        out.push(ChatStreamEvent::ResponseStarted {
            id: obj.get("id").and_then(Value::as_str).map(str::to_string),
            model: Some(
                obj.get("model")
                    .and_then(Value::as_str)
                    .unwrap_or(model_deployment)
                    .to_string(),
            ),
        });
    }
    if let Some(choices) = obj.get("choices") {
        let choices = choices.as_array().ok_or_else(|| LoomError::Protocol {
            context: "chat sse".to_string(),
            message: "choices must be an array".to_string(),
        })?;
        for choice in choices {
            let choice = choice.as_object().ok_or_else(|| LoomError::Protocol {
                context: "chat sse".to_string(),
                message: "choice must be an object".to_string(),
            })?;
            if let Some(delta) = choice.get("delta") {
                let delta = delta.as_object().ok_or_else(|| LoomError::Protocol {
                    context: "chat sse".to_string(),
                    message: "delta must be an object".to_string(),
                })?;
                if let Some(reasoning) = delta.get("reasoning_content") {
                    match reasoning {
                        Value::Null => {}
                        Value::String(text) => {
                            if !text.is_empty() {
                                out.push(ChatStreamEvent::ReasoningDelta {
                                    text: text.clone(),
                                });
                            }
                        }
                        _ => {
                            return Err(LoomError::Protocol {
                                context: "chat sse".to_string(),
                                message: "delta.reasoning_content must be a string".to_string(),
                            });
                        }
                    }
                }
                if let Some(content) = delta.get("content") {
                    match content {
                        Value::Null => {}
                        Value::String(text) => {
                            if !text.is_empty() {
                                let events = decoder.feed(text).map_err(LoomError::Control)?;
                                push_boundary_events(events, &mut out)?;
                            }
                        }
                        _ => {
                            return Err(LoomError::Protocol {
                                context: "chat sse".to_string(),
                                message: "delta.content must be a string".to_string(),
                            });
                        }
                    }
                }
                if let Some(tool_calls) = delta.get("tool_calls") {
                    match tool_calls {
                        Value::Null => {}
                        Value::Array(calls) => {
                            let mut parsed = Vec::with_capacity(calls.len());
                            for call in calls {
                                parsed.push(parse_tool_call(call)?);
                            }
                            if !parsed.is_empty() {
                                out.push(ChatStreamEvent::ToolCalls { calls: parsed });
                            }
                        }
                        _ => {
                            return Err(LoomError::Protocol {
                                context: "chat sse".to_string(),
                                message: "delta.tool_calls must be an array".to_string(),
                            });
                        }
                    }
                }
            }
            if let Some(finish) = choice.get("finish_reason") {
                match finish {
                    Value::Null => {}
                    Value::String(reason) if !reason.is_empty() => {
                        finish_boundary(decoder, boundary_finished, &mut out)?;
                        out.push(ChatStreamEvent::Finished {
                            finish_reason: reason.clone(),
                        });
                    }
                    _ => {
                        return Err(LoomError::Protocol {
                            context: "chat sse".to_string(),
                            message: "finish_reason must be a non-empty string or null".to_string(),
                        });
                    }
                }
            }
        }
    }
    if let Some(usage) = obj.get("usage") {
        if !usage.is_null() {
            let usage = parse_usage(usage)?;
            let timings = match obj.get("timings") {
                Some(v) => parse_timings(v)?,
                None => RequestTimings::default(),
            };
            out.push(ChatStreamEvent::Usage { usage, timings });
        }
    }
    Ok(out)
}

fn parse_pcm_content_type(value: &str) -> Result<(u32, u16), LoomError> {
    let mut parts = value.split(';');
    let media = parts.next().unwrap_or("").trim();
    if media != "audio/pcm" {
        return Err(LoomError::Protocol {
            context: "speech".to_string(),
            message: format!("unexpected speech content-type {value:?}"),
        });
    }
    let mut rate: Option<u32> = None;
    let mut channels: Option<u16> = None;
    for part in parts {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("rate=") {
            rate = Some(v.parse::<u32>().map_err(|_| LoomError::Protocol {
                context: "speech".to_string(),
                message: format!("invalid speech sample rate {v:?}"),
            })?);
        } else if let Some(v) = part.strip_prefix("channels=") {
            channels = Some(v.parse::<u16>().map_err(|_| LoomError::Protocol {
                context: "speech".to_string(),
                message: format!("invalid speech channels {v:?}"),
            })?);
        }
    }
    let rate = rate.ok_or_else(|| LoomError::Protocol {
        context: "speech".to_string(),
        message: "speech content-type missing rate".to_string(),
    })?;
    let channels = channels.ok_or_else(|| LoomError::Protocol {
        context: "speech".to_string(),
        message: "speech content-type missing channels".to_string(),
    })?;
    if rate == 0 || channels == 0 {
        return Err(LoomError::Protocol {
            context: "speech".to_string(),
            message: "speech rate/channels must be positive".to_string(),
        });
    }
    Ok((rate, channels))
}

fn handle_speech_sse(
    event: Option<&str>,
    data: &str,
    out: &mut Vec<SpeechStreamEvent>,
) -> Result<bool, LoomError> {
    if let Some(err) = parse_sse_error(data) {
        return Err(err);
    }
    let value: Value = serde_json::from_str(data).map_err(|e| json_protocol("speech sse", e))?;
    match event {
        Some("speech.audio.delta") => {
            let obj = value.as_object().ok_or_else(|| LoomError::Protocol {
                context: "speech sse".to_string(),
                message: "speech.audio.delta must be an object".to_string(),
            })?;
            let audio_b64 = obj
                .get("audio")
                .and_then(Value::as_str)
                .ok_or_else(|| LoomError::Protocol {
                    context: "speech sse".to_string(),
                    message: "speech.audio.delta missing audio".to_string(),
                })?;
            let pcm = base64::engine::general_purpose::STANDARD
                .decode(audio_b64)
                .map_err(|e| LoomError::Protocol {
                    context: "speech sse".to_string(),
                    message: format!("invalid base64 audio: {e}"),
                })?;
            let position = obj.get("position").and_then(Value::as_u64);
            let frames = obj.get("frames").and_then(Value::as_u64);
            let sample_rate = obj
                .get("sample_rate")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| LoomError::Protocol {
                    context: "speech sse".to_string(),
                    message: "speech.audio.delta missing/invalid sample_rate".to_string(),
                })?;
            let channels = obj
                .get("channels")
                .and_then(Value::as_u64)
                .and_then(|v| u16::try_from(v).ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| LoomError::Protocol {
                    context: "speech sse".to_string(),
                    message: "speech.audio.delta missing/invalid channels".to_string(),
                })?;
            out.push(SpeechStreamEvent::AudioDelta {
                pcm,
                position,
                frames,
                sample_rate,
                channels,
            });
            Ok(false)
        }
        Some("speech.audio.done") => {
            let frames = value
                .get("frames")
                .and_then(Value::as_u64)
                .ok_or_else(|| LoomError::Protocol {
                    context: "speech sse".to_string(),
                    message: "speech.audio.done missing frames".to_string(),
                })?;
            out.push(SpeechStreamEvent::Done {
                frames,
                metrics: None,
            });
            Ok(true)
        }
        other => Err(LoomError::Protocol {
            context: "speech sse".to_string(),
            message: format!("unexpected speech SSE event {other:?}"),
        }),
    }
}

impl LoomBackend for LoomHttpClient {
    fn chat_stream<'a>(
        &'a self,
        request: ChatRequest,
        cancel: CancelToken,
    ) -> BoxFuture<'a, Result<ChatEventStream, LoomError>> {
        Box::pin(async move {
            let model = self.resolve(&request.alias)?;
            let body = chat_body(
                &model,
                &request.messages,
                &request.tools,
                &request.sampling,
                true,
            )?;
            let mut builder = self
                .client
                .post(model.chat_url())
                .header("X-Loom-Model", &model.deployment)
                .header("Accept", "text/event-stream")
                .json(&body);
            if let Some(session_key) = &request.session_key {
                if session_key.is_empty() {
                    return Err(LoomError::InvalidRequest {
                        code: "INVALID_ARGUMENT".to_string(),
                        message: "session_key must not be empty".to_string(),
                    });
                }
                builder = builder.header("X-Loom-Session", session_key);
            }
            if let Some(checkpoint) = &request.checkpoint {
                validate_checkpoint_name(checkpoint)?;
                builder = builder.header("X-Loom-Checkpoint", checkpoint);
            }
            let response = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(LoomError::Cancelled),
                result = builder.send() => result.map_err(|e| map_transport("chat send", e))?,
            };
            if !response.status().is_success() {
                return Err(response_error(response, "chat").await);
            }
            let deployment = model.deployment.clone();
            let (tx, rx) = mpsc::channel(64);
            tokio::spawn(async move {
                let mut stream = Box::pin(response.bytes_stream());
                let mut parser = SseParser::new();
                let mut decoder = ControlChannelDecoder::new();
                let mut started = false;
                let mut boundary_finished = false;
                let mut done_seen = false;
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            let _ = tx.send(Ok(ChatStreamEvent::Cancelled)).await;
                            return;
                        }
                        next = stream.next() => {
                            match next {
                                None => break,
                                Some(Err(err)) => {
                                    let _ = tx.send(Err(map_transport("chat stream", err))).await;
                                    return;
                                }
                                Some(Ok(chunk)) => {
                                    let events = match parser.feed(&chunk) {
                                        Ok(events) => events,
                                        Err(err) => {
                                            let _ = tx.send(Err(err)).await;
                                            return;
                                        }
                                    };
                                    for event in events {
                                        if done_seen {
                                            continue;
                                        }
                                        if event.data.trim() == "[DONE]" {
                                            done_seen = true;
                                            let mut out = Vec::new();
                                            if !boundary_finished {
                                                if let Err(err) = finish_boundary(&mut decoder, &mut boundary_finished, &mut out) {
                                                    let _ = tx.send(Err(err)).await;
                                                    return;
                                                }
                                            }
                                            for item in out {
                                                if tx.send(Ok(item)).await.is_err() {
                                                    return;
                                                }
                                            }
                                            break;
                                        }
                                        match handle_chat_chunk(
                                            &event.data,
                                            &deployment,
                                            &mut decoder,
                                            &mut started,
                                            &mut boundary_finished,
                                        ) {
                                            Ok(items) => {
                                                for item in items {
                                                    if tx.send(Ok(item)).await.is_err() {
                                                        return;
                                                    }
                                                }
                                            }
                                            Err(err) => {
                                                let _ = tx.send(Err(err)).await;
                                                return;
                                            }
                                        }
                                    }
                                    if done_seen {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
                if !done_seen {
                    let _ = tx
                        .send(Err(LoomError::Protocol {
                            context: "chat stream".to_string(),
                            message: "event stream ended without [DONE]".to_string(),
                        }))
                        .await;
                }
            });
            Ok(rx)
        })
    }

    fn count_chat_input<'a>(
        &'a self,
        request: ChatCountRequest,
    ) -> BoxFuture<'a, Result<u64, LoomError>> {
        Box::pin(async move {
            let model = self.resolve(&request.alias)?;
            let body = chat_body(
                &model,
                &request.messages,
                &request.tools,
                &request.sampling,
                false,
            )?;
            let response = self
                .client
                .post(model.input_tokens_url())
                .header("X-Loom-Model", &model.deployment)
                .timeout(self.control_timeout)
                .json(&body)
                .send()
                .await
                .map_err(|e| map_transport("input_tokens send", e))?;
            if !response.status().is_success() {
                return Err(response_error(response, "input_tokens").await);
            }
            let value: Value = response
                .json()
                .await
                .map_err(|e| map_transport("input_tokens body", e))?;
            if let Some(object) = value.get("object").and_then(Value::as_str) {
                if object != "response.input_tokens" {
                    return Err(LoomError::Protocol {
                        context: "input_tokens".to_string(),
                        message: format!("unexpected object {object:?}"),
                    });
                }
            }
            value
                .get("input_tokens")
                .and_then(Value::as_u64)
                .ok_or_else(|| LoomError::Protocol {
                    context: "input_tokens".to_string(),
                    message: "response missing input_tokens".to_string(),
                })
        })
    }

    fn pin_checkpoint<'a>(
        &'a self,
        request: CheckpointRequest,
    ) -> BoxFuture<'a, Result<CheckpointInfo, LoomError>> {
        Box::pin(async move {
            validate_checkpoint_name(&request.name)?;
            let model = self.resolve(&request.alias)?;
            let session_key = request.session_key.clone().ok_or_else(|| {
                LoomError::InvalidRequest {
                    code: "INVALID_ARGUMENT".to_string(),
                    message: "pin_checkpoint requires session_key".to_string(),
                }
            })?;
            if session_key.is_empty() {
                return Err(LoomError::InvalidRequest {
                    code: "INVALID_ARGUMENT".to_string(),
                    message: "session_key must not be empty".to_string(),
                });
            }
            let response = self
                .client
                .post(model.checkpoint_url(&request.name))
                .header("X-Loom-Model", &model.deployment)
                .header("X-Loom-Session", session_key)
                .timeout(self.control_timeout)
                .send()
                .await
                .map_err(|e| map_transport("checkpoint pin send", e))?;
            if !response.status().is_success() {
                return Err(response_error(response, "checkpoint pin").await);
            }
            let value: Value = response
                .json()
                .await
                .map_err(|e| map_transport("checkpoint pin body", e))?;
            serde_json::from_value(value).map_err(|e| json_protocol("checkpoint pin", e))
        })
    }

    fn delete_checkpoint<'a>(
        &'a self,
        request: CheckpointRequest,
    ) -> BoxFuture<'a, Result<CheckpointInfo, LoomError>> {
        Box::pin(async move {
            validate_checkpoint_name(&request.name)?;
            let model = self.resolve(&request.alias)?;
            let response = self
                .client
                .delete(model.checkpoint_url(&request.name))
                .header("X-Loom-Model", &model.deployment)
                .timeout(self.control_timeout)
                .send()
                .await
                .map_err(|e| map_transport("checkpoint delete send", e))?;
            if !response.status().is_success() {
                return Err(response_error(response, "checkpoint delete").await);
            }
            let value: Value = response
                .json()
                .await
                .map_err(|e| map_transport("checkpoint delete body", e))?;
            serde_json::from_value(value).map_err(|e| json_protocol("checkpoint delete", e))
        })
    }

    fn suspend_checkpoint<'a>(
        &'a self,
        request: CheckpointRequest,
    ) -> BoxFuture<'a, Result<CheckpointInfo, LoomError>> {
        Box::pin(async move {
            validate_checkpoint_name(&request.name)?;
            let model = self.resolve(&request.alias)?;
            let response = self
                .client
                .post(model.checkpoint_suspend_url(&request.name))
                .header("X-Loom-Model", &model.deployment)
                .timeout(self.control_timeout)
                .send()
                .await
                .map_err(|e| map_transport("checkpoint suspend send", e))?;
            if !response.status().is_success() {
                return Err(response_error(response, "checkpoint suspend").await);
            }
            let value: Value = response
                .json()
                .await
                .map_err(|e| map_transport("checkpoint suspend body", e))?;
            serde_json::from_value(value).map_err(|e| json_protocol("checkpoint suspend", e))
        })
    }

    fn transcribe<'a>(
        &'a self,
        request: TranscribeRequest,
    ) -> BoxFuture<'a, Result<TranscribeResult, LoomError>> {
        Box::pin(async move {
            let model = self.resolve(&request.alias)?;
            let AudioFile {
                filename,
                media_type,
                bytes,
            } = request.audio;
            let part = reqwest::multipart::Part::bytes(bytes)
                .file_name(filename)
                .mime_str(&media_type)
                .map_err(|e| map_transport("transcription mime", e))?;
            let mut form = reqwest::multipart::Form::new()
                .part("file", part)
                .text("model", model.deployment.clone())
                .text("response_format", "json");
            if let Some(language) = request.language {
                form = form.text("language", language);
            }
            if let Some(prompt) = request.prompt {
                form = form.text("prompt", prompt);
            }
            if let Some(temperature) = request.temperature {
                form = form.text("temperature", temperature.to_string());
            }
            let response = self
                .client
                .post(model.transcription_url())
                .header("X-Loom-Model", &model.deployment)
                .timeout(self.control_timeout)
                .multipart(form)
                .send()
                .await
                .map_err(|e| map_transport("transcription send", e))?;
            if !response.status().is_success() {
                return Err(response_error(response, "transcription").await);
            }
            let metrics_header = response
                .headers()
                .get("Loom-Request-Metrics")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| serde_json::from_str::<Value>(s).ok());
            let value: Value = response
                .json()
                .await
                .map_err(|e| map_transport("transcription body", e))?;
            let text = value
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| LoomError::Protocol {
                    context: "transcription".to_string(),
                    message: "response missing text".to_string(),
                })?
                .to_string();
            let timings = match value.get("timings") {
                Some(v) if !v.is_null() => serde_json::from_value(v.clone())
                    .map_err(|e| json_protocol("transcription timings", e))?,
                _ => TranscribeTimings::default(),
            };
            Ok(TranscribeResult {
                alias: request.alias,
                deployment: model.deployment,
                preset: model.preset,
                text,
                timings,
                metrics_header,
            })
        })
    }

    fn synthesize<'a>(
        &'a self,
        request: SpeechRequest,
        cancel: CancelToken,
    ) -> BoxFuture<'a, Result<SpeechEventStream, LoomError>> {
        Box::pin(async move {
            let model = self.resolve(&request.alias)?;
            if request.input.is_empty() {
                return Err(LoomError::InvalidRequest {
                    code: "INVALID_ARGUMENT".to_string(),
                    message: "speech input must not be empty".to_string(),
                });
            }
            if request.voice.trim().is_empty() {
                return Err(LoomError::InvalidRequest {
                    code: "INVALID_ARGUMENT".to_string(),
                    message: "speech voice must not be empty".to_string(),
                });
            }
            if let Some(speed) = request.speed {
                if !speed.is_finite() || !(0.25..=4.0).contains(&speed) {
                    return Err(LoomError::InvalidRequest {
                        code: "INVALID_ARGUMENT".to_string(),
                        message: "speech speed must be within 0.25..=4.0".to_string(),
                    });
                }
            }
            let mut body = Map::new();
            body.insert("model".to_string(), Value::String(model.deployment.clone()));
            body.insert("input".to_string(), Value::String(request.input.clone()));
            body.insert("voice".to_string(), Value::String(request.voice.clone()));
            body.insert(
                "response_format".to_string(),
                Value::String("pcm".to_string()),
            );
            if let Some(instructions) = &request.instructions {
                body.insert(
                    "instructions".to_string(),
                    Value::String(instructions.clone()),
                );
            }
            if let Some(speed) = request.speed {
                body.insert("speed".to_string(), Value::from(speed));
            }
            if let Some(seed) = request.seed {
                body.insert("seed".to_string(), Value::from(seed));
            }
            if request.format == SpeechFormat::Sse {
                body.insert(
                    "stream_format".to_string(),
                    Value::String("sse".to_string()),
                );
            }
            let response = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(LoomError::Cancelled),
                result = self
                    .client
                    .post(model.speech_url())
                    .header("X-Loom-Model", &model.deployment)
                    .json(&Value::Object(body))
                    .send() => result.map_err(|e| map_transport("speech send", e))?,
            };
            if !response.status().is_success() {
                return Err(response_error(response, "speech").await);
            }
            let (tx, rx) = mpsc::channel(64);
            match request.format {
                SpeechFormat::Sse => {
                    tokio::spawn(async move {
                        let mut stream = Box::pin(response.bytes_stream());
                        let mut parser = SseParser::new();
                        let mut done = false;
                        loop {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => {
                                    let _ = tx.send(Ok(SpeechStreamEvent::Cancelled)).await;
                                    return;
                                }
                                next = stream.next() => {
                                    match next {
                                        None => break,
                                        Some(Err(err)) => {
                                            let _ = tx.send(Err(map_transport("speech stream", err))).await;
                                            return;
                                        }
                                        Some(Ok(chunk)) => {
                                            let events = match parser.feed(&chunk) {
                                                Ok(events) => events,
                                                Err(err) => {
                                                    let _ = tx.send(Err(err)).await;
                                                    return;
                                                }
                                            };
                                            for event in events {
                                                let mut out = Vec::new();
                                                match handle_speech_sse(event.event.as_deref(), &event.data, &mut out) {
                                                    Ok(finished) => {
                                                        for item in out {
                                                            if tx.send(Ok(item)).await.is_err() {
                                                                return;
                                                            }
                                                        }
                                                        if finished {
                                                            done = true;
                                                            break;
                                                        }
                                                    }
                                                    Err(err) => {
                                                        let _ = tx.send(Err(err)).await;
                                                        return;
                                                    }
                                                }
                                            }
                                            if done {
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        if !done {
                            let _ = tx
                                .send(Err(LoomError::Protocol {
                                    context: "speech sse".to_string(),
                                    message: "speech stream ended without speech.audio.done".to_string(),
                                }))
                                .await;
                        }
                    });
                }
                SpeechFormat::Pcm => {
                    let content_type = response
                        .headers()
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let (sample_rate, channels) = parse_pcm_content_type(&content_type)?;
                    tokio::spawn(async move {
                        let mut stream = Box::pin(response.bytes_stream());
                        let mut total_bytes: u64 = 0;
                        loop {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => {
                                    let _ = tx.send(Ok(SpeechStreamEvent::Cancelled)).await;
                                    return;
                                }
                                next = stream.next() => {
                                    match next {
                                        None => break,
                                        Some(Err(err)) => {
                                            let _ = tx.send(Err(map_transport("speech stream", err))).await;
                                            return;
                                        }
                                        Some(Ok(chunk)) => {
                                            if chunk.is_empty() {
                                                continue;
                                            }
                                            total_bytes += chunk.len() as u64;
                                            let event = SpeechStreamEvent::AudioDelta {
                                                pcm: chunk.to_vec(),
                                                position: None,
                                                frames: None,
                                                sample_rate,
                                                channels,
                                            };
                                            if tx.send(Ok(event)).await.is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        let bytes_per_frame = channels as u64 * 2;
                        let frames = if bytes_per_frame == 0 { 0 } else { total_bytes / bytes_per_frame };
                        let _ = tx.send(Ok(SpeechStreamEvent::Done { frames, metrics: None })).await;
                    });
                }
            }
            Ok(rx)
        })
    }

    fn health<'a>(&'a self) -> BoxFuture<'a, Result<LoomHealth, LoomError>> {
        Box::pin(async move {
            let mut endpoints: BTreeMap<String, Vec<DeploymentStatus>> = BTreeMap::new();
            let unique: std::collections::BTreeSet<String> = self
                .models
                .models()
                .values()
                .map(|m| m.endpoint.clone())
                .collect();
            if unique.is_empty() {
                endpoints.insert(self.models.default_endpoint().to_string(), Vec::new());
            }
            for endpoint in unique {
                let url = format!("{endpoint}/v1/status");
                let response = self
                    .client
                    .get(&url)
                    .timeout(self.control_timeout)
                    .send()
                    .await
                    .map_err(|e| map_transport("status send", e))?;
                if !response.status().is_success() {
                    return Err(response_error(response, "status").await);
                }
                let value: Value = response
                    .json()
                    .await
                    .map_err(|e| map_transport("status body", e))?;
                let data = value
                    .get("data")
                    .and_then(Value::as_array)
                    .ok_or_else(|| LoomError::Protocol {
                        context: "status".to_string(),
                        message: "status response missing data array".to_string(),
                    })?;
                let mut statuses = Vec::new();
                for entry in data {
                    let id = entry
                        .get("id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| LoomError::Protocol {
                            context: "status".to_string(),
                            message: "status entry missing id".to_string(),
                        })?
                        .to_string();
                    let loom = entry.get("loom").and_then(Value::as_object).ok_or_else(|| {
                        LoomError::Protocol {
                            context: "status".to_string(),
                            message: format!("status entry {id} missing loom"),
                        }
                    })?;
                    let registration = loom
                        .get("registration")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string();
                    statuses.push(DeploymentStatus {
                        id,
                        registration,
                        kind: loom.get("kind").and_then(Value::as_str).map(str::to_string),
                        device: loom.get("device").and_then(Value::as_str).map(str::to_string),
                        pool: loom.get("pool").and_then(Value::as_str).map(str::to_string),
                    });
                }
                endpoints.insert(endpoint, statuses);
            }
            let mut aliases = BTreeMap::new();
            for model in self.models.models().values() {
                let registration = endpoints
                    .get(&model.endpoint)
                    .and_then(|statuses| statuses.iter().find(|s| s.id == model.deployment))
                    .map(|s| s.registration.clone());
                let ready = registration.as_deref() == Some("ready");
                aliases.insert(
                    model.alias.clone(),
                    AliasHealth {
                        alias: model.alias.clone(),
                        deployment: model.deployment.clone(),
                        preset: model.preset.clone(),
                        endpoint: model.endpoint.clone(),
                        ready,
                        registration,
                    },
                );
            }
            let all_aliases_ready = !aliases.is_empty() && aliases.values().all(|a| a.ready);
            Ok(LoomHealth {
                endpoints,
                aliases,
                all_aliases_ready,
            })
        })
    }
}
