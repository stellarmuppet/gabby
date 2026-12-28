// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! `LoomBackend` port and adapters. The default adapter is HTTP/SSE against
//! local `loom-serve` (`LoomHttpClient`); an in-process adapter can implement
//! the same trait later. Also provides logical model alias resolution, the
//! session/checkpoint cache manager, canonical history renderer, SSE parser,
//! and a deterministic fake Loom fixture server for tests.

pub mod cache;
pub mod cancel;
pub mod fake;
pub mod http;
pub mod models;
pub mod port;
pub mod render;
pub mod sse;

pub use cache::{
    CacheEvent, CacheRoute, CacheStatus, PinRecord, SessionCacheManager, SessionCacheState,
    checkpoint_name,
};
pub use cancel::CancelToken;
pub use fake::{
    FakeChatResponse, FakeLoom, FakeWrite, RecordedRequest, default_chat_writes,
    fake_error_body, fake_http_error,
};
pub use http::LoomHttpClient;
pub use models::{
    BoxFuture, ModelRegistry, ResolvedModel, session_key, validate_checkpoint_name,
};
pub use port::{
    AliasHealth, AudioFile, ChatCountRequest, ChatEventStream, ChatMessage, ChatRequest, ChatRole,
    ChatSampling, ChatStreamEvent, CheckpointInfo, CheckpointRequest, DeploymentStatus,
    LoomBackend, LoomError, LoomFunctionCall, LoomHealth, LoomToolCall, RequestTimings,
    SpeechEventStream, SpeechFormat, SpeechRequest, SpeechStreamEvent, TokenUsage, ToolSpec,
    TranscribeRequest, TranscribeResult, TranscribeTimings,
};
pub use render::{
    CanonicalHistoryRenderer, EphemeralTurnContext, FollowUpHint, RenderError, ResponseModality,
    ResponseStyle, TurnSignal, render_turn_signal,
};
pub use sse::{SseEvent, SseParser};
