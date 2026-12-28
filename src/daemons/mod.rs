// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Event-driven Gabby tasks/daemons: public protocol gateway (HTTP/WS/SSE +
//! Unix socket), capture/surface machines, media/ASR jobs, and supervision.
//! M3 implements the public protocol gateway, capture/queue, and ASR jobs;
//! turn/TTS/scheduler actors arrive in later milestones.

pub mod gateway;
pub mod transport;
pub mod wav;

pub use gateway::{
    AsrJobKind, AsrJobStatus, AsrJobView, Gateway, GatewayError, GatewayEvent, GatewayOptions,
};
pub use transport::{bind_unix_listener, serve_http, serve_unix};
pub use wav::{WavError, WavInfo, encode_wav_pcm16, parse_wav_pcm16};
