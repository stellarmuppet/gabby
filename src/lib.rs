// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby — dedicated real-time agent harness.
//!
//! This repository is a unified Rust codebase built with Bazel. See
//! `docs/design.md` and the workspace goal prompt for the design and milestone
//! plan. Module directories map to the architecture layers:
//!
//! - `core`: domain types, state machines, policies
//! - `control`: line-discipline schema and inner-most control-channel codec
//! - `protocol`: public user-agent protocol and JSONL/schema records
//! - `store`: persona SQLite, files, snapshots, artifacts
//! - `loom`: `LoomBackend` port + HTTP/SSE adapter (future in-process adapter)
//! - `daemons`: event-driven session/gateway/media/scheduler tasks
//! - `config`: config, logical model aliases, home layout, logging

pub mod config;
pub mod control;
pub mod core;
pub mod daemons;
pub mod loom;
pub mod protocol;
pub mod store;

/// Crate version for skeleton diagnostics; replace with generated package
/// metadata when the Bazel build stamps it.
pub const VERSION: &str = "0.1.0";
