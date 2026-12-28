// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Configuration, home layout, logical model aliases, and logging.
//!
//! The constants below are the non-blocking defaults recorded in design §12.
//! Precise backend deployment ids and presets live only in configuration
//! (`config.toml` / `config.example.toml` / deployment identity docs), never in
//! application code or state machines.

pub mod home;
pub mod logging;
pub mod settings;

pub use home::{
    GabbyPaths, HomeError, PRIVATE_DIR_MODE, PRIVATE_FILE_MODE, resolve_home_from_env,
    resolve_home_with, validate_persona_id, validate_session_id,
};
pub use logging::{
    CorrelationIds, JsonlLogger, LogError, LogLevel, LogRecord, LOG_SCHEMA_VERSION,
    init_stderr_tracing, now_rfc3339, read_records,
};
pub use settings::{
    ConfigError, ContextConfig, DEFAULT_CONTEXT_MAX_TOKENS, DEFAULT_HARD_RATIO,
    DEFAULT_LOOM_ENDPOINT, DEFAULT_SOFT_RATIO, GabbyConfig, LoadedConfig, LoomConfig, ModelAlias,
    REQUIRED_ALIASES, ServerConfig, TurnConfig,
};

pub const DEFAULT_HOME_DIR_NAME: &str = ".gabby";
pub const DEFAULT_HTTP_LISTEN: &str = "127.0.0.1:8090";
pub const DEFAULT_SYSTEMD_UNIT: &str = "gabbyd.service";
