// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby configuration (`config.toml`) and logical model aliases.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::config::DEFAULT_HTTP_LISTEN;

pub const DEFAULT_LOOM_ENDPOINT: &str = "http://127.0.0.1:8080";
pub const DEFAULT_CONTEXT_MAX_TOKENS: u32 = 262_144;
pub const DEFAULT_SOFT_RATIO: f64 = 0.80;
pub const DEFAULT_HARD_RATIO: f64 = 0.90;

/// Logical model aliases required by the daemon. Precise deployment ids and
/// presets are mapped in configuration only.
pub const REQUIRED_ALIASES: [&str; 4] = ["chat", "quick-asr", "quality-asr", "tts"];

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("config file not found: {0}")]
    NotFound(PathBuf),
    #[error("failed to read config {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse config {path}: {source}")]
    Parse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("invalid configuration: {0}")]
    Validation(String),
    #[error("missing required model alias(es): {0}")]
    MissingAliases(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    pub http_listen: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_listen: DEFAULT_HTTP_LISTEN.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct LoomConfig {
    pub endpoint: String,
}

impl Default for LoomConfig {
    fn default() -> Self {
        Self {
            endpoint: DEFAULT_LOOM_ENDPOINT.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct ContextConfig {
    /// Total model context capacity in tokens (production 256K default).
    pub max_tokens: u32,
    /// Soft threshold ratio: schedules cooperative compaction after a turn.
    pub soft_ratio: f64,
    /// Hard threshold ratio: forces stop-the-world compaction before a turn.
    pub hard_ratio: f64,
    /// Output/tool token headroom reserved when checking the hard budget;
    /// overridable per request by chat sampling `max_tokens` when configured.
    pub output_headroom_tokens: u32,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            max_tokens: DEFAULT_CONTEXT_MAX_TOKENS,
            soft_ratio: DEFAULT_SOFT_RATIO,
            hard_ratio: DEFAULT_HARD_RATIO,
            output_headroom_tokens: 32768,
        }
    }
}

impl ContextConfig {
    pub fn soft_threshold_tokens(&self) -> u32 {
        (self.max_tokens as f64 * self.soft_ratio).floor() as u32
    }

    pub fn hard_threshold_tokens(&self) -> u32 {
        (self.max_tokens as f64 * self.hard_ratio).floor() as u32
    }
}

/// Mapping from a logical model alias (`chat`, `quick-asr`, `quality-asr`,
/// `tts`, ...) to a Loom backend deployment/preset. Precise model names live
/// only in config data like this.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ModelAlias {
    pub deployment: String,
    pub preset: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub attributes: serde_json::Map<String, serde_json::Value>,
}

impl ModelAlias {
    pub fn endpoint<'a>(&'a self, default_endpoint: &'a str) -> &'a str {
        self.endpoint.as_deref().unwrap_or(default_endpoint)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct TurnConfig {
    /// Maximum model tool rounds within one turn (each round = one batch).
    pub tool_step_cap: u32,
    /// End-to-end timeout for one model streaming step (milliseconds).
    pub model_timeout_ms: u64,
    /// Timeout for the caller-side context-extension/rebuild ack request.
    pub extension_timeout_ms: u64,
    /// Timeout for cancellable tool jobs (e.g. quality ASR).
    pub tool_timeout_ms: u64,
    /// Delay before an automatic ephemeral progress feedback cue is emitted
    /// while waiting on the model or a tool.
    pub auto_feedback_delay_ms: u64,
    /// Minimum interval between automatic progress cues per session.
    pub feedback_rate_limit_ms: u64,
}

impl Default for TurnConfig {
    fn default() -> Self {
        Self {
            tool_step_cap: 6,
            model_timeout_ms: 180_000,
            extension_timeout_ms: 120_000,
            tool_timeout_ms: 60_000,
            auto_feedback_delay_ms: 2_500,
            feedback_rate_limit_ms: 4_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct GabbyConfig {
    pub server: ServerConfig,
    pub loom: LoomConfig,
    pub context: ContextConfig,
    pub turn: TurnConfig,
    /// Logical alias -> backend mapping. Defaults to empty; the committed
    /// `config.example.toml` supplies mappings for the provisioned stack.
    pub aliases: BTreeMap<String, ModelAlias>,
}

impl Default for GabbyConfig {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            loom: LoomConfig::default(),
            context: ContextConfig::default(),
            turn: TurnConfig::default(),
            aliases: BTreeMap::new(),
        }
    }
}

impl GabbyConfig {
    /// Load configuration from an explicit path, or from `home_config` when it
    /// exists. If no config file exists at the default location, defaults are
    /// returned with `file_found = false`.
    pub fn load(
        explicit: Option<&Path>,
        home_config: &Path,
    ) -> Result<LoadedConfig, ConfigError> {
        if let Some(path) = explicit {
            let config = Self::read_file(path, true)?;
            return Ok(LoadedConfig {
                config,
                path: Some(path.to_path_buf()),
                file_found: true,
            });
        }
        if home_config.exists() {
            let config = Self::read_file(home_config, false)?;
            Ok(LoadedConfig {
                config,
                path: Some(home_config.to_path_buf()),
                file_found: true,
            })
        } else {
            Ok(LoadedConfig {
                config: Self::default(),
                path: Some(home_config.to_path_buf()),
                file_found: false,
            })
        }
    }

    fn read_file(path: &Path, missing_is_error: bool) -> Result<Self, ConfigError> {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(source) if source.kind() == std::io::ErrorKind::NotFound && missing_is_error => {
                return Err(ConfigError::NotFound(path.to_path_buf()));
            }
            Err(source) => {
                return Err(ConfigError::Read {
                    path: path.to_path_buf(),
                    source,
                });
            }
        };
        toml::from_str(&text).map_err(|source| ConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })
    }

    pub fn alias(&self, name: &str) -> Option<&ModelAlias> {
        self.aliases.get(name)
    }

    pub fn required_alias(&self, name: &str) -> Result<&ModelAlias, ConfigError> {
        self.aliases
            .get(name)
            .ok_or_else(|| ConfigError::MissingAliases(name.to_string()))
    }

    /// Syntactic/structural validation of all present values.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.server
            .http_listen
            .parse::<SocketAddr>()
            .map_err(|e| {
                ConfigError::Validation(format!(
                    "server.http_listen {:?} is not a valid socket address: {e}",
                    self.server.http_listen
                ))
            })?;
        validate_endpoint("loom.endpoint", &self.loom.endpoint)?;

        let context = &self.context;
        if context.max_tokens == 0 {
            return Err(ConfigError::Validation(
                "context.max_tokens must be greater than zero".to_string(),
            ));
        }
        if !context.soft_ratio.is_finite()
            || !context.hard_ratio.is_finite()
            || context.soft_ratio <= 0.0
            || context.soft_ratio >= context.hard_ratio
            || context.hard_ratio > 1.0
        {
            return Err(ConfigError::Validation(format!(
                "context thresholds must satisfy 0 < soft_ratio < hard_ratio <= 1 (got soft={}, hard={})",
                context.soft_ratio, context.hard_ratio
            )));
        }
        if context.output_headroom_tokens > context.max_tokens {
            return Err(ConfigError::Validation(format!(
                "context.output_headroom_tokens ({}) must not exceed context.max_tokens ({})",
                context.output_headroom_tokens, context.max_tokens
            )));
        }

        for (name, alias) in &self.aliases {
            validate_alias_name(name)?;
            if alias.deployment.trim().is_empty() {
                return Err(ConfigError::Validation(format!(
                    "aliases.{name}.deployment must not be empty"
                )));
            }
            if alias.preset.trim().is_empty() {
                return Err(ConfigError::Validation(format!(
                    "aliases.{name}.preset must not be empty"
                )));
            }
            if let Some(endpoint) = &alias.endpoint {
                validate_endpoint(&format!("aliases.{name}.endpoint"), endpoint)?;
            }
        }
        if self.turn.tool_step_cap == 0 {
            return Err(ConfigError::Validation(
                "turn.tool_step_cap must be greater than zero".to_string(),
            ));
        }
        if self.turn.model_timeout_ms == 0
            || self.turn.extension_timeout_ms == 0
            || self.turn.tool_timeout_ms == 0
        {
            return Err(ConfigError::Validation(
                "turn timeouts must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }

    /// Daemon validation: structural validation plus all required model aliases.
    pub fn validate_daemon(&self) -> Result<(), ConfigError> {
        self.validate()?;
        let missing: Vec<&str> = REQUIRED_ALIASES
            .iter()
            .copied()
            .filter(|name| !self.aliases.contains_key(*name))
            .collect();
        if !missing.is_empty() {
            return Err(ConfigError::MissingAliases(missing.join(", ")));
        }
        Ok(())
    }
}

fn validate_alias_name(name: &str) -> Result<(), ConfigError> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
    {
        return Err(ConfigError::Validation(format!(
            "invalid model alias name {name:?}: use lowercase ASCII letters, digits, '-' or '_'"
        )));
    }
    Ok(())
}

fn validate_endpoint(field: &str, endpoint: &str) -> Result<(), ConfigError> {
    let rest = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"));
    match rest {
        Some(rest) if !rest.is_empty() && !endpoint.chars().any(char::is_whitespace) => Ok(()),
        _ => Err(ConfigError::Validation(format!(
            "{field} {endpoint:?} must be an http:// or https:// URL without whitespace"
        ))),
    }
}

/// Result of loading configuration.
#[derive(Debug, Clone, PartialEq)]
pub struct LoadedConfig {
    pub config: GabbyConfig,
    pub path: Option<PathBuf>,
    pub file_found: bool,
}
