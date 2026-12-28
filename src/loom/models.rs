// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Logical model alias resolution (`chat`, `quick-asr`, `quality-asr`, `tts`)
//! against `config.toml` mappings. Precise deployment ids/presets live only in
//! configuration; application code refers to aliases.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::config::{GabbyConfig, REQUIRED_ALIASES};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResolvedModel {
    pub alias: String,
    pub deployment: String,
    pub preset: String,
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,
}

impl ResolvedModel {
    pub fn chat_url(&self) -> String {
        format!("{}/v1/chat/completions", self.endpoint)
    }

    pub fn input_tokens_url(&self) -> String {
        format!("{}/v1/chat/completions/input_tokens", self.endpoint)
    }

    pub fn transcription_url(&self) -> String {
        format!("{}/v1/audio/transcriptions", self.endpoint)
    }

    pub fn speech_url(&self) -> String {
        format!("{}/v1/audio/speech", self.endpoint)
    }

    pub fn checkpoint_url(&self, name: &str) -> String {
        format!("{}/v1/checkpoints/{}", self.endpoint, name)
    }

    pub fn checkpoint_suspend_url(&self, name: &str) -> String {
        format!("{}/v1/checkpoints/{}/suspend", self.endpoint, name)
    }

    pub fn status_url(&self) -> String {
        format!("{}/v1/status", self.endpoint)
    }
}

#[derive(Debug, Clone)]
pub struct ModelRegistry {
    default_endpoint: String,
    models: BTreeMap<String, ResolvedModel>,
}

impl ModelRegistry {
    pub fn from_config(config: &GabbyConfig) -> Result<Self, crate::loom::LoomError> {
        config
            .validate()
            .map_err(|e| crate::loom::LoomError::Config(e.to_string()))?;
        let default_endpoint = config.loom.endpoint.trim_end_matches('/').to_string();
        let mut models = BTreeMap::new();
        for (alias, mapping) in &config.aliases {
            let endpoint = mapping
                .endpoint(&config.loom.endpoint)
                .trim_end_matches('/')
                .to_string();
            models.insert(
                alias.clone(),
                ResolvedModel {
                    alias: alias.clone(),
                    deployment: mapping.deployment.clone(),
                    preset: mapping.preset.clone(),
                    endpoint,
                    attributes: mapping.attributes.clone(),
                },
            );
        }
        Ok(Self {
            default_endpoint,
            models,
        })
    }

    pub fn resolve(&self, alias: &str) -> Result<&ResolvedModel, crate::loom::LoomError> {
        self.models
            .get(alias)
            .ok_or_else(|| crate::loom::LoomError::UnknownAlias(alias.to_string()))
    }

    pub fn try_resolve(&self, alias: &str) -> Option<&ResolvedModel> {
        self.models.get(alias)
    }

    pub fn models(&self) -> &BTreeMap<String, ResolvedModel> {
        &self.models
    }

    pub fn default_endpoint(&self) -> &str {
        &self.default_endpoint
    }

    pub fn required_aliases() -> &'static [&'static str; 4] {
        &REQUIRED_ALIASES
    }
}

/// Stable Loom `X-Loom-Session` key derived from a Gabby session id.
pub fn session_key(session_id: &str) -> String {
    format!("gabby-{session_id}")
}

/// Validate a Loom checkpoint name: 1–64 ASCII letters, digits, `_`, `.`, `-`.
pub fn validate_checkpoint_name(name: &str) -> Result<(), crate::loom::LoomError> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-');
    if ok {
        Ok(())
    } else {
        Err(crate::loom::LoomError::InvalidRequest {
            code: "INVALID_ARGUMENT".to_string(),
            message: format!(
                "invalid checkpoint name {name:?}: must be 1-64 ASCII letters/digits/'_'/'.'/'-'"
            ),
        })
    }
}

/// Shared future type for the object-safe LoomBackend port.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
