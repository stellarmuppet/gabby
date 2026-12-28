// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Typed feedback-cue and earcon catalogs plus a pure rate-limiter for
//! automatic progress cues (design §5.3). Cues are ephemeral live events and
//! never enter canonical history.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::control::VoiceDirective;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CueChannels {
    Spoken,
    Displayed,
    Both,
}

impl CueChannels {
    pub fn as_str(&self) -> &'static str {
        match self {
            CueChannels::Spoken => "spoken",
            CueChannels::Displayed => "displayed",
            CueChannels::Both => "both",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "spoken" => Some(CueChannels::Spoken),
            "displayed" => Some(CueChannels::Displayed),
            "both" => Some(CueChannels::Both),
            _ => None,
        }
    }

    pub fn allows_spoken(&self) -> bool {
        matches!(self, CueChannels::Spoken | CueChannels::Both)
    }

    pub fn allows_displayed(&self) -> bool {
        matches!(self, CueChannels::Displayed | CueChannels::Both)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FeedbackCueDef {
    pub cue_id: String,
    pub spoken_text: Option<String>,
    pub display_text: Option<String>,
    pub channels: CueChannels,
    pub earcon_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voice: Option<VoiceDirective>,
    #[serde(default)]
    pub builtin: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EarconDef {
    pub id: String,
    pub label: String,
}

/// Built-in default feedback cue catalog (persona stored cues may override or
/// extend these by cue id).
pub fn builtin_feedback_cues() -> Vec<FeedbackCueDef> {
    vec![
        FeedbackCueDef {
            cue_id: "thinking".to_string(),
            spoken_text: Some("Still thinking".to_string()),
            display_text: Some("Still thinking".to_string()),
            channels: CueChannels::Both,
            earcon_id: None,
            voice: None,
            builtin: true,
        },
        FeedbackCueDef {
            cue_id: "checking-heard".to_string(),
            spoken_text: Some("Making sure I heard that right".to_string()),
            display_text: Some("Making sure I heard that right".to_string()),
            channels: CueChannels::Both,
            earcon_id: None,
            voice: None,
            builtin: true,
        },
        FeedbackCueDef {
            cue_id: "working".to_string(),
            spoken_text: Some("One moment".to_string()),
            display_text: Some("Working on it".to_string()),
            channels: CueChannels::Both,
            earcon_id: None,
            voice: None,
            builtin: true,
        },
        FeedbackCueDef {
            cue_id: "one-moment".to_string(),
            spoken_text: Some("One moment".to_string()),
            display_text: Some("One moment".to_string()),
            channels: CueChannels::Both,
            earcon_id: None,
            voice: None,
            builtin: true,
        },
    ]
}

/// Built-in typed earcon catalog (ids only; never arbitrary paths).
pub fn builtin_earcons() -> Vec<EarconDef> {
    vec![
        EarconDef {
            id: "ack".to_string(),
            label: "Acknowledge".to_string(),
        },
        EarconDef {
            id: "attention".to_string(),
            label: "Attention".to_string(),
        },
        EarconDef {
            id: "done".to_string(),
            label: "Done".to_string(),
        },
        EarconDef {
            id: "error".to_string(),
            label: "Error".to_string(),
        },
        EarconDef {
            id: "listening".to_string(),
            label: "Listening".to_string(),
        },
        EarconDef {
            id: "thinking".to_string(),
            label: "Thinking".to_string(),
        },
    ]
}

pub fn find_earcon(earcons: &[EarconDef], id: &str) -> bool {
    earcons.iter().any(|e| e.id == id)
}

/// Merge built-in cues with stored cue definitions: a stored cue with the
/// same id overrides the built-in; new ids extend the catalog.
pub fn merge_catalog(stored: Vec<FeedbackCueDef>) -> Vec<FeedbackCueDef> {
    let mut by_id: BTreeMap<String, FeedbackCueDef> = BTreeMap::new();
    for cue in builtin_feedback_cues() {
        by_id.insert(cue.cue_id.clone(), cue);
    }
    for cue in stored {
        by_id.insert(cue.cue_id.clone(), cue);
    }
    by_id.into_values().collect()
}

pub fn find_cue<'a>(catalog: &'a [FeedbackCueDef], id: &str) -> Option<&'a FeedbackCueDef> {
    catalog.iter().find(|c| c.cue_id == id)
}

/// A cue is usable on a channel when it has text for that channel, or when it
/// is an earcon-only cue (no text at all, typed earcon id present).
pub fn cue_supports_channels(cue: &FeedbackCueDef, channels: CueChannels) -> bool {
    let earcon_only =
        cue.spoken_text.is_none() && cue.display_text.is_none() && cue.earcon_id.is_some();
    if earcon_only {
        return true;
    }
    let spoken_ok = !channels.allows_spoken() || cue.spoken_text.is_some();
    let displayed_ok = !channels.allows_displayed() || cue.display_text.is_some();
    spoken_ok && displayed_ok
}

/// Pure logical-clock rate limiter for automatic progress cues (milliseconds).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedbackThrottle {
    min_interval_ms: u64,
    last_allowed_ms: Option<u64>,
}

impl FeedbackThrottle {
    pub fn new(min_interval_ms: u64) -> Self {
        Self {
            min_interval_ms,
            last_allowed_ms: None,
        }
    }

    pub fn min_interval_ms(&self) -> u64 {
        self.min_interval_ms
    }

    /// Returns true (and records `now_ms`) when a cue may be emitted now.
    pub fn allow(&mut self, now_ms: u64) -> bool {
        match self.last_allowed_ms {
            None => {
                self.last_allowed_ms = Some(now_ms);
                true
            }
            Some(last) => {
                if now_ms.saturating_sub(last) >= self.min_interval_ms {
                    self.last_allowed_ms = Some(now_ms);
                    true
                } else {
                    false
                }
            }
        }
    }

    pub fn reset(&mut self) {
        self.last_allowed_ms = None;
    }
}

/// Validate a typed voice directive (used for tool/command supplied voices in
/// addition to the control-channel codec validation).
pub fn validate_voice_directive(voice: &VoiceDirective) -> Result<(), String> {
    if let Some(id) = &voice.id {
        if id.is_empty() || id.chars().any(char::is_control) {
            return Err("voice id must be non-empty without control characters".to_string());
        }
    }
    if let Some(instructions) = &voice.instructions {
        if instructions.is_empty() {
            return Err("voice instructions must not be empty".to_string());
        }
    }
    if let Some(speed) = voice.speed {
        if !speed.is_finite() || !(0.25..=4.0).contains(&speed) {
            return Err("voice speed must be within 0.25..=4.0".to_string());
        }
    }
    if voice.id.is_none() && voice.instructions.is_none() && voice.speed.is_none() && voice.seed.is_none()
    {
        return Err("voice directive requires at least one of id, instructions, speed, seed".to_string());
    }
    Ok(())
}
