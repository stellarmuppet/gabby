// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Pure token-budget evaluation for the 256K (configurable) chat context
//! (design §5.4, §6.5, §12.5). Counts come from Loom's exact
//! `/v1/chat/completions/input_tokens`; this module only applies thresholds
//! and output/tool headroom checks.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetLimits {
    pub max_tokens: u64,
    pub soft_threshold_tokens: u64,
    pub hard_threshold_tokens: u64,
    pub output_headroom_tokens: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HardBudgetReason {
    /// Exact input count reached the configured hard threshold (90% default).
    HardThreshold,
    /// Input count plus reserved/requested output budget exceeds max_tokens.
    OutputHeadroom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetEvaluation {
    pub input_tokens: u64,
    pub output_budget: u64,
    pub max_tokens: u64,
    pub soft_threshold_tokens: u64,
    pub hard_threshold_tokens: u64,
    pub soft_exceeded: bool,
    pub hard_exceeded: bool,
    pub hard_reason: Option<HardBudgetReason>,
    /// Readable effective hard boundary considering output headroom
    /// (`min(hard_threshold, max_tokens - output_headroom)`).
    pub effective_hard_tokens: u64,
}

/// Evaluate an exact input token count against configured thresholds.
/// `requested_output_tokens` is the per-request output budget when known
/// (e.g. sampling `max_tokens`), otherwise the configured output headroom is
/// reserved.
pub fn evaluate_budget(
    input_tokens: u64,
    requested_output_tokens: Option<u64>,
    limits: &BudgetLimits,
) -> BudgetEvaluation {
    let output_budget = requested_output_tokens.unwrap_or(limits.output_headroom_tokens);
    let hard_threshold_hit = input_tokens >= limits.hard_threshold_tokens;
    let headroom_hit = input_tokens
        .saturating_add(output_budget)
        > limits.max_tokens;
    let hard_exceeded = hard_threshold_hit || headroom_hit;
    let hard_reason = if hard_threshold_hit {
        Some(HardBudgetReason::HardThreshold)
    } else if headroom_hit {
        Some(HardBudgetReason::OutputHeadroom)
    } else {
        None
    };
    let soft_exceeded = input_tokens >= limits.soft_threshold_tokens;
    let effective_hard_tokens = limits
        .hard_threshold_tokens
        .min(limits.max_tokens.saturating_sub(limits.output_headroom_tokens));
    BudgetEvaluation {
        input_tokens,
        output_budget,
        max_tokens: limits.max_tokens,
        soft_threshold_tokens: limits.soft_threshold_tokens,
        hard_threshold_tokens: limits.hard_threshold_tokens,
        soft_exceeded,
        hard_exceeded,
        hard_reason,
        effective_hard_tokens,
    }
}
