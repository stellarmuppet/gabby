// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Session/turn/context state machine (design §6.4) and pure final-outcome
//! validation for the inner-most control-channel boundary (design §5.2–5.3).
//!
//! States: `Idle -> Preparing -> Generating <-> ToolPending/ToolRunning ->
//! Finalizing -> ExtendingContext -> Idle`, with explicit `RebuildingContext`
//! and `Failed` states. Events carrying a turn id reject stale/mismatched ids
//! with a typed reject and leave the state unchanged.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::control::{ControlSignal, FeedbackChannelSelection, VoiceDirective};
use crate::core::feedback::{CueChannels, FeedbackCueDef, find_cue, find_earcon, validate_voice_directive};
use crate::core::state_machine::{StateMachine, StepResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionState {
    Idle,
    Preparing {
        turn_id: String,
    },
    Generating {
        turn_id: String,
        step: u32,
    },
    ToolPending {
        turn_id: String,
        step: u32,
        remaining: u32,
    },
    ToolRunning {
        turn_id: String,
        step: u32,
        remaining: u32,
        call_id: String,
    },
    Finalizing {
        turn_id: String,
    },
    ExtendingContext {
        turn_id: String,
        context_rev: u64,
    },
    Cancelling {
        turn_id: String,
    },
    BargeInRecording {
        barge_in_id: String,
    },
    Compacting {
        kind: String,
        turn_id: Option<String>,
    },
    RebuildingContext {
        reason: String,
        turn_id: Option<String>,
        context_rev: Option<u64>,
    },
    Failed {
        turn_id: Option<String>,
        reason: String,
    },
}

impl SessionState {
    pub fn phase(&self) -> &'static str {
        match self {
            SessionState::Idle => "idle",
            SessionState::Preparing { .. } => "preparing",
            SessionState::Generating { .. } => "generating",
            SessionState::ToolPending { .. } => "tool_pending",
            SessionState::ToolRunning { .. } => "tool_running",
            SessionState::Finalizing { .. } => "finalizing",
            SessionState::ExtendingContext { .. } => "extending_context",
            SessionState::Cancelling { .. } => "cancelling",
            SessionState::BargeInRecording { .. } => "barge_in",
            SessionState::Compacting { .. } => "compacting",
            SessionState::RebuildingContext { .. } => "rebuilding_context",
            SessionState::Failed { .. } => "failed",
        }
    }

    pub fn turn_id(&self) -> Option<&str> {
        match self {
            SessionState::Idle => None,
            SessionState::Preparing { turn_id }
            | SessionState::Generating { turn_id, .. }
            | SessionState::ToolPending { turn_id, .. }
            | SessionState::ToolRunning { turn_id, .. }
            | SessionState::Finalizing { turn_id }
            | SessionState::ExtendingContext { turn_id, .. }
            | SessionState::Cancelling { turn_id } => Some(turn_id),
            SessionState::BargeInRecording { barge_in_id } => Some(barge_in_id),
            SessionState::Compacting { turn_id, .. } => turn_id.as_deref(),
            SessionState::RebuildingContext { turn_id, .. }
            | SessionState::Failed { turn_id, .. } => turn_id.as_deref(),
        }
    }

    pub fn is_idle(&self) -> bool {
        matches!(self, SessionState::Idle)
    }

    pub fn is_active_turn(&self) -> bool {
        matches!(
            self,
            SessionState::Preparing { .. }
                | SessionState::Generating { .. }
                | SessionState::ToolPending { .. }
                | SessionState::ToolRunning { .. }
                | SessionState::Finalizing { .. }
                | SessionState::ExtendingContext { .. }
                | SessionState::Cancelling { .. }
                | SessionState::BargeInRecording { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnEvent {
    StartTurn {
        turn_id: String,
        entry_id: String,
    },
    Prepared {
        turn_id: String,
    },
    ToolCalls {
        turn_id: String,
        calls: u32,
    },
    BeginToolCall {
        turn_id: String,
        call_id: String,
    },
    FinishToolCall {
        turn_id: String,
        call_id: String,
    },
    FinalOutcome {
        turn_id: String,
    },
    ContextCommitted {
        turn_id: String,
        context_rev: u64,
    },
    ContextExtended {
        turn_id: String,
    },
    Cancel {
        turn_id: String,
    },
    StartBargeIn {
        barge_in_id: String,
    },
    BargeInCommitted {
        barge_in_id: String,
        context_rev: u64,
    },
    StartCompaction {
        kind: String,
    },
    CompactionCompleted,
    CompactionFailed {
        reason: String,
    },
    NeedRebuild {
        reason: String,
    },
    Rebuilt,
    Fail {
        turn_id: Option<String>,
        reason: String,
    },
    Recover,
}

impl TurnEvent {
    /// Turn correlation id carried by this event, if any.
    pub fn turn_id_ref(&self) -> Option<&str> {
        match self {
            TurnEvent::StartTurn { turn_id, .. }
            | TurnEvent::Prepared { turn_id }
            | TurnEvent::ToolCalls { turn_id, .. }
            | TurnEvent::BeginToolCall { turn_id, .. }
            | TurnEvent::FinishToolCall { turn_id, .. }
            | TurnEvent::FinalOutcome { turn_id }
            | TurnEvent::ContextCommitted { turn_id, .. }
            | TurnEvent::ContextExtended { turn_id }
            | TurnEvent::Cancel { turn_id } => Some(turn_id),
            TurnEvent::StartBargeIn { barge_in_id }
            | TurnEvent::BargeInCommitted { barge_in_id, .. } => Some(barge_in_id),
            TurnEvent::Fail { turn_id, .. } => turn_id.as_deref(),
            TurnEvent::NeedRebuild { .. }
            | TurnEvent::Rebuilt
            | TurnEvent::Recover
            | TurnEvent::StartCompaction { .. }
            | TurnEvent::CompactionCompleted
            | TurnEvent::CompactionFailed { .. } => None,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            TurnEvent::StartTurn { .. } => "start_turn",
            TurnEvent::Prepared { .. } => "prepared",
            TurnEvent::ToolCalls { .. } => "tool_calls",
            TurnEvent::BeginToolCall { .. } => "begin_tool_call",
            TurnEvent::FinishToolCall { .. } => "finish_tool_call",
            TurnEvent::FinalOutcome { .. } => "final_outcome",
            TurnEvent::ContextCommitted { .. } => "context_committed",
            TurnEvent::ContextExtended { .. } => "context_extended",
            TurnEvent::Cancel { .. } => "cancel",
            TurnEvent::StartBargeIn { .. } => "start_barge_in",
            TurnEvent::BargeInCommitted { .. } => "barge_in_committed",
            TurnEvent::StartCompaction { .. } => "start_compaction",
            TurnEvent::CompactionCompleted => "compaction_completed",
            TurnEvent::CompactionFailed { .. } => "compaction_failed",
            TurnEvent::NeedRebuild { .. } => "need_rebuild",
            TurnEvent::Rebuilt => "rebuilt",
            TurnEvent::Fail { .. } => "fail",
            TurnEvent::Recover => "recover",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnAction {
    EmitPhase { phase: &'static str },
    EmitResponseFinal,
    ExtendContext,
    RebuildContext,
    EmitTurnFailed,
    EmitIdle,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnReject {
    InvalidTransition {
        state: &'static str,
        event: &'static str,
    },
    StaleTurnId {
        expected: Option<String>,
        got: Option<String>,
    },
    InvalidArgument {
        event: &'static str,
        reason: String,
    },
    StepCapExceeded {
        step: u32,
        max_tool_steps: u32,
    },
    ToolCallMismatch {
        expected: String,
        got: String,
    },
    NotCancellable {
        phase: &'static str,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnMachineEnv {
    pub max_tool_steps: u32,
}

impl Default for TurnMachineEnv {
    fn default() -> Self {
        Self { max_tool_steps: 6 }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SessionMachine;

impl SessionMachine {
    pub fn start(&self, state: &SessionState, turn_id: &str, entry_id: &str, env: &TurnMachineEnv) -> SessionState {
        match self.step(
            state,
            TurnEvent::StartTurn {
                turn_id: turn_id.to_string(),
                entry_id: entry_id.to_string(),
            },
            env,
        ) {
            StepResult::Transitioned(t) => t.next,
            StepResult::Rejected { .. } => state.clone(),
        }
    }

    pub fn fail_state(&self, turn_id: Option<String>, reason: String) -> SessionState {
        SessionState::Failed { turn_id, reason }
    }
}

fn turn_id_matches(state_turn: Option<&str>, event_turn: &str) -> bool {
    match state_turn {
        Some(expected) => expected == event_turn,
        None => false,
    }
}

fn stale(state: &SessionState, _event: &str, got: Option<&str>) -> StepResult<SessionState, TurnAction, TurnReject> {
    StepResult::rejected(
        state.clone(),
        TurnReject::StaleTurnId {
            expected: state.turn_id().map(str::to_string),
            got: got.map(str::to_string),
        },
    )
}

fn stray_stale(state: &SessionState, got: &str) -> StepResult<SessionState, TurnAction, TurnReject> {
    StepResult::rejected(
        state.clone(),
        TurnReject::StaleTurnId {
            expected: state.turn_id().map(str::to_string),
            got: Some(got.to_string()),
        },
    )
}

fn invalid(state: &SessionState, event: &TurnEvent) -> StepResult<SessionState, TurnAction, TurnReject> {
    StepResult::rejected(
        state.clone(),
        TurnReject::InvalidTransition {
            state: state.phase(),
            event: event.kind(),
        },
    )
}

fn check_turn_id(
    state: &SessionState,
    event: &TurnEvent,
    turn_id: &str,
) -> Option<StepResult<SessionState, TurnAction, TurnReject>> {
    let current = match state {
        SessionState::Idle => None,
        SessionState::Failed { .. } | SessionState::RebuildingContext { .. } => {
            return Some(invalid(state, event));
        }
        other => other.turn_id(),
    };
    if !turn_id_matches(current, turn_id) {
        return Some(stale(state, event.kind(), Some(turn_id)));
    }
    None
}

impl StateMachine for SessionMachine {
    type State = SessionState;
    type Event = TurnEvent;
    type Action = TurnAction;
    type Env = TurnMachineEnv;
    type Reject = TurnReject;

    fn step(
        &self,
        state: &Self::State,
        event: Self::Event,
        env: &Self::Env,
    ) -> StepResult<Self::State, Self::Action, Self::Reject> {
        // Universal stale-id guard: a turn-correlated event addressed to a
        // different turn always rejects as StaleTurnId, even before checking
        // whether the event variant is legal for the current phase.
        if let (Some(expected), Some(got)) = (state.turn_id(), event.turn_id_ref()) {
            if expected != got {
                return stray_stale(state, got);
            }
        }
        match (state, event.clone()) {
            (
                SessionState::Idle,
                TurnEvent::StartTurn { turn_id, entry_id },
            ) => {
                if turn_id.trim().is_empty() || entry_id.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "start_turn",
                            reason: "turn_id and entry_id must be non-empty".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::Preparing {
                        turn_id: turn_id.clone(),
                    },
                    vec![TurnAction::EmitPhase {
                        phase: "preparing",
                    }],
                )
            }
            (SessionState::Preparing { .. }, TurnEvent::Prepared { turn_id }) => {
                if let Some(rej) = check_turn_id(state, &TurnEvent::Prepared { turn_id: turn_id.clone() }, &turn_id) {
                    return rej;
                }
                StepResult::transitioned(
                    SessionState::Generating {
                        turn_id,
                        step: 0,
                    },
                    vec![TurnAction::EmitPhase {
                        phase: "generating",
                    }],
                )
            }
            (
                SessionState::Generating { turn_id: current, step },
                TurnEvent::ToolCalls {
                    turn_id,
                    calls,
                },
            ) => {
                if current != &turn_id {
                    return stale(state, "tool_calls", Some(&turn_id));
                }
                if calls == 0 {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "tool_calls",
                            reason: "tool call batch must contain at least one call".to_string(),
                        },
                    );
                }
                if *step >= env.max_tool_steps {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::StepCapExceeded {
                            step: *step,
                            max_tool_steps: env.max_tool_steps,
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::ToolPending {
                        turn_id,
                        step: *step,
                        remaining: calls,
                    },
                    vec![TurnAction::EmitPhase {
                        phase: "tool_pending",
                    }],
                )
            }
            (
                SessionState::ToolPending {
                    turn_id: current,
                    step,
                    remaining,
                },
                TurnEvent::BeginToolCall { turn_id, call_id },
            ) => {
                if current != &turn_id {
                    return stale(state, "begin_tool_call", Some(&turn_id));
                }
                if call_id.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "begin_tool_call",
                            reason: "call_id must not be empty".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::ToolRunning {
                        turn_id,
                        step: *step,
                        remaining: *remaining,
                        call_id,
                    },
                    vec![TurnAction::EmitPhase {
                        phase: "tool_running",
                    }],
                )
            }
            (
                SessionState::ToolRunning {
                    turn_id: current,
                    step,
                    remaining,
                    call_id,
                },
                TurnEvent::FinishToolCall { turn_id, call_id: got },
            ) => {
                if current != &turn_id {
                    return stale(state, "finish_tool_call", Some(&turn_id));
                }
                if call_id != &got {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::ToolCallMismatch {
                            expected: call_id.clone(),
                            got,
                        },
                    );
                }
                if *remaining <= 1 {
                    StepResult::transitioned(
                        SessionState::Generating {
                            turn_id,
                            step: step.saturating_add(1),
                        },
                        vec![TurnAction::EmitPhase {
                            phase: "generating",
                        }],
                    )
                } else {
                    StepResult::transitioned(
                        SessionState::ToolPending {
                            turn_id: turn_id.clone(),
                            step: *step,
                            remaining: remaining - 1,
                        },
                        vec![TurnAction::EmitPhase {
                            phase: "tool_pending",
                        }],
                    )
                }
            }
            (
                SessionState::Generating { .. },
                TurnEvent::FinalOutcome { turn_id },
            ) => {
                if let Some(rej) = check_turn_id(
                    state,
                    &TurnEvent::FinalOutcome { turn_id: turn_id.clone() },
                    &turn_id,
                ) {
                    return rej;
                }
                StepResult::transitioned(
                    SessionState::Finalizing { turn_id },
                    vec![
                        TurnAction::EmitResponseFinal,
                        TurnAction::EmitPhase {
                            phase: "finalizing",
                        },
                    ],
                )
            }
            (
                SessionState::Finalizing { .. },
                TurnEvent::ContextCommitted {
                    turn_id,
                    context_rev,
                },
            ) => {
                if let Some(rej) = check_turn_id(
                    state,
                    &TurnEvent::ContextCommitted {
                        turn_id: turn_id.clone(),
                        context_rev,
                    },
                    &turn_id,
                ) {
                    return rej;
                }
                if context_rev == 0 {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "context_committed",
                            reason: "context_rev must be >= 1".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::ExtendingContext {
                        turn_id,
                        context_rev,
                    },
                    vec![
                        TurnAction::EmitPhase {
                            phase: "extending_context",
                        },
                        TurnAction::ExtendContext,
                    ],
                )
            }
            (
                SessionState::ExtendingContext { .. },
                TurnEvent::ContextExtended { turn_id },
            ) => {
                if let Some(rej) = check_turn_id(
                    state,
                    &TurnEvent::ContextExtended { turn_id: turn_id.clone() },
                    &turn_id,
                ) {
                    return rej;
                }
                StepResult::transitioned(
                    SessionState::Idle,
                    vec![
                        TurnAction::EmitPhase { phase: "idle" },
                        TurnAction::EmitIdle,
                    ],
                )
            }
            (
                SessionState::Preparing { .. }
                | SessionState::Generating { .. }
                | SessionState::ToolPending { .. }
                | SessionState::ToolRunning { .. },
                TurnEvent::Cancel { turn_id },
            ) => {
                if let Some(current) = state.turn_id() {
                    if current != turn_id {
                        return stray_stale(state, &turn_id);
                    }
                }
                if turn_id.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "cancel",
                            reason: "turn_id must not be empty".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::Cancelling { turn_id },
                    vec![TurnAction::EmitPhase {
                        phase: "cancelling",
                    }],
                )
            }
            (
                SessionState::Finalizing { .. }
                | SessionState::ExtendingContext { .. }
                | SessionState::BargeInRecording { .. }
                | SessionState::Compacting { .. }
                | SessionState::RebuildingContext { .. },
                TurnEvent::Cancel { .. },
            ) => StepResult::rejected(
                state.clone(),
                TurnReject::NotCancellable {
                    phase: state.phase(),
                },
            ),
            (SessionState::Idle, TurnEvent::StartBargeIn { barge_in_id }) => {
                if barge_in_id.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "start_barge_in",
                            reason: "barge_in_id must not be empty".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::BargeInRecording { barge_in_id },
                    vec![TurnAction::EmitPhase {
                        phase: "barge_in",
                    }],
                )
            }
            (
                SessionState::BargeInRecording { .. },
                TurnEvent::BargeInCommitted {
                    barge_in_id,
                    context_rev,
                },
            ) => {
                if let Some(current) = state.turn_id() {
                    if current != barge_in_id {
                        return stray_stale(state, &barge_in_id);
                    }
                }
                if context_rev == 0 {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "barge_in_committed",
                            reason: "context_rev must be >= 1".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::ExtendingContext {
                        turn_id: barge_in_id,
                        context_rev,
                    },
                    vec![
                        TurnAction::EmitPhase {
                            phase: "extending_context",
                        },
                        TurnAction::ExtendContext,
                    ],
                )
            }
            (SessionState::Idle, TurnEvent::StartCompaction { kind }) => {
                if kind.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "start_compaction",
                            reason: "kind must not be empty".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::Compacting {
                        kind,
                        turn_id: None,
                    },
                    vec![TurnAction::EmitPhase {
                        phase: "compacting",
                    }],
                )
            }
            (SessionState::Preparing { turn_id }, TurnEvent::StartCompaction { kind }) => {
                if kind.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "start_compaction",
                            reason: "kind must not be empty".to_string(),
                        },
                    );
                }
                // Forced pre-turn compaction blocks in Preparing and returns to
                // Preparing after the compacted canonical context is ready.
                StepResult::transitioned(
                    SessionState::Compacting {
                        kind,
                        turn_id: Some(turn_id.clone()),
                    },
                    vec![TurnAction::EmitPhase {
                        phase: "compacting",
                    }],
                )
            }
            (
                SessionState::Compacting {
                    turn_id: None, ..
                },
                TurnEvent::CompactionCompleted,
            ) => StepResult::transitioned(
                SessionState::Idle,
                vec![
                    TurnAction::EmitPhase { phase: "idle" },
                    TurnAction::EmitIdle,
                ],
            ),
            (
                SessionState::Compacting {
                    turn_id: Some(turn_id),
                    ..
                },
                TurnEvent::CompactionCompleted,
            ) => StepResult::transitioned(
                SessionState::Preparing {
                    turn_id: turn_id.clone(),
                },
                vec![TurnAction::EmitPhase {
                    phase: "preparing",
                }],
            ),
            (
                SessionState::Compacting { turn_id, .. },
                TurnEvent::CompactionFailed { reason },
            ) => {
                if reason.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "compaction_failed",
                            reason: "reason must not be empty".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::Failed {
                        turn_id: turn_id.clone(),
                        reason,
                    },
                    vec![TurnAction::EmitTurnFailed],
                )
            }
            (
                SessionState::Preparing { turn_id }
                | SessionState::Generating { turn_id, .. }
                | SessionState::ToolPending { turn_id, .. }
                | SessionState::ToolRunning { turn_id, .. }
                | SessionState::Finalizing { turn_id },
                TurnEvent::NeedRebuild { reason },
            ) => {
                if reason.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "need_rebuild",
                            reason: "reason must not be empty".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::RebuildingContext {
                        reason,
                        turn_id: Some(turn_id.clone()),
                        context_rev: None,
                    },
                    vec![TurnAction::RebuildContext],
                )
            }
            (
                SessionState::ExtendingContext {
                    turn_id,
                    context_rev,
                },
                TurnEvent::NeedRebuild { reason },
            ) => {
                if reason.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        TurnReject::InvalidArgument {
                            event: "need_rebuild",
                            reason: "reason must not be empty".to_string(),
                        },
                    );
                }
                StepResult::transitioned(
                    SessionState::RebuildingContext {
                        reason,
                        turn_id: Some(turn_id.clone()),
                        context_rev: Some(*context_rev),
                    },
                    vec![TurnAction::RebuildContext],
                )
            }
            (SessionState::RebuildingContext { .. }, TurnEvent::Rebuilt) => {
                StepResult::transitioned(
                    SessionState::Idle,
                    vec![TurnAction::EmitPhase { phase: "idle" }],
                )
            }
            (SessionState::Failed { .. }, TurnEvent::Recover) => {
                StepResult::transitioned(
                    SessionState::Idle,
                    vec![TurnAction::EmitPhase { phase: "idle" }],
                )
            }
            (
                active,
                TurnEvent::Fail { turn_id, reason },
            ) if !matches!(active, SessionState::Idle)
                && !matches!(active, SessionState::Failed { .. }) =>
            {
                // Stale explicit turn ids are rejected while an active turn is
                // known; `None` always matches (system-initiated failure).
                if let (Some(expected), Some(got)) = (active.turn_id(), turn_id.as_deref()) {
                    if expected != got {
                        return stale(active, "fail", Some(got));
                    }
                }
                let next = SessionState::Failed {
                    turn_id: turn_id.or_else(|| active.turn_id().map(str::to_string)),
                    reason,
                };
                StepResult::transitioned(next, vec![TurnAction::EmitTurnFailed])
            }
            _ => invalid(state, &event),
        }
    }

    fn is_terminal(_state: &Self::State) -> bool {
        // Idle can always accept StartTurn; Failed accepts Recover;
        // RebuildingContext accepts Rebuilt/Fail. No terminal states in the
        // session machine (the actor lifetime is outside this pure FSM).
        false
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OutcomeKind {
    Speak { text: String },
    Silence,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FeedbackCueRef {
    pub cue_id: String,
    pub channels: CueChannels,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spoken_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earcon_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voice: Option<VoiceDirective>,
}

/// Canonical validated final outcome for one turn (never contains raw control
/// markup: the inner-most codec already stripped it).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResponseOutcome {
    pub outcome: OutcomeKind,
    #[serde(default)]
    pub close_audio: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voice: Option<VoiceDirective>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub earcons: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feedback: Vec<FeedbackCueRef>,
}

impl ResponseOutcome {
    pub fn silence(close_audio: bool) -> Self {
        Self {
            outcome: OutcomeKind::Silence,
            close_audio,
            voice: None,
            earcons: Vec::new(),
            feedback: Vec::new(),
        }
    }

    pub fn speak(text: impl Into<String>, close_audio: bool) -> Self {
        Self {
            outcome: OutcomeKind::Speak { text: text.into() },
            close_audio,
            voice: None,
            earcons: Vec::new(),
            feedback: Vec::new(),
        }
    }

    pub fn speech_text(&self) -> Option<&str> {
        match &self.outcome {
            OutcomeKind::Speak { text } => Some(text.as_str()),
            OutcomeKind::Silence => None,
        }
    }

    pub fn is_silence(&self) -> bool {
        matches!(self.outcome, OutcomeKind::Silence)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum OutcomeError {
    #[error("unexpected context-ack control in a normal turn response")]
    UnexpectedContextAck,
    #[error("silent-response control cannot be combined with free response text")]
    SilentWithText,
    #[error("response has neither free text nor a silent-response control")]
    EmptyResponse,
    #[error("multiple voice directives in one response")]
    MultipleVoiceDirectives,
    #[error("invalid voice directive: {0}")]
    InvalidVoice(String),
    #[error("unknown feedback cue {cue_id:?}")]
    UnknownFeedbackCue { cue_id: String },
    #[error("feedback cue {cue_id:?} does not support requested channel {channel}")]
    UnsupportedFeedbackChannel { cue_id: String, channel: &'static str },
    #[error("unknown earcon id {id:?}")]
    UnknownEarcon { id: String },
    #[error("invalid feedback request: {0}")]
    InvalidFeedback(String),
}

fn resolve_cue_channels(
    requested: Option<FeedbackChannelSelection>,
    default: CueChannels,
) -> CueChannels {
    match requested {
        None => default,
        Some(FeedbackChannelSelection::Spoken) => CueChannels::Spoken,
        Some(FeedbackChannelSelection::Displayed) => CueChannels::Displayed,
        Some(FeedbackChannelSelection::Both) => CueChannels::Both,
    }
}

/// Validate decoded control signals + free text into one canonical
/// [`ResponseOutcome`]. Malformed/invalid combinations fail closed with a
/// typed [`OutcomeError`]; no raw markup ever leaves this function.
pub fn validate_final_outcome(
    free_text: &str,
    signals: &[ControlSignal],
    catalog: &[FeedbackCueDef],
    earcons: &[crate::core::feedback::EarconDef],
) -> Result<ResponseOutcome, OutcomeError> {
    let text = free_text.trim();
    let mut silent = false;
    let mut close_audio = false;
    let mut voice: Option<VoiceDirective> = None;
    let mut earcon_ids: Vec<String> = Vec::new();
    let mut feedback: Vec<FeedbackCueRef> = Vec::new();

    for signal in signals {
        match signal {
            ControlSignal::SilentResponse => {
                if silent {
                    return Err(OutcomeError::InvalidFeedback(
                        "duplicate silent-response control".to_string(),
                    ));
                }
                silent = true;
            }
            ControlSignal::CloseAudio => close_audio = true,
            ControlSignal::Voice(directive) => {
                if voice.is_some() {
                    return Err(OutcomeError::MultipleVoiceDirectives);
                }
                validate_voice_directive(directive).map_err(OutcomeError::InvalidVoice)?;
                voice = Some(directive.clone());
            }
            ControlSignal::Earcon { id } => {
                if !find_earcon(earcons, id) {
                    return Err(OutcomeError::UnknownEarcon { id: id.clone() });
                }
                if !earcon_ids.contains(id) {
                    earcon_ids.push(id.clone());
                }
            }
            ControlSignal::Feedback { id, channels } => {
                let cue = find_cue(catalog, id)
                    .ok_or_else(|| OutcomeError::UnknownFeedbackCue { cue_id: id.clone() })?;
                let resolved = resolve_cue_channels(*channels, cue.channels);
                if !crate::core::feedback::cue_supports_channels(cue, resolved) {
                    let channel = if resolved.allows_spoken() && cue.spoken_text.is_none() {
                        "spoken"
                    } else {
                        "displayed"
                    };
                    return Err(OutcomeError::UnsupportedFeedbackChannel {
                        cue_id: id.clone(),
                        channel,
                    });
                }
                feedback.push(FeedbackCueRef {
                    cue_id: id.clone(),
                    channels: resolved,
                    spoken_text: cue.spoken_text.clone(),
                    display_text: cue.display_text.clone(),
                    earcon_id: cue.earcon_id.clone(),
                    voice: cue.voice.clone(),
                });
            }
            ControlSignal::ContextAck => return Err(OutcomeError::UnexpectedContextAck),
        }
    }

    if silent {
        if !text.is_empty() {
            return Err(OutcomeError::SilentWithText);
        }
        Ok(ResponseOutcome {
            outcome: OutcomeKind::Silence,
            close_audio,
            voice,
            earcons: earcon_ids,
            feedback,
        })
    } else if text.is_empty() {
        Err(OutcomeError::EmptyResponse)
    } else {
        Ok(ResponseOutcome {
            outcome: OutcomeKind::Speak {
                text: text.to_string(),
            },
            close_audio,
            voice,
            earcons: earcon_ids,
            feedback,
        })
    }
}
