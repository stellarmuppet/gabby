// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Core domain types, explicit state machines, and policies.
//!
//! State machines are pure synchronous transition functions
//! ([`StateMachine`]): `step(state, event, env) -> StepResult`. Invalid
//! event/state pairs and stale correlation ids are explicit typed rejects, not
//! panics. Every machine is covered by exhaustive state × event edge tests via
//! [`harness::exhaustive_check`]; see `docs/state-machines.md`.
//!
//! [`job::JobMachine`] is the M0 reference machine; later milestones add
//! session, turn, capture, surface, and gateway machines following the same
//! pattern, executed by tokio task actors.

pub mod budget;
pub mod capture;
pub mod feedback;
pub mod harness;
pub mod job;
pub mod state_machine;
pub mod surface;
pub mod turn;

pub use budget::{
    BudgetEvaluation, BudgetLimits, HardBudgetReason, evaluate_budget,
};
pub use capture::{
    CaptureAction, CaptureEvent, CaptureMachine, CaptureReject, CaptureState,
};
pub use harness::{EdgeKind, ExhaustiveReport, exhaustive_check};
pub use job::{JobAction, JobEvent, JobId, JobMachine, JobReject, JobState};
pub use state_machine::{StateMachine, StepResult, Transition};
pub use surface::{
    SurfaceAction, SurfaceBindingMachine, SurfaceEvent, SurfaceReject, SurfaceState,
};
pub use feedback::{
    CueChannels, EarconDef, FeedbackCueDef, FeedbackThrottle, builtin_earcons,
    builtin_feedback_cues, cue_supports_channels, find_cue, find_earcon, merge_catalog,
    validate_voice_directive,
};
pub use turn::{
    FeedbackCueRef, OutcomeError, OutcomeKind, ResponseOutcome, SessionMachine, SessionState,
    TurnAction, TurnEvent, TurnMachineEnv, TurnReject, validate_final_outcome,
};
