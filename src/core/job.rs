// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Reference state machine for bounded background jobs (M0).
//!
//! States: `Queued -> Running -> Succeeded | Failed | Cancelled` (terminal
//! states reject all further events). This mirrors the media-job lifecycle in
//! design §6.1/§6.3 and exercises the M0 state-machine runtime: explicit
//! transitions, typed actions, error/timeout paths, and stale job/attempt id
//! rejection.

use std::fmt;

use crate::core::state_machine::{StateMachine, StepResult};

pub const JOB_TIMEOUT_ERROR: &str = "timeout";

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JobId(String);

impl JobId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for JobId {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobState {
    Queued { job_id: JobId },
    Running { job_id: JobId, attempt: u64 },
    Succeeded { job_id: JobId },
    Failed { job_id: JobId, error: String },
    Cancelled { job_id: JobId, reason: String },
}

impl JobState {
    pub fn job_id(&self) -> &JobId {
        match self {
            JobState::Queued { job_id }
            | JobState::Running { job_id, .. }
            | JobState::Succeeded { job_id }
            | JobState::Failed { job_id, .. }
            | JobState::Cancelled { job_id, .. } => job_id,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            JobState::Queued { .. } => "queued",
            JobState::Running { .. } => "running",
            JobState::Succeeded { .. } => "succeeded",
            JobState::Failed { .. } => "failed",
            JobState::Cancelled { .. } => "cancelled",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobEvent {
    Start {
        job_id: JobId,
        attempt: u64,
    },
    Complete {
        job_id: JobId,
        attempt: u64,
    },
    Fail {
        job_id: JobId,
        attempt: u64,
        error: String,
    },
    Timeout {
        job_id: JobId,
        attempt: u64,
    },
    Cancel {
        job_id: JobId,
        reason: String,
    },
}

impl JobEvent {
    pub fn job_id(&self) -> &JobId {
        match self {
            JobEvent::Start { job_id, .. }
            | JobEvent::Complete { job_id, .. }
            | JobEvent::Fail { job_id, .. }
            | JobEvent::Timeout { job_id, .. }
            | JobEvent::Cancel { job_id, .. } => job_id,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            JobEvent::Start { .. } => "start",
            JobEvent::Complete { .. } => "complete",
            JobEvent::Fail { .. } => "fail",
            JobEvent::Timeout { .. } => "timeout",
            JobEvent::Cancel { .. } => "cancel",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobAction {
    EmitStarted { job_id: JobId, attempt: u64 },
    EmitSucceeded { job_id: JobId },
    EmitFailed { job_id: JobId, error: String },
    EmitCancelled { job_id: JobId, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobReject {
    Terminal {
        state: &'static str,
        event: &'static str,
    },
    StaleJobId {
        expected: JobId,
        got: JobId,
    },
    StaleAttempt {
        job_id: JobId,
        expected: u64,
        got: u64,
    },
    InvalidTransition {
        state: &'static str,
        event: &'static str,
    },
}

/// Pure job lifecycle machine. Environment is `()` for the reference machine.
#[derive(Debug, Clone, Copy, Default)]
pub struct JobMachine;

impl StateMachine for JobMachine {
    type State = JobState;
    type Event = JobEvent;
    type Action = JobAction;
    type Env = ();
    type Reject = JobReject;

    fn is_terminal(state: &Self::State) -> bool {
        matches!(
            state,
            JobState::Succeeded { .. } | JobState::Failed { .. } | JobState::Cancelled { .. }
        )
    }

    fn step(
        &self,
        state: &Self::State,
        event: Self::Event,
        _env: &Self::Env,
    ) -> StepResult<Self::State, Self::Action, Self::Reject> {
        let state_kind = state.kind();
        let event_kind = event.kind();
        if Self::is_terminal(state) {
            return StepResult::rejected(
                state.clone(),
                JobReject::Terminal {
                    state: state_kind,
                    event: event_kind,
                },
            );
        }

        let expected_job = state.job_id().clone();
        let got_job = event.job_id().clone();
        if got_job != expected_job {
            return StepResult::rejected(
                state.clone(),
                JobReject::StaleJobId {
                    expected: expected_job,
                    got: got_job,
                },
            );
        }

        match (state, event) {
            (JobState::Queued { .. }, JobEvent::Start { job_id, attempt }) => {
                StepResult::transitioned(
                    JobState::Running {
                        job_id: job_id.clone(),
                        attempt,
                    },
                    vec![JobAction::EmitStarted { job_id, attempt }],
                )
            }
            (JobState::Queued { .. }, JobEvent::Cancel { job_id, reason }) => {
                StepResult::transitioned(
                    JobState::Cancelled {
                        job_id: job_id.clone(),
                        reason: reason.clone(),
                    },
                    vec![JobAction::EmitCancelled { job_id, reason }],
                )
            }
            (JobState::Running { job_id, attempt: current }, JobEvent::Complete { attempt, .. }) => {
                if attempt != *current {
                    return StepResult::rejected(
                        state.clone(),
                        JobReject::StaleAttempt {
                            job_id: job_id.clone(),
                            expected: *current,
                            got: attempt,
                        },
                    );
                }
                StepResult::transitioned(
                    JobState::Succeeded {
                        job_id: job_id.clone(),
                    },
                    vec![JobAction::EmitSucceeded {
                        job_id: job_id.clone(),
                    }],
                )
            }
            (
                JobState::Running { job_id, attempt: current },
                JobEvent::Fail { attempt, error, .. },
            ) => {
                if attempt != *current {
                    return StepResult::rejected(
                        state.clone(),
                        JobReject::StaleAttempt {
                            job_id: job_id.clone(),
                            expected: *current,
                            got: attempt,
                        },
                    );
                }
                StepResult::transitioned(
                    JobState::Failed {
                        job_id: job_id.clone(),
                        error: error.clone(),
                    },
                    vec![JobAction::EmitFailed {
                        job_id: job_id.clone(),
                        error,
                    }],
                )
            }
            (
                JobState::Running { job_id, attempt: current },
                JobEvent::Timeout { attempt, .. },
            ) => {
                if attempt != *current {
                    return StepResult::rejected(
                        state.clone(),
                        JobReject::StaleAttempt {
                            job_id: job_id.clone(),
                            expected: *current,
                            got: attempt,
                        },
                    );
                }
                StepResult::transitioned(
                    JobState::Failed {
                        job_id: job_id.clone(),
                        error: JOB_TIMEOUT_ERROR.to_string(),
                    },
                    vec![JobAction::EmitFailed {
                        job_id: job_id.clone(),
                        error: JOB_TIMEOUT_ERROR.to_string(),
                    }],
                )
            }
            (JobState::Running { job_id, .. }, JobEvent::Cancel { reason, .. }) => {
                StepResult::transitioned(
                    JobState::Cancelled {
                        job_id: job_id.clone(),
                        reason: reason.clone(),
                    },
                    vec![JobAction::EmitCancelled {
                        job_id: job_id.clone(),
                        reason,
                    }],
                )
            }
            _ => StepResult::rejected(
                state.clone(),
                JobReject::InvalidTransition {
                    state: state_kind,
                    event: event_kind,
                },
            ),
        }
    }
}
