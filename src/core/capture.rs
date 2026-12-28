// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Capture/utterance state machine (design §6.3).
//!
//! `Idle -> Capturing{utterance_id,...} -> Finalizing{utterance_id} -> Idle`
//! with explicit abort/timeout/disconnect/finalize-failure paths. Stale
//! utterance ids, invalid transitions, empty commits, and append overflow/zero
//! chunks are typed rejects; actions describe side effects for the gateway.

use crate::core::state_machine::{StateMachine, StepResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureState {
    Idle,
    Capturing {
        utterance_id: String,
        session_id: String,
        surface_id: String,
        bytes: u64,
    },
    Finalizing {
        utterance_id: String,
        session_id: String,
        surface_id: String,
    },
}

impl CaptureState {
    pub fn kind(&self) -> &'static str {
        match self {
            CaptureState::Idle => "idle",
            CaptureState::Capturing { .. } => "capturing",
            CaptureState::Finalizing { .. } => "finalizing",
        }
    }

    pub fn utterance_id(&self) -> Option<&str> {
        match self {
            CaptureState::Idle => None,
            CaptureState::Capturing { utterance_id, .. }
            | CaptureState::Finalizing { utterance_id, .. } => Some(utterance_id),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureEvent {
    Begin {
        utterance_id: String,
        session_id: String,
        surface_id: String,
    },
    Append {
        utterance_id: String,
        bytes: u64,
    },
    Commit {
        utterance_id: String,
    },
    Finalized {
        utterance_id: String,
    },
    FinalizeFailed {
        utterance_id: String,
        error: String,
    },
    Abort {
        utterance_id: String,
        reason: String,
    },
    Timeout {
        utterance_id: String,
    },
    Disconnect {
        utterance_id: String,
    },
}

impl CaptureEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            CaptureEvent::Begin { .. } => "begin",
            CaptureEvent::Append { .. } => "append",
            CaptureEvent::Commit { .. } => "commit",
            CaptureEvent::Finalized { .. } => "finalized",
            CaptureEvent::FinalizeFailed { .. } => "finalize_failed",
            CaptureEvent::Abort { .. } => "abort",
            CaptureEvent::Timeout { .. } => "timeout",
            CaptureEvent::Disconnect { .. } => "disconnect",
        }
    }

    pub fn utterance_id(&self) -> Option<&str> {
        match self {
            CaptureEvent::Begin { .. } => None,
            CaptureEvent::Append { utterance_id, .. }
            | CaptureEvent::Commit { utterance_id }
            | CaptureEvent::Finalized { utterance_id }
            | CaptureEvent::FinalizeFailed { utterance_id, .. }
            | CaptureEvent::Abort { utterance_id, .. }
            | CaptureEvent::Timeout { utterance_id }
            | CaptureEvent::Disconnect { utterance_id } => Some(utterance_id),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureAction {
    CreateDraft {
        utterance_id: String,
        session_id: String,
        surface_id: String,
    },
    OpenTempFile {
        utterance_id: String,
    },
    AppendChunk {
        utterance_id: String,
        bytes: u64,
    },
    FinalizeArtifact {
        utterance_id: String,
    },
    CleanupTemp {
        utterance_id: String,
    },
    PersistAborted {
        utterance_id: String,
        reason: String,
    },
    PersistFailed {
        utterance_id: String,
        error: String,
    },
    EmitEvent {
        event: &'static str,
        utterance_id: String,
        reason: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureReject {
    InvalidTransition {
        state: &'static str,
        event: &'static str,
    },
    AlreadyCapturing {
        current: String,
    },
    StaleUtteranceId {
        expected: String,
        got: String,
    },
    EmptyCapture {
        utterance_id: String,
    },
    ZeroLengthAppend {
        utterance_id: String,
    },
    Overflow {
        utterance_id: String,
    },
    InvalidInput(&'static str),
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CaptureMachine;

impl StateMachine for CaptureMachine {
    type State = CaptureState;
    type Event = CaptureEvent;
    type Action = CaptureAction;
    type Env = ();
    type Reject = CaptureReject;

    fn step(
        &self,
        state: &Self::State,
        event: Self::Event,
        _env: &Self::Env,
    ) -> StepResult<Self::State, Self::Action, Self::Reject> {
        let state_kind = state.kind();
        let event_kind = event.kind();
        match state {
            CaptureState::Idle => match event {
                CaptureEvent::Begin {
                    utterance_id,
                    session_id,
                    surface_id,
                } => {
                    if utterance_id.trim().is_empty()
                        || session_id.trim().is_empty()
                        || surface_id.trim().is_empty()
                    {
                        return StepResult::rejected(
                            state.clone(),
                            CaptureReject::InvalidInput("ids must not be empty"),
                        );
                    }
                    StepResult::transitioned(
                        CaptureState::Capturing {
                            utterance_id: utterance_id.clone(),
                            session_id: session_id.clone(),
                            surface_id: surface_id.clone(),
                            bytes: 0,
                        },
                        vec![
                            CaptureAction::CreateDraft {
                                utterance_id: utterance_id.clone(),
                                session_id,
                                surface_id,
                            },
                            CaptureAction::OpenTempFile {
                                utterance_id: utterance_id.clone(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.started",
                                utterance_id,
                                reason: None,
                            },
                        ],
                    )
                }
                other => StepResult::rejected(
                    state.clone(),
                    CaptureReject::InvalidTransition {
                        state: state_kind,
                        event: other.kind(),
                    },
                ),
            },
            CaptureState::Capturing {
                utterance_id: expected,
                session_id,
                surface_id,
                bytes,
            } => {
                if let CaptureEvent::Begin { .. } = event {
                    return StepResult::rejected(
                        state.clone(),
                        CaptureReject::AlreadyCapturing {
                            current: expected.clone(),
                        },
                    );
                }
                let got = match event.utterance_id() {
                    Some(id) => id.to_string(),
                    None => String::new(),
                };
                if got != *expected {
                    return StepResult::rejected(
                        state.clone(),
                        CaptureReject::StaleUtteranceId {
                            expected: expected.clone(),
                            got,
                        },
                    );
                }
                match event {
                    CaptureEvent::Append { bytes: delta, .. } => {
                        if delta == 0 {
                            return StepResult::rejected(
                                state.clone(),
                                CaptureReject::ZeroLengthAppend {
                                    utterance_id: expected.clone(),
                                },
                            );
                        }
                        let Some(total) = bytes.checked_add(delta) else {
                            return StepResult::rejected(
                                state.clone(),
                                CaptureReject::Overflow {
                                    utterance_id: expected.clone(),
                                },
                            );
                        };
                        StepResult::transitioned(
                            CaptureState::Capturing {
                                utterance_id: expected.clone(),
                                session_id: session_id.clone(),
                                surface_id: surface_id.clone(),
                                bytes: total,
                            },
                            vec![CaptureAction::AppendChunk {
                                utterance_id: expected.clone(),
                                bytes: delta,
                            }],
                        )
                    }
                    CaptureEvent::Commit { .. } => {
                        if *bytes == 0 {
                            return StepResult::rejected(
                                state.clone(),
                                CaptureReject::EmptyCapture {
                                    utterance_id: expected.clone(),
                                },
                            );
                        }
                        StepResult::transitioned(
                            CaptureState::Finalizing {
                                utterance_id: expected.clone(),
                                session_id: session_id.clone(),
                                surface_id: surface_id.clone(),
                            },
                            vec![CaptureAction::FinalizeArtifact {
                                utterance_id: expected.clone(),
                            }],
                        )
                    }
                    CaptureEvent::Abort { reason, .. } => StepResult::transitioned(
                        CaptureState::Idle,
                        vec![
                            CaptureAction::CleanupTemp {
                                utterance_id: expected.clone(),
                            },
                            CaptureAction::PersistAborted {
                                utterance_id: expected.clone(),
                                reason: reason.clone(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.aborted",
                                utterance_id: expected.clone(),
                                reason: Some(reason),
                            },
                        ],
                    ),
                    CaptureEvent::Timeout { .. } => StepResult::transitioned(
                        CaptureState::Idle,
                        vec![
                            CaptureAction::CleanupTemp {
                                utterance_id: expected.clone(),
                            },
                            CaptureAction::PersistAborted {
                                utterance_id: expected.clone(),
                                reason: "timeout".to_string(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.timeout",
                                utterance_id: expected.clone(),
                                reason: Some("timeout".to_string()),
                            },
                        ],
                    ),
                    CaptureEvent::Disconnect { .. } => StepResult::transitioned(
                        CaptureState::Idle,
                        vec![
                            CaptureAction::CleanupTemp {
                                utterance_id: expected.clone(),
                            },
                            CaptureAction::PersistAborted {
                                utterance_id: expected.clone(),
                                reason: "disconnect".to_string(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.disconnected",
                                utterance_id: expected.clone(),
                                reason: Some("disconnect".to_string()),
                            },
                        ],
                    ),
                    _ => StepResult::rejected(
                        state.clone(),
                        CaptureReject::InvalidTransition {
                            state: state_kind,
                            event: event_kind,
                        },
                    ),
                }
            }
            CaptureState::Finalizing {
                utterance_id: expected,
                ..
            } => {
                if let CaptureEvent::Begin { .. } = event {
                    return StepResult::rejected(
                        state.clone(),
                        CaptureReject::AlreadyCapturing {
                            current: expected.clone(),
                        },
                    );
                }
                let got = event.utterance_id().unwrap_or("").to_string();
                if got != *expected {
                    return StepResult::rejected(
                        state.clone(),
                        CaptureReject::StaleUtteranceId {
                            expected: expected.clone(),
                            got,
                        },
                    );
                }
                match event {
                    CaptureEvent::Finalized { .. } => StepResult::transitioned(
                        CaptureState::Idle,
                        vec![
                            CaptureAction::CleanupTemp {
                                utterance_id: expected.clone(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.finalized",
                                utterance_id: expected.clone(),
                                reason: None,
                            },
                        ],
                    ),
                    CaptureEvent::FinalizeFailed { error, .. } => StepResult::transitioned(
                        CaptureState::Idle,
                        vec![
                            CaptureAction::CleanupTemp {
                                utterance_id: expected.clone(),
                            },
                            CaptureAction::PersistFailed {
                                utterance_id: expected.clone(),
                                error: error.clone(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.failed",
                                utterance_id: expected.clone(),
                                reason: Some(error),
                            },
                        ],
                    ),
                    CaptureEvent::Abort { reason, .. } => StepResult::transitioned(
                        CaptureState::Idle,
                        vec![
                            CaptureAction::CleanupTemp {
                                utterance_id: expected.clone(),
                            },
                            CaptureAction::PersistAborted {
                                utterance_id: expected.clone(),
                                reason: reason.clone(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.aborted",
                                utterance_id: expected.clone(),
                                reason: Some(reason),
                            },
                        ],
                    ),
                    CaptureEvent::Timeout { .. } => StepResult::transitioned(
                        CaptureState::Idle,
                        vec![
                            CaptureAction::CleanupTemp {
                                utterance_id: expected.clone(),
                            },
                            CaptureAction::PersistAborted {
                                utterance_id: expected.clone(),
                                reason: "timeout".to_string(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.timeout",
                                utterance_id: expected.clone(),
                                reason: Some("timeout".to_string()),
                            },
                        ],
                    ),
                    CaptureEvent::Disconnect { .. } => StepResult::transitioned(
                        CaptureState::Idle,
                        vec![
                            CaptureAction::CleanupTemp {
                                utterance_id: expected.clone(),
                            },
                            CaptureAction::PersistAborted {
                                utterance_id: expected.clone(),
                                reason: "disconnect".to_string(),
                            },
                            CaptureAction::EmitEvent {
                                event: "capture.disconnected",
                                utterance_id: expected.clone(),
                                reason: Some("disconnect".to_string()),
                            },
                        ],
                    ),
                    _ => StepResult::rejected(
                        state.clone(),
                        CaptureReject::InvalidTransition {
                            state: state_kind,
                            event: event_kind,
                        },
                    ),
                }
            }
        }
    }
}
