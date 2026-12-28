// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Surface/session binding state machine (design §6.2).
//!
//! `Unbound -> Bound{session_id}` via `Bind`; `Bound{from}` ->
//! `Switching{from,to,command_id}` via `Switch`; `Switching` completes to
//! `Bound{to}` or fails back to `Bound{from}` with explicit events. No
//! half-bound state; stale/mismatched command ids are typed rejects.

use crate::core::state_machine::{StateMachine, StepResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SurfaceState {
    Unbound,
    Bound {
        session_id: String,
    },
    Switching {
        from: String,
        to: String,
        command_id: String,
    },
}

impl SurfaceState {
    pub fn kind(&self) -> &'static str {
        match self {
            SurfaceState::Unbound => "unbound",
            SurfaceState::Bound { .. } => "bound",
            SurfaceState::Switching { .. } => "switching",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SurfaceEvent {
    Bind {
        session_id: String,
    },
    Switch {
        to: String,
        command_id: String,
    },
    SwitchCompleted {
        command_id: String,
    },
    SwitchFailed {
        command_id: String,
        reason: String,
    },
}

impl SurfaceEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            SurfaceEvent::Bind { .. } => "bind",
            SurfaceEvent::Switch { .. } => "switch",
            SurfaceEvent::SwitchCompleted { .. } => "switch_completed",
            SurfaceEvent::SwitchFailed { .. } => "switch_failed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SurfaceAction {
    PersistBinding { session_id: String },
    EmitBound { session_id: String },
    RequestQuiesce { from: String, to: String, command_id: String },
    PersistSwitched { from: String, to: String, command_id: String },
    EmitSwitched { from: String, to: String, command_id: String },
    EmitSwitchFailed { command_id: String, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SurfaceReject {
    InvalidTransition {
        state: &'static str,
        event: &'static str,
    },
    StaleCommandId {
        expected: String,
        got: String,
    },
    InvalidCommandId,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SurfaceBindingMachine;

impl StateMachine for SurfaceBindingMachine {
    type State = SurfaceState;
    type Event = SurfaceEvent;
    type Action = SurfaceAction;
    type Env = ();
    type Reject = SurfaceReject;

    fn step(
        &self,
        state: &Self::State,
        event: Self::Event,
        _env: &Self::Env,
    ) -> StepResult<Self::State, Self::Action, Self::Reject> {
        let state_kind = state.kind();
        let event_kind = event.kind();
        match (state, event) {
            (SurfaceState::Unbound, SurfaceEvent::Bind { session_id }) => {
                if session_id.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        SurfaceReject::InvalidCommandId,
                    );
                }
                StepResult::transitioned(
                    SurfaceState::Bound {
                        session_id: session_id.clone(),
                    },
                    vec![
                        SurfaceAction::PersistBinding {
                            session_id: session_id.clone(),
                        },
                        SurfaceAction::EmitBound { session_id },
                    ],
                )
            }
            (SurfaceState::Bound { session_id }, SurfaceEvent::Switch { to, command_id }) => {
                if to.trim().is_empty() || command_id.trim().is_empty() {
                    return StepResult::rejected(
                        state.clone(),
                        SurfaceReject::InvalidCommandId,
                    );
                }
                if session_id == &to {
                    // Switching to the already-bound session is a no-op reject.
                    return StepResult::rejected(
                        state.clone(),
                        SurfaceReject::InvalidTransition {
                            state: state_kind,
                            event: event_kind,
                        },
                    );
                }
                let from = session_id.to_string();
                let to = to.to_string();
                StepResult::transitioned(
                    SurfaceState::Switching {
                        from: from.clone(),
                        to: to.clone(),
                        command_id: command_id.clone(),
                    },
                    vec![SurfaceAction::RequestQuiesce {
                        from,
                        to,
                        command_id,
                    }],
                )
            }
            (
                SurfaceState::Switching {
                    from,
                    to,
                    command_id,
                },
                SurfaceEvent::SwitchCompleted { command_id: got },
            ) => {
                if got != *command_id {
                    return StepResult::rejected(
                        state.clone(),
                        SurfaceReject::StaleCommandId {
                            expected: command_id.clone(),
                            got,
                        },
                    );
                }
                StepResult::transitioned(
                    SurfaceState::Bound {
                        session_id: to.clone(),
                    },
                    vec![
                        SurfaceAction::PersistSwitched {
                            from: from.clone(),
                            to: to.clone(),
                            command_id: command_id.clone(),
                        },
                        SurfaceAction::EmitSwitched {
                            from: from.clone(),
                            to: to.clone(),
                            command_id: command_id.clone(),
                        },
                    ],
                )
            }
            (
                SurfaceState::Switching {
                    from,
                    command_id,
                    ..
                },
                SurfaceEvent::SwitchFailed {
                    command_id: got,
                    reason,
                },
            ) => {
                if got != *command_id {
                    return StepResult::rejected(
                        state.clone(),
                        SurfaceReject::StaleCommandId {
                            expected: command_id.clone(),
                            got,
                        },
                    );
                }
                StepResult::transitioned(
                    SurfaceState::Bound {
                        session_id: from.clone(),
                    },
                    vec![SurfaceAction::EmitSwitchFailed {
                        command_id: command_id.clone(),
                        reason,
                    }],
                )
            }
            _ => StepResult::rejected(
                state.clone(),
                SurfaceReject::InvalidTransition {
                    state: state_kind,
                    event: event_kind,
                },
            ),
        }
    }
}
