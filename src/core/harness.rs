// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Exhaustive transition-edge test harness for [`StateMachine`]s.

use std::fmt::Debug;

use crate::core::state_machine::{StateMachine, StepResult};

/// Kind of outcome observed for one state × event edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeKind {
    Transitioned { actions: usize },
    Rejected { terminal: bool },
}

/// Report of an exhaustive state × event sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExhaustiveReport {
    pub state_count: usize,
    pub event_count: usize,
    pub transitioned: usize,
    pub rejected: usize,
    pub terminal_rejections: usize,
    pub edges: Vec<EdgeKind>,
}

impl ExhaustiveReport {
    /// Outcome for `states[state_idx]` × `events[event_idx]`.
    pub fn edge(&self, state_idx: usize, event_idx: usize) -> EdgeKind {
        assert!(state_idx < self.state_count, "state index out of range");
        assert!(event_idx < self.event_count, "event index out of range");
        self.edges[state_idx * self.event_count + event_idx]
    }
}

/// Run `machine.step` for every state × event pair and enforce the universal
/// state-machine invariants:
///
/// - every pair returns a result without panicking (totality);
/// - terminal states reject every event ([`StateMachine::is_terminal`]);
/// - rejects return the unchanged input state;
/// - transitions from a non-terminal state may produce any next state/actions.
///
/// Machine-specific expectations (specific next states, actions, reject
/// reasons) are asserted in tests by inspecting `machine.step` results and the
/// returned report's edge kinds.
pub fn exhaustive_check<M>(
    machine: &M,
    env: &M::Env,
    states: &[M::State],
    events: &[M::Event],
) -> ExhaustiveReport
where
    M: StateMachine,
    M::State: Clone + PartialEq + Debug,
    M::Event: Clone + Debug,
    M::Action: Debug,
    M::Reject: Debug,
{
    let mut edges = Vec::with_capacity(states.len() * events.len());
    let mut transitioned = 0usize;
    let mut rejected = 0usize;
    let mut terminal_rejections = 0usize;

    for state in states {
        let terminal = M::is_terminal(state);
        for event in events {
            let result = machine.step(state, event.clone(), env);
            match &result {
                StepResult::Transitioned(transition) => {
                    assert!(
                        !terminal,
                        "terminal state {state:?} must reject event {event:?}, got transition to {:?} with actions {:?}",
                        transition.next, transition.actions
                    );
                    transitioned += 1;
                    edges.push(EdgeKind::Transitioned {
                        actions: transition.actions.len(),
                    });
                }
                StepResult::Rejected {
                    state: rejected_state,
                    reject,
                } => {
                    assert_eq!(
                        rejected_state, state,
                        "reject for state {state:?} / event {event:?} must leave state unchanged, got {rejected_state:?} ({reject:?})"
                    );
                    rejected += 1;
                    if terminal {
                        terminal_rejections += 1;
                    }
                    edges.push(EdgeKind::Rejected { terminal });
                }
            }
        }
    }

    ExhaustiveReport {
        state_count: states.len(),
        event_count: events.len(),
        transitioned,
        rejected,
        terminal_rejections,
        edges,
    }
}
