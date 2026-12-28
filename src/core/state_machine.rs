// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Pure state-machine trait and transition types.
//!
//! A machine defines explicit `State`, `Event`, `Action`, `Env`, and `Reject`
//! types and implements [`StateMachine::step`]. Transitions always name a next
//! state and typed side-effect actions; invalid events are explicit typed
//! rejects that leave the state unchanged.

/// A pure transition: the next state plus typed side-effect actions to be
/// executed by the owning task actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transition<S, A> {
    pub next: S,
    pub actions: Vec<A>,
}

impl<S, A> Transition<S, A> {
    pub fn new(next: S, actions: Vec<A>) -> Self {
        Self { next, actions }
    }

    pub fn next(next: S) -> Self {
        Self {
            next,
            actions: Vec::new(),
        }
    }
}

/// Result of stepping a machine.
///
/// `Rejected` carries the unchanged state and a typed reject reason; no
/// actions are produced for rejects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepResult<S, A, R> {
    Transitioned(Transition<S, A>),
    Rejected { state: S, reject: R },
}

impl<S, A, R> StepResult<S, A, R> {
    pub fn transitioned(next: S, actions: Vec<A>) -> Self {
        StepResult::Transitioned(Transition { next, actions })
    }

    pub fn next(next: S) -> Self {
        StepResult::Transitioned(Transition {
            next,
            actions: Vec::new(),
        })
    }

    pub fn rejected(state: S, reject: R) -> Self {
        StepResult::Rejected { state, reject }
    }

    pub fn is_rejected(&self) -> bool {
        matches!(self, StepResult::Rejected { .. })
    }

    pub fn transition(&self) -> Option<&Transition<S, A>> {
        match self {
            StepResult::Transitioned(transition) => Some(transition),
            StepResult::Rejected { .. } => None,
        }
    }

    pub fn reject(&self) -> Option<&R> {
        match self {
            StepResult::Transitioned(_) => None,
            StepResult::Rejected { reject, .. } => Some(reject),
        }
    }
}

/// Pure state machine transition function.
///
/// Implementations must:
/// - be total over all `State` × `Event` pairs (no panics, explicit typed
///   rejects for invalid pairs);
/// - reject every event in a terminal state (the harness enforces this);
/// - leave the state unchanged (`Rejected { state, .. }` returns a clone of the
///   input state) on reject;
/// - never hide IO/callbacks: side effects are returned as typed `Action`s.
pub trait StateMachine {
    type State;
    type Event;
    type Action;
    type Env;
    type Reject;

    fn step(
        &self,
        state: &Self::State,
        event: Self::Event,
        env: &Self::Env,
    ) -> StepResult<Self::State, Self::Action, Self::Reject>;

    /// Whether a state is terminal (no outgoing transitions; every event must
    /// be rejected).
    fn is_terminal(_state: &Self::State) -> bool
    where
        Self: Sized,
    {
        false
    }
}
