// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::panic::{AssertUnwindSafe, catch_unwind};

use gabby::core::{
    EdgeKind, JobAction, JobEvent, JobId, JobMachine, JobReject, JobState, StateMachine,
    StepResult, exhaustive_check,
};

fn queued(id: &str) -> JobState {
    JobState::Queued {
        job_id: JobId::from(id),
    }
}

fn running(id: &str, attempt: u64) -> JobState {
    JobState::Running {
        job_id: JobId::from(id),
        attempt,
    }
}

fn succeeded(id: &str) -> JobState {
    JobState::Succeeded {
        job_id: JobId::from(id),
    }
}

fn failed(id: &str, error: &str) -> JobState {
    JobState::Failed {
        job_id: JobId::from(id),
        error: error.to_string(),
    }
}

fn cancelled(id: &str, reason: &str) -> JobState {
    JobState::Cancelled {
        job_id: JobId::from(id),
        reason: reason.to_string(),
    }
}

fn start(id: &str, attempt: u64) -> JobEvent {
    JobEvent::Start {
        job_id: JobId::from(id),
        attempt,
    }
}

fn complete(id: &str, attempt: u64) -> JobEvent {
    JobEvent::Complete {
        job_id: JobId::from(id),
        attempt,
    }
}

fn fail(id: &str, attempt: u64, error: &str) -> JobEvent {
    JobEvent::Fail {
        job_id: JobId::from(id),
        attempt,
        error: error.to_string(),
    }
}

fn timeout(id: &str, attempt: u64) -> JobEvent {
    JobEvent::Timeout {
        job_id: JobId::from(id),
        attempt,
    }
}

fn cancel(id: &str, reason: &str) -> JobEvent {
    JobEvent::Cancel {
        job_id: JobId::from(id),
        reason: reason.to_string(),
    }
}

fn states() -> Vec<JobState> {
    vec![
        queued("a"),
        running("a", 1),
        succeeded("a"),
        failed("a", "boom"),
        cancelled("a", "user"),
    ]
}

fn events() -> Vec<JobEvent> {
    vec![
        start("a", 1),
        complete("a", 1),
        fail("a", 1, "boom"),
        timeout("a", 1),
        cancel("a", "user"),
        start("b", 1),
        complete("b", 1),
        complete("a", 2),
        fail("a", 2, "late"),
        timeout("a", 2),
    ]
}

fn transition(result: StepResult<JobState, JobAction, JobReject>) -> (JobState, Vec<JobAction>) {
    match result {
        StepResult::Transitioned(t) => (t.next, t.actions),
        StepResult::Rejected { reject, .. } => panic!("expected transition, got reject {reject:?}"),
    }
}

fn reject(result: StepResult<JobState, JobAction, JobReject>) -> JobReject {
    match result {
        StepResult::Rejected { reject, .. } => reject,
        StepResult::Transitioned(t) => panic!("expected reject, got transition to {:?}", t.next),
    }
}

#[test]
fn exhaustive_sweep_enforces_universal_invariants() {
    let machine = JobMachine;
    let states = states();
    let events = events();
    let report = exhaustive_check(&machine, &(), &states, &events);

    assert_eq!(report.state_count, 5);
    assert_eq!(report.event_count, 10);
    assert_eq!(
        report.transitioned + report.rejected,
        states.len() * events.len()
    );
    // Exhaustive edge counts: 2+4 transitions, 14 non-terminal rejects
    // (invalid transitions + stale job ids/attempts), and 3 terminal states ×
    // 10 events all rejected as terminal.
    assert_eq!(report.transitioned, 6);
    assert_eq!(report.rejected, 44);
    assert_eq!(report.terminal_rejections, 3 * events.len());
    assert_eq!(report.rejected - report.terminal_rejections, 14);

    for (si, state) in states.iter().enumerate() {
        for (ei, _) in events.iter().enumerate() {
            let edge = report.edge(si, ei);
            if matches!(state, JobState::Succeeded { .. } | JobState::Failed { .. } | JobState::Cancelled { .. }) {
                assert_eq!(edge, EdgeKind::Rejected { terminal: true });
            } else {
                assert!(matches!(edge, EdgeKind::Rejected { terminal: false } | EdgeKind::Transitioned { .. }));
            }
        }
    }
}

#[test]
fn queued_transitions_and_rejects() {
    let machine = JobMachine;

    let (next, actions) = transition(machine.step(&queued("a"), start("a", 7), &()));
    assert_eq!(next, running("a", 7));
    assert_eq!(
        actions,
        vec![JobAction::EmitStarted {
            job_id: JobId::from("a"),
            attempt: 7
        }]
    );

    let (next, actions) = transition(machine.step(&queued("a"), cancel("a", "cancelled by user"), &()));
    assert_eq!(next, cancelled("a", "cancelled by user"));
    assert_eq!(
        actions,
        vec![JobAction::EmitCancelled {
            job_id: JobId::from("a"),
            reason: "cancelled by user".to_string()
        }]
    );

    // Invalid transitions from Queued: completion/failure/timeout before start.
    assert_eq!(
        reject(machine.step(&queued("a"), complete("a", 1), &())),
        JobReject::InvalidTransition {
            state: "queued",
            event: "complete"
        }
    );
    assert_eq!(
        reject(machine.step(&queued("a"), fail("a", 1, "x"), &())),
        JobReject::InvalidTransition {
            state: "queued",
            event: "fail"
        }
    );
    assert_eq!(
        reject(machine.step(&queued("a"), timeout("a", 1), &())),
        JobReject::InvalidTransition {
            state: "queued",
            event: "timeout"
        }
    );

    // Stale job id rejected explicitly.
    assert_eq!(
        reject(machine.step(&queued("a"), start("b", 1), &())),
        JobReject::StaleJobId {
            expected: JobId::from("a"),
            got: JobId::from("b")
        }
    );
    assert_eq!(
        reject(machine.step(&queued("a"), cancel("b", "r"), &())),
        JobReject::StaleJobId {
            expected: JobId::from("a"),
            got: JobId::from("b")
        }
    );
}

#[test]
fn running_transitions_and_rejects() {
    let machine = JobMachine;

    let (next, actions) = transition(machine.step(&running("a", 1), complete("a", 1), &()));
    assert_eq!(next, succeeded("a"));
    assert_eq!(
        actions,
        vec![JobAction::EmitSucceeded {
            job_id: JobId::from("a")
        }]
    );

    let (next, actions) = transition(machine.step(&running("a", 1), fail("a", 1, "boom"), &()));
    assert_eq!(next, failed("a", "boom"));
    assert_eq!(
        actions,
        vec![JobAction::EmitFailed {
            job_id: JobId::from("a"),
            error: "boom".to_string()
        }]
    );

    let (next, actions) = transition(machine.step(&running("a", 1), timeout("a", 1), &()));
    assert_eq!(next, failed("a", gabby::core::job::JOB_TIMEOUT_ERROR));
    assert_eq!(
        actions,
        vec![JobAction::EmitFailed {
            job_id: JobId::from("a"),
            error: gabby::core::job::JOB_TIMEOUT_ERROR.to_string()
        }]
    );

    let (next, actions) = transition(machine.step(&running("a", 1), cancel("a", "stop"), &()));
    assert_eq!(next, cancelled("a", "stop"));
    assert_eq!(
        actions,
        vec![JobAction::EmitCancelled {
            job_id: JobId::from("a"),
            reason: "stop".to_string()
        }]
    );

    // Invalid transition: start while already running.
    assert_eq!(
        reject(machine.step(&running("a", 1), start("a", 2), &())),
        JobReject::InvalidTransition {
            state: "running",
            event: "start"
        }
    );

    // Stale job id and stale attempt/generation id rejections.
    assert_eq!(
        reject(machine.step(&running("a", 1), complete("b", 1), &())),
        JobReject::StaleJobId {
            expected: JobId::from("a"),
            got: JobId::from("b")
        }
    );
    assert_eq!(
        reject(machine.step(&running("a", 1), complete("a", 2), &())),
        JobReject::StaleAttempt {
            job_id: JobId::from("a"),
            expected: 1,
            got: 2
        }
    );
    assert_eq!(
        reject(machine.step(&running("a", 1), fail("a", 2, "late"), &())),
        JobReject::StaleAttempt {
            job_id: JobId::from("a"),
            expected: 1,
            got: 2
        }
    );
    assert_eq!(
        reject(machine.step(&running("a", 1), timeout("a", 2), &())),
        JobReject::StaleAttempt {
            job_id: JobId::from("a"),
            expected: 1,
            got: 2
        }
    );
}

#[test]
fn terminal_states_reject_every_event() {
    let machine = JobMachine;
    let terminals = [
        JobState::Succeeded {
            job_id: JobId::from("a"),
        },
        JobState::Failed {
            job_id: JobId::from("a"),
            error: "boom".to_string(),
        },
        JobState::Cancelled {
            job_id: JobId::from("a"),
            reason: "user".to_string(),
        },
    ];
    assert!(JobMachine::is_terminal(&JobState::Succeeded {
        job_id: JobId::from("a")
    }));
    assert!(JobMachine::is_terminal(&JobState::Failed {
        job_id: JobId::from("a"),
        error: String::new()
    }));
    assert!(JobMachine::is_terminal(&JobState::Cancelled {
        job_id: JobId::from("a"),
        reason: String::new()
    }));
    assert!(!JobMachine::is_terminal(&queued("a")));
    assert!(!JobMachine::is_terminal(&running("a", 1)));

    for state in &terminals {
        for event in events() {
            let event_kind = event.kind();
            let result = machine.step(state, event, &());
            assert_eq!(
                reject(result),
                JobReject::Terminal {
                    state: state.kind(),
                    event: event_kind
                }
            );
        }
    }
}

#[test]
fn state_and_event_helpers() {
    assert_eq!(queued("a").kind(), "queued");
    assert_eq!(running("a", 1).kind(), "running");
    assert_eq!(succeeded("a").kind(), "succeeded");
    assert_eq!(failed("a", "e").kind(), "failed");
    assert_eq!(cancelled("a", "r").kind(), "cancelled");
    assert_eq!(start("a", 1).job_id().as_str(), "a");
    assert_eq!(complete("a", 1).kind(), "complete");
    assert_eq!(fail("a", 1, "e").kind(), "fail");
    assert_eq!(timeout("a", 1).kind(), "timeout");
    assert_eq!(cancel("a", "r").kind(), "cancel");
    assert_eq!(JobId::from("a").to_string(), "a");
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TinyState {
    Working,
    Done,
}

#[derive(Debug, Clone)]
struct TinyEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
struct TinyReject;

struct BadTerminalMachine;

impl StateMachine for BadTerminalMachine {
    type State = TinyState;
    type Event = TinyEvent;
    type Action = ();
    type Env = ();
    type Reject = TinyReject;

    fn is_terminal(state: &Self::State) -> bool {
        matches!(state, TinyState::Done)
    }

    fn step(
        &self,
        _state: &Self::State,
        _event: Self::Event,
        _env: &Self::Env,
    ) -> StepResult<Self::State, Self::Action, Self::Reject> {
        // Violates the terminal-state invariant: transitions out of Done.
        StepResult::next(TinyState::Working)
    }
}

struct BadRejectMachine;

impl StateMachine for BadRejectMachine {
    type State = TinyState;
    type Event = TinyEvent;
    type Action = ();
    type Env = ();
    type Reject = TinyReject;

    fn step(
        &self,
        _state: &Self::State,
        _event: Self::Event,
        _env: &Self::Env,
    ) -> StepResult<Self::State, Self::Action, Self::Reject> {
        // Violates the reject invariant: changes state instead of leaving it.
        StepResult::rejected(TinyState::Done, TinyReject)
    }
}

#[test]
fn harness_catches_terminal_and_reject_invariant_violations() {
    let states = [TinyState::Working, TinyState::Done];
    let events = [TinyEvent];
    let bad_terminal = catch_unwind(AssertUnwindSafe(|| {
        let _ = exhaustive_check(&BadTerminalMachine, &(), &states, &events);
    }));
    assert!(bad_terminal.is_err(), "terminal violation must panic the harness");

    let bad_reject = catch_unwind(AssertUnwindSafe(|| {
        let _ = exhaustive_check(&BadRejectMachine, &(), &states, &events);
    }));
    assert!(bad_reject.is_err(), "state-changing reject must panic the harness");
}

#[test]
fn step_result_helpers() {
    let rejected: StepResult<JobState, JobAction, JobReject> =
        StepResult::rejected(queued("a"), JobReject::Terminal { state: "s", event: "e" });
    assert!(rejected.is_rejected());
    assert!(rejected.transition().is_none());
    assert!(rejected.reject().is_some());

    let transitioned: StepResult<JobState, JobAction, JobReject> =
        StepResult::transitioned(queued("b"), vec![]);
    assert!(!transitioned.is_rejected());
    assert!(transitioned.transition().is_some());
    assert!(transitioned.reject().is_none());

    let single = StepResult::<JobState, JobAction, JobReject>::next(queued("c"));
    assert_eq!(single.transition().unwrap().actions.len(), 0);
}
