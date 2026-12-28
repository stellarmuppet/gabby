// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use gabby::control::{ControlSignal, VoiceDirective};
use gabby::core::feedback::{
    CueChannels, FeedbackThrottle, builtin_earcons, builtin_feedback_cues, cue_supports_channels,
    find_cue, merge_catalog, validate_voice_directive,
};
use gabby::core::turn::{
    OutcomeError, ResponseOutcome, SessionMachine, SessionState, TurnEvent,
    TurnMachineEnv, TurnReject, validate_final_outcome,
};
use gabby::core::{EdgeKind, StateMachine, StepResult, exhaustive_check};

fn states() -> Vec<SessionState> {
    vec![
        SessionState::Idle,
        SessionState::Preparing { turn_id: "t1".into() },
        SessionState::Generating { turn_id: "t1".into(), step: 0 },
        SessionState::Generating { turn_id: "t1".into(), step: 3 },
        SessionState::ToolPending { turn_id: "t1".into(), step: 0, remaining: 2 },
        SessionState::ToolRunning {
            turn_id: "t1".into(),
            step: 0,
            remaining: 2,
            call_id: "c1".into(),
        },
        SessionState::Finalizing { turn_id: "t1".into() },
        SessionState::ExtendingContext { turn_id: "t1".into(), context_rev: 3 },
        SessionState::Cancelling { turn_id: "t1".into() },
        SessionState::BargeInRecording { barge_in_id: "b1".into() },
        SessionState::Compacting { kind: "cooperative".into(), turn_id: None },
        SessionState::RebuildingContext {
            reason: "cache miss".into(),
            turn_id: Some("t1".into()),
            context_rev: None,
        },
        SessionState::RebuildingContext {
            reason: "cache miss".into(),
            turn_id: Some("t1".into()),
            context_rev: Some(3),
        },
        SessionState::Failed {
            turn_id: Some("t1".into()),
            reason: "boom".into(),
        },
    ]
}

fn events() -> Vec<TurnEvent> {
    vec![
        TurnEvent::StartTurn { turn_id: "t1".into(), entry_id: "e1".into() },
        TurnEvent::StartTurn { turn_id: "t9".into(), entry_id: "e1".into() },
        TurnEvent::StartTurn { turn_id: "".into(), entry_id: "e1".into() },
        TurnEvent::Prepared { turn_id: "t1".into() },
        TurnEvent::Prepared { turn_id: "t9".into() },
        TurnEvent::ToolCalls { turn_id: "t1".into(), calls: 1 },
        TurnEvent::ToolCalls { turn_id: "t1".into(), calls: 0 },
        TurnEvent::ToolCalls { turn_id: "t9".into(), calls: 1 },
        TurnEvent::BeginToolCall { turn_id: "t1".into(), call_id: "c1".into() },
        TurnEvent::BeginToolCall { turn_id: "t1".into(), call_id: "".into() },
        TurnEvent::BeginToolCall { turn_id: "t9".into(), call_id: "c1".into() },
        TurnEvent::FinishToolCall { turn_id: "t1".into(), call_id: "c1".into() },
        TurnEvent::FinishToolCall { turn_id: "t1".into(), call_id: "c2".into() },
        TurnEvent::FinishToolCall { turn_id: "t9".into(), call_id: "c1".into() },
        TurnEvent::FinalOutcome { turn_id: "t1".into() },
        TurnEvent::FinalOutcome { turn_id: "t9".into() },
        TurnEvent::ContextCommitted { turn_id: "t1".into(), context_rev: 3 },
        TurnEvent::ContextCommitted { turn_id: "t1".into(), context_rev: 0 },
        TurnEvent::ContextCommitted { turn_id: "t9".into(), context_rev: 3 },
        TurnEvent::ContextExtended { turn_id: "t1".into() },
        TurnEvent::ContextExtended { turn_id: "t9".into() },
        TurnEvent::Cancel { turn_id: "t1".into() },
        TurnEvent::Cancel { turn_id: "t9".into() },
        TurnEvent::StartBargeIn { barge_in_id: "b1".into() },
        TurnEvent::StartBargeIn { barge_in_id: "".into() },
        TurnEvent::BargeInCommitted { barge_in_id: "b1".into(), context_rev: 3 },
        TurnEvent::BargeInCommitted { barge_in_id: "b1".into(), context_rev: 0 },
        TurnEvent::BargeInCommitted { barge_in_id: "b9".into(), context_rev: 3 },
        TurnEvent::StartCompaction { kind: "cooperative".into() },
        TurnEvent::StartCompaction { kind: "".into() },
        TurnEvent::CompactionCompleted,
        TurnEvent::CompactionFailed { reason: "summary failed".into() },
        TurnEvent::CompactionFailed { reason: "".into() },
        TurnEvent::NeedRebuild { reason: "restart".into() },
        TurnEvent::NeedRebuild { reason: "".into() },
        TurnEvent::Rebuilt,
        TurnEvent::Fail { turn_id: Some("t1".into()), reason: "boom".into() },
        TurnEvent::Fail { turn_id: Some("t9".into()), reason: "boom".into() },
        TurnEvent::Fail { turn_id: None, reason: "boom".into() },
        TurnEvent::Recover,
    ]
}

#[test]
fn session_machine_exhaustive_edge_sweep() {
    let env = TurnMachineEnv { max_tool_steps: 3 };
    let states = states();
    let events = events();
    let machine = SessionMachine;
    let report = exhaustive_check(&machine, &env, &states, &events);
    assert_eq!(report.state_count, states.len());
    assert_eq!(report.event_count, events.len());
    assert_eq!(report.transitioned + report.rejected, states.len() * events.len());
    assert_eq!(report.terminal_rejections, 0);

    // Idle accepts only valid StartTurn.
    let idle = 0usize;
    let start_t1 = events
        .iter()
        .position(|e| matches!(e, TurnEvent::StartTurn { turn_id, .. } if turn_id == "t1"))
        .unwrap();
    assert_eq!(
        report.edge(idle, start_t1),
        EdgeKind::Transitioned { actions: 1 }
    );
    for event in &events {
        let result = machine.step(&SessionState::Idle, event.clone(), &env);
        let should_transition = match event {
            TurnEvent::StartTurn { turn_id, .. } => !turn_id.trim().is_empty(),
            TurnEvent::StartBargeIn { barge_in_id } => !barge_in_id.trim().is_empty(),
            TurnEvent::StartCompaction { kind } => !kind.trim().is_empty(),
            _ => false,
        };
        assert_eq!(!result.is_rejected(), should_transition, "idle/{event:?}");
    }

    // Failed rejects everything except Recover.
    let failed_state = states
        .iter()
        .find(|s| matches!(s, SessionState::Failed { .. }))
        .unwrap();
    for event in &events {
        let result = machine.step(failed_state, event.clone(), &env);
        match event {
            TurnEvent::Recover => {
                assert_eq!(result.transition().unwrap().next.clone(), SessionState::Idle);
            }
            _ => assert!(result.is_rejected(), "failed/{event:?} must reject"),
        }
    }

    // RebuildingContext accepts only Rebuilt and valid Fail; all else rejects.
    for state in states
        .iter()
        .filter(|s| matches!(s, SessionState::RebuildingContext { .. }))
    {
        for event in &events {
            let result = machine.step(state, event.clone(), &env);
            match event {
                TurnEvent::Rebuilt => {
                    assert_eq!(result.transition().unwrap().next.clone(), SessionState::Idle);
                }
                TurnEvent::Fail { turn_id, reason } => {
                    if reason.trim().is_empty() {
                        assert!(
                            matches!(result.reject(), Some(TurnReject::InvalidArgument { .. })),
                            "empty fail reason must reject"
                        );
                    } else if turn_id.as_deref() == Some("t9") {
                        assert!(matches!(result.reject(), Some(TurnReject::StaleTurnId { .. })));
                    } else {
                        assert!(result.transition().is_some(), "fail allowed from rebuilding");
                    }
                }
                _ => assert!(result.is_rejected(), "{state:?}/{event:?} must reject"),
            }
        }
    }

    // Every active state rejects a mismatched turn id with StaleTurnId and
    // leaves the state unchanged.
    let active_states = states
        .iter()
        .filter(|s| s.is_active_turn() && s.turn_id().is_some())
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(active_states.len(), 9);
    for state in &active_states {
        let stale_events = [
            TurnEvent::Prepared { turn_id: "t9".into() },
            TurnEvent::ToolCalls { turn_id: "t9".into(), calls: 1 },
            TurnEvent::FinalOutcome { turn_id: "t9".into() },
            TurnEvent::ContextCommitted { turn_id: "t9".into(), context_rev: 1 },
            TurnEvent::ContextExtended { turn_id: "t9".into() },
            TurnEvent::Cancel { turn_id: "t9".into() },
            TurnEvent::Fail { turn_id: Some("t9".into()), reason: "x".into() },
        ];
        for event in stale_events {
            match machine.step(state, event.clone(), &env) {
                StepResult::Rejected { state: returned, reject } => {
                    assert_eq!(&returned, state);
                    assert!(matches!(reject, TurnReject::StaleTurnId { .. }), "{reject:?}");
                }
                other => panic!("{state:?}/{event:?} expected stale reject, got {other:?}"),
            }
        }
    }

    // Exact key transitions.
    let preparing = &states[1];
    let prepared = machine.step(
        preparing,
        TurnEvent::Prepared { turn_id: "t1".into() },
        &env,
    );
    assert_eq!(
        prepared.transition().unwrap().next.clone(),
        SessionState::Generating { turn_id: "t1".into(), step: 0 }
    );

    let generating = &states[2];
    let tool_pending = machine
        .step(
            generating,
            TurnEvent::ToolCalls { turn_id: "t1".into(), calls: 2 },
            &env,
        )
        .transition()
        .unwrap()
        .next.clone();
    assert_eq!(
        tool_pending,
        SessionState::ToolPending { turn_id: "t1".into(), step: 0, remaining: 2 }
    );
    // Step cap rejection at step 3 with cap 3.
    let capped = machine.step(
        &states[3],
        TurnEvent::ToolCalls { turn_id: "t1".into(), calls: 1 },
        &env,
    );
    assert!(matches!(
        capped.reject(),
        Some(TurnReject::StepCapExceeded { step: 3, max_tool_steps: 3 })
    ));
    // Zero calls invalid.
    assert!(matches!(
        machine
            .step(generating, TurnEvent::ToolCalls { turn_id: "t1".into(), calls: 0 }, &env)
            .reject(),
        Some(TurnReject::InvalidArgument { .. })
    ));

    // Tool batch of two: begin/finish decrements remaining then returns to
    // generating with an incremented step; mismatched call_id rejects.
    let running = machine
        .step(
            &tool_pending,
            TurnEvent::BeginToolCall { turn_id: "t1".into(), call_id: "c1".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next.clone();
    assert_eq!(
        running,
        SessionState::ToolRunning {
            turn_id: "t1".into(),
            step: 0,
            remaining: 2,
            call_id: "c1".into(),
        }
    );
    assert!(matches!(
        machine
            .step(
                &running,
                TurnEvent::FinishToolCall { turn_id: "t1".into(), call_id: "wrong".into() },
                &env,
            )
            .reject(),
        Some(TurnReject::ToolCallMismatch { .. })
    ));
    let pending2 = machine
        .step(
            &running,
            TurnEvent::FinishToolCall { turn_id: "t1".into(), call_id: "c1".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next.clone();
    assert_eq!(
        pending2,
        SessionState::ToolPending { turn_id: "t1".into(), step: 0, remaining: 1 }
    );
    let running2 = machine
        .step(
            &pending2,
            TurnEvent::BeginToolCall { turn_id: "t1".into(), call_id: "c2".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next.clone();
    let back = machine
        .step(
            &running2,
            TurnEvent::FinishToolCall { turn_id: "t1".into(), call_id: "c2".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next.clone();
    assert_eq!(
        back,
        SessionState::Generating { turn_id: "t1".into(), step: 1 }
    );

    // Finalizing -> ExtendingContext -> Idle lifecycle.
    let finalizing = machine
        .step(generating, TurnEvent::FinalOutcome { turn_id: "t1".into() }, &env)
        .transition()
        .unwrap()
        .next.clone();
    assert_eq!(finalizing, SessionState::Finalizing { turn_id: "t1".into() });
    let committing = machine.step(
        &finalizing,
        TurnEvent::ContextCommitted { turn_id: "t1".into(), context_rev: 0 },
        &env,
    );
    assert!(matches!(
        committing.reject(),
        Some(TurnReject::InvalidArgument { .. })
    ));
    let extending = machine
        .step(
            &finalizing,
            TurnEvent::ContextCommitted { turn_id: "t1".into(), context_rev: 3 },
            &env,
        )
        .transition()
        .unwrap()
        .next.clone();
    assert_eq!(
        extending,
        SessionState::ExtendingContext { turn_id: "t1".into(), context_rev: 3 }
    );
    let idle_again = machine
        .step(
            &extending,
            TurnEvent::ContextExtended { turn_id: "t1".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next.clone();
    assert_eq!(idle_again, SessionState::Idle);

    // NeedRebuild from every pre-commit/extension active phase preserves
    // turn/context correlation.
    let rebuildable_states: Vec<SessionState> = active_states
        .iter()
        .filter(|s| {
            matches!(
                s,
                SessionState::Preparing { .. }
                    | SessionState::Generating { .. }
                    | SessionState::ToolPending { .. }
                    | SessionState::ToolRunning { .. }
                    | SessionState::Finalizing { .. }
                    | SessionState::ExtendingContext { .. }
            )
        })
        .cloned()
        .collect();
    assert_eq!(rebuildable_states.len(), 7);
    for state in &rebuildable_states {
        let next = machine
            .step(state, TurnEvent::NeedRebuild { reason: "restart".into() }, &env)
            .transition()
            .unwrap()
            .next.clone();
        match next {
            SessionState::RebuildingContext { reason, turn_id, context_rev } => {
                assert_eq!(reason, "restart");
                assert_eq!(turn_id.as_deref(), Some("t1"));
                if matches!(state, SessionState::ExtendingContext { .. }) {
                    assert_eq!(context_rev, Some(3));
                } else {
                    assert_eq!(context_rev, None);
                }
            }
            other => panic!("expected RebuildingContext, got {other:?}"),
        }
    }

    // Cooperative cancel transitions from cancellable phases only.
    let cancelling = machine
        .step(generating, TurnEvent::Cancel { turn_id: "t1".into() }, &env)
        .transition()
        .unwrap()
        .next
        .clone();
    assert_eq!(cancelling, SessionState::Cancelling { turn_id: "t1".into() });
    for state in [
        SessionState::Finalizing { turn_id: "t1".into() },
        SessionState::ExtendingContext { turn_id: "t1".into(), context_rev: 3 },
        SessionState::Compacting { kind: "cooperative".into(), turn_id: None },
        SessionState::RebuildingContext { reason: "r".into(), turn_id: Some("t1".into()), context_rev: None },
    ] {
        let reject = machine
            .step(&state, TurnEvent::Cancel { turn_id: "t1".into() }, &env)
            .reject()
            .cloned();
        assert!(
            matches!(reject, Some(TurnReject::NotCancellable { .. })),
            "{state:?} cancel reject: {reject:?}"
        );
    }
    assert!(matches!(
        machine
            .step(
                &SessionState::BargeInRecording { barge_in_id: "b1".into() },
                TurnEvent::Cancel { turn_id: "b1".into() },
                &env,
            )
            .reject(),
        Some(TurnReject::NotCancellable { phase: "barge_in" })
    ));
    // Cancelling rejects further phase events; Fail -> Recover returns Idle.
    assert!(machine
        .step(
            &cancelling,
            TurnEvent::Prepared { turn_id: "t1".into() },
            &env,
        )
        .is_rejected());
    let cancelled_failed = machine
        .step(
            &cancelling,
            TurnEvent::Fail { turn_id: Some("t1".into()), reason: "cancelled".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next
        .clone();
    assert!(matches!(cancelled_failed, SessionState::Failed { .. }));
    assert_eq!(
        machine
            .step(&cancelled_failed, TurnEvent::Recover, &env)
            .transition()
            .unwrap()
            .next,
        SessionState::Idle
    );

    // Barge-in half-turn record -> extension -> idle.
    let rec = machine
        .step(
            &SessionState::Idle,
            TurnEvent::StartBargeIn { barge_in_id: "b1".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next
        .clone();
    assert_eq!(rec, SessionState::BargeInRecording { barge_in_id: "b1".into() });
    let ext = machine
        .step(
            &rec,
            TurnEvent::BargeInCommitted { barge_in_id: "b1".into(), context_rev: 2 },
            &env,
        )
        .transition()
        .unwrap()
        .next
        .clone();
    assert_eq!(
        ext,
        SessionState::ExtendingContext { turn_id: "b1".into(), context_rev: 2 }
    );
    assert_eq!(
        machine
            .step(&ext, TurnEvent::ContextExtended { turn_id: "b1".into() }, &env)
            .transition()
            .unwrap()
            .next,
        SessionState::Idle
    );

    // Compaction seam: cooperative stop-the-world state accepts only its own
    // completion/failure events and rejects cancel/barge-in/turn events.
    let compacting = machine
        .step(
            &SessionState::Idle,
            TurnEvent::StartCompaction { kind: "cooperative".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next
        .clone();
    assert_eq!(
        compacting,
        SessionState::Compacting { kind: "cooperative".into(), turn_id: None }
    );
    assert!(matches!(
        machine
            .step(&compacting, TurnEvent::Cancel { turn_id: "t1".into() }, &env)
            .reject(),
        Some(TurnReject::NotCancellable { phase: "compacting" })
    ));
    assert!(machine
        .step(&compacting, TurnEvent::StartBargeIn { barge_in_id: "b1".into() }, &env)
        .is_rejected());
    assert!(machine
        .step(&compacting, TurnEvent::StartTurn { turn_id: "t1".into(), entry_id: "e1".into() }, &env)
        .is_rejected());
    assert_eq!(
        machine
            .step(&compacting, TurnEvent::CompactionCompleted, &env)
            .transition()
            .unwrap()
            .next,
        SessionState::Idle
    );
    let failed = machine
        .step(
            &compacting,
            TurnEvent::CompactionFailed { reason: "bad summary".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next
        .clone();
    assert!(matches!(failed, SessionState::Failed { .. }));

    // Forced compaction from Preparing keeps turn correlation and returns to
    // Preparing on completion; failure goes to Failed{turn_id}.
    let preparing_state = SessionState::Preparing { turn_id: "t1".into() };
    let forced = machine
        .step(
            &preparing_state,
            TurnEvent::StartCompaction { kind: "forced".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next
        .clone();
    assert_eq!(
        forced,
        SessionState::Compacting {
            kind: "forced".into(),
            turn_id: Some("t1".into())
        }
    );
    assert!(matches!(
        machine
            .step(&forced, TurnEvent::Cancel { turn_id: "t1".into() }, &env)
            .reject(),
        Some(TurnReject::NotCancellable { phase: "compacting" })
    ));
    assert_eq!(
        machine
            .step(&forced, TurnEvent::CompactionCompleted, &env)
            .transition()
            .unwrap()
            .next,
        SessionState::Preparing { turn_id: "t1".into() }
    );
    let forced_failed = machine
        .step(
            &forced,
            TurnEvent::CompactionFailed { reason: "summary failed".into() },
            &env,
        )
        .transition()
        .unwrap()
        .next
        .clone();
    assert_eq!(
        forced_failed,
        SessionState::Failed {
            turn_id: Some("t1".into()),
            reason: "summary failed".into()
        }
    );

    // Budget edges against 256K defaults: 209,715 soft / 235,929 hard and
    // output headroom 32,768.
    let limits = gabby::core::BudgetLimits {
        max_tokens: 262_144,
        soft_threshold_tokens: 209_715,
        hard_threshold_tokens: 235_929,
        output_headroom_tokens: 32_768,
    };
    let at = |input| gabby::core::evaluate_budget(input, None, &limits);
    assert!(!at(209_714).soft_exceeded);
    assert!(at(209_715).soft_exceeded);
    assert!(!at(209_715).hard_exceeded);
    assert_eq!(at(235_928).hard_reason, Some(gabby::core::HardBudgetReason::OutputHeadroom));
    assert!(at(235_928).hard_exceeded); // 235928 + 32768 > 262144
    assert!(!at(229_376).hard_exceeded); // exactly max_tokens with headroom
    assert_eq!(
        at(229_377).hard_reason,
        Some(gabby::core::HardBudgetReason::OutputHeadroom)
    );
    assert_eq!(
        at(235_929).hard_reason,
        Some(gabby::core::HardBudgetReason::HardThreshold)
    );
    assert_eq!(at(0).effective_hard_tokens, 229_376);
    assert!(at(0).output_budget == 32_768);
    // Requested per-request output budget overrides headroom reservation.
    let requested = gabby::core::evaluate_budget(229_377, Some(1_000), &limits);
    assert!(!requested.hard_exceeded);
    assert_eq!(requested.output_budget, 1_000);
    let tight_limits = gabby::core::BudgetLimits {
        max_tokens: 1_000,
        soft_threshold_tokens: 800,
        hard_threshold_tokens: 950,
        output_headroom_tokens: 100,
    };
    assert!(gabby::core::evaluate_budget(850, None, &tight_limits).soft_exceeded);
    assert!(!gabby::core::evaluate_budget(850, None, &tight_limits).hard_exceeded);
    assert!(gabby::core::evaluate_budget(901, None, &tight_limits).hard_exceeded); // +100 > 1000
    assert!(!gabby::core::evaluate_budget(900, None, &tight_limits).hard_exceeded); // exactly 1000
    assert_eq!(
        gabby::core::evaluate_budget(950, None, &tight_limits).hard_reason,
        Some(gabby::core::HardBudgetReason::HardThreshold)
    );

    // Implemented via harness ensures total transitions/rejections.
    assert!(report.rejected > 0 && report.transitioned > 0);
}

#[test]
fn outcome_validation_accepts_valid_controls_and_fails_closed() {
    let catalog = merge_catalog(vec![]);
    let earcons = builtin_earcons();

    // Plain speak.
    let outcome = validate_final_outcome("  Hello world  ", &[], &catalog, &earcons).unwrap();
    assert_eq!(
        outcome,
        ResponseOutcome::speak("Hello world", false)
    );

    // Speak with controls.
    let signals = vec![
        ControlSignal::Voice(VoiceDirective {
            id: Some("v2".into()),
            instructions: Some("warm".into()),
            speed: Some(1.1),
            seed: Some(7),
        }),
        ControlSignal::Feedback { id: "thinking".into(), channels: Some(gabby::control::FeedbackChannelSelection::Displayed) },
        ControlSignal::Earcon { id: "ack".into() },
        ControlSignal::CloseAudio,
    ];
    let outcome = validate_final_outcome("Hi", &signals, &catalog, &earcons).unwrap();
    assert_eq!(outcome.speech_text(), Some("Hi"));
    assert!(outcome.close_audio);
    assert_eq!(outcome.voice.as_ref().unwrap().id.as_deref(), Some("v2"));
    assert_eq!(outcome.earcons, vec!["ack".to_string()]);
    assert_eq!(outcome.feedback.len(), 1);
    assert_eq!(outcome.feedback[0].cue_id, "thinking");
    assert_eq!(outcome.feedback[0].channels, CueChannels::Displayed);
    assert_eq!(
        outcome.feedback[0].display_text.as_deref(),
        Some("Still thinking")
    );

    // Silence alone and with non-text controls.
    let outcome =
        validate_final_outcome("  \n", &[ControlSignal::SilentResponse], &catalog, &earcons).unwrap();
    assert!(outcome.is_silence());
    assert!(!outcome.close_audio);
    let outcome = validate_final_outcome(
        "",
        &[
            ControlSignal::SilentResponse,
            ControlSignal::CloseAudio,
            ControlSignal::Earcon { id: "done".into() },
            ControlSignal::Feedback { id: "one-moment".into(), channels: None },
        ],
        &catalog,
        &earcons,
    )
    .unwrap();
    assert!(outcome.is_silence());
    assert!(outcome.close_audio);
    assert_eq!(outcome.feedback[0].channels, CueChannels::Both);

    // Fail-closed cases.
    assert_eq!(
        validate_final_outcome("text", &[ControlSignal::SilentResponse], &catalog, &earcons),
        Err(OutcomeError::SilentWithText)
    );
    assert_eq!(
        validate_final_outcome("  ", &[], &catalog, &earcons),
        Err(OutcomeError::EmptyResponse)
    );
    assert_eq!(
        validate_final_outcome("", &[ControlSignal::ContextAck], &catalog, &earcons),
        Err(OutcomeError::UnexpectedContextAck)
    );
    assert_eq!(
        validate_final_outcome(
            "x",
            &[ControlSignal::Feedback { id: "nope".into(), channels: None }],
            &catalog,
            &earcons
        ),
        Err(OutcomeError::UnknownFeedbackCue { cue_id: "nope".into() })
    );
    assert_eq!(
        validate_final_outcome(
            "x",
            &[ControlSignal::Earcon { id: "nope".into() }],
            &catalog,
            &earcons
        ),
        Err(OutcomeError::UnknownEarcon { id: "nope".into() })
    );
    // A displayed-only cue requested as spoken fails closed.
    let partial = merge_catalog(vec![gabby::core::FeedbackCueDef {
        cue_id: "display-only".into(),
        spoken_text: None,
        display_text: Some("Just text".into()),
        channels: CueChannels::Displayed,
        earcon_id: None,
        voice: None,
        builtin: false,
    }]);
    assert!(matches!(
        validate_final_outcome(
            "x",
            &[ControlSignal::Feedback {
                id: "display-only".into(),
                channels: Some(gabby::control::FeedbackChannelSelection::Spoken),
            }],
            &partial,
            &earcons
        ),
        Err(OutcomeError::UnsupportedFeedbackChannel { .. })
    ));
    // Multiple voice directives rejected; duplicate silence rejected.
    let voice = ControlSignal::Voice(VoiceDirective {
        id: Some("v".into()),
        instructions: None,
        speed: None,
        seed: None,
    });
    assert_eq!(
        validate_final_outcome("x", &[voice.clone(), voice], &catalog, &earcons),
        Err(OutcomeError::MultipleVoiceDirectives)
    );
    assert!(matches!(
        validate_final_outcome(
            "",
            &[ControlSignal::SilentResponse, ControlSignal::SilentResponse],
            &catalog,
            &earcons
        ),
        Err(OutcomeError::InvalidFeedback(_))
    ));
}

#[test]
fn feedback_catalog_and_throttle_are_pure_and_rate_limited() {
    let builtins = builtin_feedback_cues();
    assert!(find_cue(&builtins, "thinking").is_some());
    assert!(find_cue(&builtins, "checking-heard").is_some());
    assert!(find_cue(&builtins, "working").is_some());
    assert!(find_cue(&builtins, "one-moment").is_some());
    assert!(find_cue(&builtins, "missing").is_none());

    let merged = merge_catalog(vec![
        gabby::core::FeedbackCueDef {
            cue_id: "thinking".into(),
            spoken_text: Some("Custom thinking".into()),
            display_text: Some("Custom thinking".into()),
            channels: CueChannels::Both,
            earcon_id: None,
            voice: None,
            builtin: false,
        },
        gabby::core::FeedbackCueDef {
            cue_id: "custom".into(),
            spoken_text: Some("Custom".into()),
            display_text: None,
            channels: CueChannels::Spoken,
            earcon_id: None,
            voice: None,
            builtin: false,
        },
    ]);
    assert_eq!(
        find_cue(&merged, "thinking").unwrap().spoken_text.as_deref(),
        Some("Custom thinking")
    );
    assert_eq!(find_cue(&merged, "custom").unwrap().channels, CueChannels::Spoken);
    let thinking = find_cue(&builtins, "thinking").unwrap().clone();
    assert!(cue_supports_channels(&thinking, CueChannels::Both));
    assert!(cue_supports_channels(&thinking, CueChannels::Spoken));
    let spoken_only = find_cue(&merged, "custom").unwrap().clone();
    assert!(cue_supports_channels(&spoken_only, CueChannels::Spoken));
    assert!(!cue_supports_channels(&spoken_only, CueChannels::Both));
    assert!(!cue_supports_channels(&spoken_only, CueChannels::Displayed));

    let earcon_only = gabby::core::FeedbackCueDef {
        cue_id: "ping".into(),
        spoken_text: None,
        display_text: None,
        channels: CueChannels::Both,
        earcon_id: Some("ack".into()),
        voice: None,
        builtin: false,
    };
    assert!(cue_supports_channels(&earcon_only, CueChannels::Both));
    assert!(builtin_earcons().iter().any(|e| e.id == "ack"));

    let mut throttle = FeedbackThrottle::new(100);
    assert!(throttle.allow(0));
    assert!(!throttle.allow(99));
    assert!(throttle.allow(100));
    assert!(!throttle.allow(150));
    assert!(throttle.allow(250));
    throttle.reset();
    assert!(throttle.allow(251));
    let zero = FeedbackThrottle::new(0);
    let mut zero = zero;
    assert!(zero.allow(5));
    assert!(zero.allow(5));

    assert!(validate_voice_directive(&VoiceDirective {
        id: Some("v".into()),
        instructions: Some("calm".into()),
        speed: Some(1.0),
        seed: Some(1),
    })
    .is_ok());
    assert!(validate_voice_directive(&VoiceDirective {
        id: None,
        instructions: None,
        speed: Some(9.0),
        seed: None,
    })
    .is_err());
    assert!(validate_voice_directive(&VoiceDirective {
        id: None,
        instructions: None,
        speed: None,
        seed: None,
    })
    .is_err());
}
