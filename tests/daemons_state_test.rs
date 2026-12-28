// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use gabby::core::{
    CaptureAction, CaptureEvent, CaptureMachine, CaptureReject, CaptureState, EdgeKind,
    StateMachine, StepResult, SurfaceAction, SurfaceBindingMachine, SurfaceEvent, SurfaceReject,
    SurfaceState, exhaustive_check,
};
use gabby::daemons::{encode_wav_pcm16, parse_wav_pcm16, WavError};

fn surface_states() -> Vec<SurfaceState> {
    vec![
        SurfaceState::Unbound,
        SurfaceState::Bound {
            session_id: "s1".to_string(),
        },
        SurfaceState::Switching {
            from: "s1".to_string(),
            to: "s2".to_string(),
            command_id: "c1".to_string(),
        },
    ]
}

fn surface_events() -> Vec<SurfaceEvent> {
    vec![
        SurfaceEvent::Bind { session_id: "s1".to_string() },
        SurfaceEvent::Bind { session_id: "s2".to_string() },
        SurfaceEvent::Switch { to: "s2".to_string(), command_id: "c1".to_string() },
        SurfaceEvent::Switch { to: "s2".to_string(), command_id: "c2".to_string() },
        SurfaceEvent::SwitchCompleted { command_id: "c1".to_string() },
        SurfaceEvent::SwitchCompleted { command_id: "c2".to_string() },
        SurfaceEvent::SwitchFailed { command_id: "c1".to_string(), reason: "quiesce failed".to_string() },
        SurfaceEvent::SwitchFailed { command_id: "c2".to_string(), reason: "stale".to_string() },
    ]
}

#[test]
fn surface_machine_exhaustive_sweep() {
    let machine = SurfaceBindingMachine;
    let states = surface_states();
    let events = surface_events();
    let report = exhaustive_check(&machine, &(), &states, &events);
    assert_eq!(report.state_count, 3);
    assert_eq!(report.event_count, 8);
    assert_eq!(report.transitioned, 6);
    assert_eq!(report.rejected, 18);
    assert_eq!(report.terminal_rejections, 0);
    // Row counts: Unbound 2 transitions/6 rejects; Bound 2/6; Switching 2/6.
    for (row, expected_t, expected_r) in [(0usize, 2usize, 6usize), (1, 2, 6), (2, 2, 6)] {
        let mut t = 0;
        let mut r = 0;
        for col in 0..report.event_count {
            match report.edge(row, col) {
                EdgeKind::Transitioned { .. } => t += 1,
                EdgeKind::Rejected { terminal } => {
                    assert!(!terminal);
                    r += 1;
                }
            }
        }
        assert_eq!((t, r), (expected_t, expected_r), "row {row}");
    }
}

#[test]
fn surface_machine_edges_and_stale_commands() {
    let machine = SurfaceBindingMachine;
    let unbound = SurfaceState::Unbound;
    // Bind -> Bound with persist + emit actions.
    match machine.step(
        &unbound,
        SurfaceEvent::Bind {
            session_id: "s1".to_string(),
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(
                t.next,
                SurfaceState::Bound {
                    session_id: "s1".to_string()
                }
            );
            assert_eq!(
                t.actions,
                vec![
                    SurfaceAction::PersistBinding {
                        session_id: "s1".to_string()
                    },
                    SurfaceAction::EmitBound {
                        session_id: "s1".to_string()
                    }
                ]
            );
        }
        other => panic!("expected transition, got {other:?}"),
    }
    // Invalid events from Unbound.
    for event in [
        SurfaceEvent::Switch { to: "s2".to_string(), command_id: "c1".to_string() },
        SurfaceEvent::SwitchCompleted { command_id: "c1".to_string() },
        SurfaceEvent::SwitchFailed { command_id: "c1".to_string(), reason: "x".to_string() },
    ] {
        match machine.step(&unbound, event, &()) {
            StepResult::Rejected { state, reject } => {
                assert_eq!(state, unbound);
                assert!(matches!(reject, SurfaceReject::InvalidTransition { .. }));
            }
            other => panic!("expected reject, got {other:?}"),
        }
    }
    let bound = SurfaceState::Bound {
        session_id: "s1".to_string(),
    };
    // Bind while already bound -> invalid; switch to same session -> invalid.
    assert!(matches!(
        machine.step(
            &bound,
            SurfaceEvent::Bind {
                session_id: "s2".to_string()
            },
            &()
        ),
        StepResult::Rejected {
            state,
            reject: SurfaceReject::InvalidTransition { .. }
        } if state == bound
    ));
    assert!(matches!(
        machine.step(
            &bound,
            SurfaceEvent::Switch {
                to: "s1".to_string(),
                command_id: "c1".to_string()
            },
            &()
        ),
        StepResult::Rejected {
            reject: SurfaceReject::InvalidTransition { .. },
            ..
        }
    ));
    // Switch -> Switching with quiesce action.
    let switching = match machine.step(
        &bound,
        SurfaceEvent::Switch {
            to: "s2".to_string(),
            command_id: "c1".to_string(),
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(
                t.actions,
                vec![SurfaceAction::RequestQuiesce {
                    from: "s1".to_string(),
                    to: "s2".to_string(),
                    command_id: "c1".to_string()
                }]
            );
            t.next
        }
        other => panic!("expected transition, got {other:?}"),
    };
    // Stale completion/failure command ids rejected without state change.
    for event in [
        SurfaceEvent::SwitchCompleted {
            command_id: "c2".to_string(),
        },
        SurfaceEvent::SwitchFailed {
            command_id: "c2".to_string(),
            reason: "late".to_string(),
        },
    ] {
        match machine.step(&switching, event, &()) {
            StepResult::Rejected {
                state,
                reject: SurfaceReject::StaleCommandId { expected, got },
            } => {
                assert_eq!(state, switching);
                assert_eq!(expected, "c1");
                assert_eq!(got, "c2");
            }
            other => panic!("expected stale command reject, got {other:?}"),
        }
    }
    // Completion transitions to Bound{to}.
    match machine.step(
        &switching,
        SurfaceEvent::SwitchCompleted {
            command_id: "c1".to_string(),
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(
                t.next,
                SurfaceState::Bound {
                    session_id: "s2".to_string()
                }
            );
            assert!(t.actions.iter().any(|a| matches!(a, SurfaceAction::PersistSwitched { .. })));
            assert!(t.actions.iter().any(|a| matches!(a, SurfaceAction::EmitSwitched { .. })));
        }
        other => panic!("expected transition, got {other:?}"),
    }
    // Failure transitions back to Bound{from} (no half-bound state).
    match machine.step(
        &switching,
        SurfaceEvent::SwitchFailed {
            command_id: "c1".to_string(),
            reason: "failed".to_string(),
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(t.next, bound);
            assert_eq!(
                t.actions,
                vec![SurfaceAction::EmitSwitchFailed {
                    command_id: "c1".to_string(),
                    reason: "failed".to_string()
                }]
            );
        }
        other => panic!("expected transition, got {other:?}"),
    }
    // Empty ids/command ids rejected.
    assert!(matches!(
        machine.step(
            &unbound,
            SurfaceEvent::Bind {
                session_id: " ".to_string()
            },
            &()
        ),
        StepResult::Rejected {
            reject: SurfaceReject::InvalidCommandId,
            ..
        }
    ));
    assert!(matches!(
        machine.step(
            &bound,
            SurfaceEvent::Switch {
                to: "s2".to_string(),
                command_id: "".to_string()
            },
            &()
        ),
        StepResult::Rejected {
            reject: SurfaceReject::InvalidCommandId,
            ..
        }
    ));
}

fn capture_states() -> Vec<CaptureState> {
    vec![
        CaptureState::Idle,
        CaptureState::Capturing {
            utterance_id: "a".to_string(),
            session_id: "s1".to_string(),
            surface_id: "surf".to_string(),
            bytes: 8,
        },
        CaptureState::Finalizing {
            utterance_id: "a".to_string(),
            session_id: "s1".to_string(),
            surface_id: "surf".to_string(),
        },
    ]
}

fn capture_events() -> Vec<CaptureEvent> {
    vec![
        CaptureEvent::Begin {
            utterance_id: "b".to_string(),
            session_id: "s1".to_string(),
            surface_id: "surf".to_string(),
        },
        CaptureEvent::Append {
            utterance_id: "a".to_string(),
            bytes: 4,
        },
        CaptureEvent::Append {
            utterance_id: "b".to_string(),
            bytes: 4,
        },
        CaptureEvent::Append {
            utterance_id: "a".to_string(),
            bytes: 0,
        },
        CaptureEvent::Commit {
            utterance_id: "a".to_string(),
        },
        CaptureEvent::Commit {
            utterance_id: "b".to_string(),
        },
        CaptureEvent::Finalized {
            utterance_id: "a".to_string(),
        },
        CaptureEvent::Finalized {
            utterance_id: "b".to_string(),
        },
        CaptureEvent::FinalizeFailed {
            utterance_id: "a".to_string(),
            error: "disk".to_string(),
        },
        CaptureEvent::FinalizeFailed {
            utterance_id: "b".to_string(),
            error: "disk".to_string(),
        },
        CaptureEvent::Abort {
            utterance_id: "a".to_string(),
            reason: "user".to_string(),
        },
        CaptureEvent::Abort {
            utterance_id: "b".to_string(),
            reason: "user".to_string(),
        },
        CaptureEvent::Timeout {
            utterance_id: "a".to_string(),
        },
        CaptureEvent::Timeout {
            utterance_id: "b".to_string(),
        },
        CaptureEvent::Disconnect {
            utterance_id: "a".to_string(),
        },
        CaptureEvent::Disconnect {
            utterance_id: "b".to_string(),
        },
    ]
}

#[test]
fn capture_machine_exhaustive_sweep() {
    let machine = CaptureMachine;
    let states = capture_states();
    let events = capture_events();
    let report = exhaustive_check(&machine, &(), &states, &events);
    assert_eq!(report.state_count, 3);
    assert_eq!(report.event_count, 16);
    assert_eq!(report.transitioned, 11);
    assert_eq!(report.rejected, 37);
    assert_eq!(report.terminal_rejections, 0);
    for (row, expected_t, expected_r) in [(0usize, 1usize, 15usize), (1, 5, 11), (2, 5, 11)] {
        let mut t = 0;
        let mut r = 0;
        for col in 0..report.event_count {
            match report.edge(row, col) {
                EdgeKind::Transitioned { .. } => t += 1,
                EdgeKind::Rejected { terminal } => {
                    assert!(!terminal);
                    r += 1;
                }
            }
        }
        assert_eq!((t, r), (expected_t, expected_r), "row {row}");
    }
}

#[test]
fn capture_machine_happy_path_actions() {
    let machine = CaptureMachine;
    // Idle + Begin.
    let capturing = match machine.step(
        &CaptureState::Idle,
        CaptureEvent::Begin {
            utterance_id: "a".to_string(),
            session_id: "s1".to_string(),
            surface_id: "surf".to_string(),
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(
                t.next,
                CaptureState::Capturing {
                    utterance_id: "a".to_string(),
                    session_id: "s1".to_string(),
                    surface_id: "surf".to_string(),
                    bytes: 0
                }
            );
            assert!(t.actions.iter().any(|a| matches!(a, CaptureAction::CreateDraft { .. })));
            assert!(t.actions.iter().any(|a| matches!(a, CaptureAction::OpenTempFile { .. })));
            assert!(t.actions.iter().any(|a| matches!(
                a,
                CaptureAction::EmitEvent {
                    event: "capture.started",
                    ..
                }
            )));
            t.next
        }
        other => panic!("expected transition, got {other:?}"),
    };
    // Empty commit rejected.
    assert_eq!(
        match machine.step(
            &capturing,
            CaptureEvent::Commit {
                utterance_id: "a".to_string()
            },
            &()
        ) {
            StepResult::Rejected { reject, .. } => reject,
            other => panic!("expected reject, got {other:?}"),
        },
        CaptureReject::EmptyCapture {
            utterance_id: "a".to_string()
        }
    );
    // Zero-length append rejected.
    assert_eq!(
        match machine.step(
            &capturing,
            CaptureEvent::Append {
                utterance_id: "a".to_string(),
                bytes: 0
            },
            &()
        ) {
            StepResult::Rejected { reject, .. } => reject,
            other => panic!("expected reject, got {other:?}"),
        },
        CaptureReject::ZeroLengthAppend {
            utterance_id: "a".to_string()
        }
    );
    // Append accumulates bytes.
    let capturing = match machine.step(
        &capturing,
        CaptureEvent::Append {
            utterance_id: "a".to_string(),
            bytes: 8,
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(
                t.next,
                CaptureState::Capturing {
                    utterance_id: "a".to_string(),
                    session_id: "s1".to_string(),
                    surface_id: "surf".to_string(),
                    bytes: 8
                }
            );
            assert_eq!(
                t.actions,
                vec![CaptureAction::AppendChunk {
                    utterance_id: "a".to_string(),
                    bytes: 8
                }]
            );
            t.next
        }
        other => panic!("expected transition, got {other:?}"),
    };
    // Commit -> Finalizing with FinalizeArtifact action.
    let finalizing = match machine.step(
        &capturing,
        CaptureEvent::Commit {
            utterance_id: "a".to_string(),
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(
                t.next,
                CaptureState::Finalizing {
                    utterance_id: "a".to_string(),
                    session_id: "s1".to_string(),
                    surface_id: "surf".to_string()
                }
            );
            assert_eq!(
                t.actions,
                vec![CaptureAction::FinalizeArtifact {
                    utterance_id: "a".to_string()
                }]
            );
            t.next
        }
        other => panic!("expected transition, got {other:?}"),
    };
    // Finalized -> Idle cleanup + event.
    match machine.step(
        &finalizing,
        CaptureEvent::Finalized {
            utterance_id: "a".to_string(),
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(t.next, CaptureState::Idle);
            assert!(t.actions.iter().any(|a| matches!(a, CaptureAction::CleanupTemp { .. })));
            assert!(t.actions.iter().any(|a| matches!(
                a,
                CaptureAction::EmitEvent {
                    event: "capture.finalized",
                    ..
                }
            )));
        }
        other => panic!("expected transition, got {other:?}"),
    }
}

#[test]
fn capture_machine_abort_timeout_disconnect_and_failure_paths() {
    let machine = CaptureMachine;
    let capturing = CaptureState::Capturing {
        utterance_id: "u".to_string(),
        session_id: "s".to_string(),
        surface_id: "surf".to_string(),
        bytes: 4,
    };
    for (event, expected_event) in [
        (
            CaptureEvent::Abort {
                utterance_id: "u".to_string(),
                reason: "user".to_string(),
            },
            "capture.aborted",
        ),
        (
            CaptureEvent::Timeout {
                utterance_id: "u".to_string(),
            },
            "capture.timeout",
        ),
        (
            CaptureEvent::Disconnect {
                utterance_id: "u".to_string(),
            },
            "capture.disconnected",
        ),
    ] {
        match machine.step(&capturing, event, &()) {
            StepResult::Transitioned(t) => {
                assert_eq!(t.next, CaptureState::Idle);
                assert!(t.actions.iter().any(|a| matches!(a, CaptureAction::CleanupTemp { .. })));
                assert!(t.actions.iter().any(|a| matches!(a, CaptureAction::PersistAborted { .. })));
                assert!(t.actions.iter().any(|a| matches!(
                    a,
                    CaptureAction::EmitEvent { event, .. } if *event == expected_event
                )));
            }
            other => panic!("expected transition, got {other:?}"),
        }
    }
    // Finalize failure returns to Idle with cleanup + failed event.
    let finalizing = CaptureState::Finalizing {
        utterance_id: "u".to_string(),
        session_id: "s".to_string(),
        surface_id: "surf".to_string(),
    };
    match machine.step(
        &finalizing,
        CaptureEvent::FinalizeFailed {
            utterance_id: "u".to_string(),
            error: "disk full".to_string(),
        },
        &(),
    ) {
        StepResult::Transitioned(t) => {
            assert_eq!(t.next, CaptureState::Idle);
            assert!(t
                .actions
                .iter()
                .any(|a| matches!(a, CaptureAction::PersistFailed { error, .. } if error == "disk full")));
            assert!(t.actions.iter().any(|a| matches!(
                a,
                CaptureAction::EmitEvent {
                    event: "capture.failed",
                    ..
                }
            )));
        }
        other => panic!("expected transition, got {other:?}"),
    }
    // Abort from Finalizing allowed (explicit record/event, cleanup).
    assert!(matches!(
        machine.step(
            &finalizing,
            CaptureEvent::Abort {
                utterance_id: "u".to_string(),
                reason: "user".to_string()
            },
            &()
        ),
        StepResult::Transitioned(t) if t.next == CaptureState::Idle
    ));
    // Stale ids rejected in Capturing and Finalizing.
    assert_eq!(
        match machine.step(
            &capturing,
            CaptureEvent::Append {
                utterance_id: "other".to_string(),
                bytes: 1
            },
            &()
        ) {
            StepResult::Rejected { reject, .. } => reject,
            other => panic!("expected reject, got {other:?}"),
        },
        CaptureReject::StaleUtteranceId {
            expected: "u".to_string(),
            got: "other".to_string()
        }
    );
    assert!(matches!(
        machine.step(
            &finalizing,
            CaptureEvent::Finalized {
                utterance_id: "other".to_string()
            },
            &()
        ),
        StepResult::Rejected {
            reject: CaptureReject::StaleUtteranceId { .. },
            ..
        }
    ));
    // Begin while busy -> AlreadyCapturing.
    assert_eq!(
        match machine.step(
            &capturing,
            CaptureEvent::Begin {
                utterance_id: "v".to_string(),
                session_id: "s".to_string(),
                surface_id: "surf".to_string()
            },
            &()
        ) {
            StepResult::Rejected { reject, .. } => reject,
            other => panic!("expected reject, got {other:?}"),
        },
        CaptureReject::AlreadyCapturing {
            current: "u".to_string()
        }
    );
    // Invalid begin inputs.
    assert!(matches!(
        machine.step(
            &CaptureState::Idle,
            CaptureEvent::Begin {
                utterance_id: "".to_string(),
                session_id: "s".to_string(),
                surface_id: "surf".to_string()
            },
            &()
        ),
        StepResult::Rejected {
            reject: CaptureReject::InvalidInput(_),
            ..
        }
    ));
    // Append overflow rejected.
    let maxed = CaptureState::Capturing {
        utterance_id: "u".to_string(),
        session_id: "s".to_string(),
        surface_id: "surf".to_string(),
        bytes: u64::MAX,
    };
    assert_eq!(
        match machine.step(
            &maxed,
            CaptureEvent::Append {
                utterance_id: "u".to_string(),
                bytes: 1
            },
            &()
        ) {
            StepResult::Rejected { reject, .. } => reject,
            other => panic!("expected reject, got {other:?}"),
        },
        CaptureReject::Overflow {
            utterance_id: "u".to_string()
        }
    );
}

#[test]
fn wav_encode_and_parse_roundtrip() {
    let pcm = vec![0u8, 0, 1, 0, 2, 0, 3, 0];
    let wav = encode_wav_pcm16(16000, 1, &pcm).unwrap();
    assert_eq!(&wav[0..4], b"RIFF");
    assert_eq!(&wav[8..12], b"WAVE");
    let info = parse_wav_pcm16(&wav).unwrap();
    assert_eq!(info.sample_rate, 16000);
    assert_eq!(info.channels, 1);
    assert_eq!(info.bits_per_sample, 16);
    assert_eq!(info.pcm_bytes, pcm.len());
    assert_eq!(info.duration_ms, 0); // 4 frames at 16 kHz = 0.25 ms
    // Stereo 24 kHz 4800 frames = 100 ms.
    let stereo_pcm = vec![0u8; 2400 * 2 * 2];
    let wav2 = encode_wav_pcm16(24000, 2, &stereo_pcm).unwrap();
    let info2 = parse_wav_pcm16(&wav2).unwrap();
    assert_eq!(info2.sample_rate, 24000);
    assert_eq!(info2.channels, 2);
    assert_eq!(info2.duration_ms, 100);
    // Odd byte count / invalid geometry reject.
    assert!(matches!(encode_wav_pcm16(16000, 1, &[1, 2, 3]), Err(WavError::Invalid(_))));
    assert!(encode_wav_pcm16(0, 1, &[]).is_err());
    assert!(encode_wav_pcm16(16000, 0, &[]).is_err());
    // Truncated / non-WAV / unsupported bits reject explicitly.
    assert!(parse_wav_pcm16(b"not a wav").is_err());
    assert!(parse_wav_pcm16(&wav[..wav.len() - 2]).is_err());
    let mut bad_bits = wav.clone();
    bad_bits[34] = 8; // bits per sample low byte
    assert!(matches!(parse_wav_pcm16(&bad_bits), Err(WavError::Unsupported(_))));
}
