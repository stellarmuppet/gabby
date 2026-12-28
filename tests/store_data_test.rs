// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::os::unix::fs::PermissionsExt;

use gabby::config::GabbyPaths;
use gabby::protocol::records::{AssistantHistory, HistoryRecord};
use gabby::store::{
    CommitContextRequest, ContextRevisionKind, CreateSessionRequest, EnqueueRequest,
    FeedbackChannels, FeedbackCueInput, NewTranscriptRevision, NewUtterance, PersonaStore,
    QueueState, StoreError, TranscriptRevisionKind, TurnOrigin, TurnStatus, UtteranceStatus,
    create_persona,
};
use tempfile::TempDir;

fn setup() -> (TempDir, GabbyPaths, PersonaStore) {
    let tmp = TempDir::new().unwrap();
    let paths = GabbyPaths::new(tmp.path().join("home"));
    paths.ensure_layout().unwrap();
    let store = create_persona(&paths, "alice", Some("Alice"), serde_json::json!({})).unwrap();
    store
        .create_session(CreateSessionRequest::new("s1", "S1"))
        .unwrap();
    (tmp, paths, store)
}

fn make_utterance(store: &PersonaStore, utterance_id: &str, session_id: &str) {
    let mut req = NewUtterance::new(utterance_id, session_id);
    req.duration_ms = Some(1200);
    req.sample_rate = Some(16000);
    req.channels = Some(1);
    store.create_utterance(req).unwrap();
}

#[test]
fn audio_artifacts_and_utterances_roundtrip() {
    let (_tmp, _paths, store) = setup();
    let audio_bytes = b"RIFF-fake-wav-bytes";
    let stored = store.store_audio_artifact("utt-1", "wav", audio_bytes).unwrap();
    assert_eq!(stored.path, "artifacts/audio/utt-1.wav");
    assert_eq!(stored.media_type, "audio/wav");
    assert_eq!(stored.sha256, gabby::store::sha256_hex(audio_bytes));
    assert_eq!(stored.bytes, audio_bytes.len() as u64);
    let audio_path = store.resolve_path(&stored.path);
    assert_eq!(std::fs::read(&audio_path).unwrap(), audio_bytes);
    assert_eq!(
        std::fs::metadata(&audio_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let artifact = store.get_artifact(&stored.artifact_id).unwrap();
    assert_eq!(artifact.kind, "audio");
    assert_eq!(artifact.sha256, stored.sha256);
    assert_eq!(store.list_artifacts(Some("audio")).unwrap().len(), 1);
    assert_eq!(store.list_artifacts(None).unwrap().len(), 1);
    assert!(store.list_artifacts(Some("image")).unwrap().is_empty());
    assert!(matches!(
        store.get_artifact("missing"),
        Err(StoreError::NotFound(_))
    ));

    let mut req = NewUtterance::new("utt-1", "s1");
    req.duration_ms = Some(1200);
    req.sample_rate = Some(16000);
    req.channels = Some(1);
    req.audio_path = Some(stored.path.clone());
    req.audio_sha256 = Some(stored.sha256.clone());
    req.audio_bytes = Some(stored.bytes);
    let utterance = store.create_utterance(req).unwrap();
    assert_eq!(utterance.status, UtteranceStatus::Captured);
    assert_eq!(utterance.audio_path.as_deref(), Some(stored.path.as_str()));
    assert_eq!(utterance.duration_ms, Some(1200));
    assert!(utterance.finalized_at.is_some());
    assert_eq!(utterance.selected_revision_id, None);
    assert_eq!(store.get_utterance("utt-1").unwrap(), utterance);
    assert_eq!(store.list_utterances("s1").unwrap().len(), 1);
    let events = store.read_session_events("s1").unwrap();
    assert_eq!(events.last().unwrap().event_type, "utterance.captured");
    assert_eq!(events.last().unwrap().data["utterance_id"], "utt-1");

    assert!(matches!(
        store.create_utterance(NewUtterance::new("utt-1", "s1")),
        Err(StoreError::AlreadyExists(_))
    ));
    assert!(matches!(
        store.create_utterance(NewUtterance::new("utt-x", "missing")),
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.store_audio_artifact("utt-2", "../wav", b"x"),
        Err(StoreError::InvalidInput(_))
    ));
    assert!(matches!(
        store.store_audio_artifact("bad/id", "wav", b"x"),
        Err(StoreError::InvalidId { .. })
    ));

    // Draft utterance has no finalized_at and logs utterance.draft.
    let mut draft = NewUtterance::new("utt-d", "s1");
    draft.status = Some(UtteranceStatus::Draft);
    let draft = store.create_utterance(draft).unwrap();
    assert_eq!(draft.status, UtteranceStatus::Draft);
    assert!(draft.finalized_at.is_none());
    let events = store.read_session_events("s1").unwrap();
    assert_eq!(events.last().unwrap().event_type, "utterance.draft");
}

#[test]
fn transcript_revisions_are_immutable_and_selectable() {
    let (_tmp, _paths, store) = setup();
    make_utterance(&store, "utt-1", "s1");

    let quick = store
        .add_transcript_revision(NewTranscriptRevision {
            utterance_id: "utt-1".to_string(),
            kind: TranscriptRevisionKind::QuickAsr,
            text: "hello word".to_string(),
            source_model: Some("quick-asr".to_string()),
            source_ref: Some("req-1".to_string()),
            metadata: serde_json::json!({"timings_ms": 120})
                .as_object()
                .unwrap()
                .clone(),
        })
        .unwrap();
    assert_eq!(quick.kind, TranscriptRevisionKind::QuickAsr);
    assert_eq!(quick.text, "hello word");
    let utterance = store.get_utterance("utt-1").unwrap();
    assert_eq!(utterance.quick_asr_revision_id.as_deref(), Some(quick.revision_id.as_str()));
    assert_eq!(utterance.selected_revision_id.as_deref(), Some(quick.revision_id.as_str()));
    assert_eq!(utterance.status, UtteranceStatus::Ready);
    let events = store.read_session_events("s1").unwrap();
    let last = events.last().unwrap();
    assert_eq!(last.event_type, "transcript.revised");
    assert_eq!(last.data["selected"], true);

    let quality = store
        .add_transcript_revision(NewTranscriptRevision {
            utterance_id: "utt-1".to_string(),
            kind: TranscriptRevisionKind::QualityAsr,
            text: "hello world".to_string(),
            source_model: Some("quality-asr".to_string()),
            source_ref: None,
            metadata: Default::default(),
        })
        .unwrap();
    // Adding a later revision does not replace the selected one automatically.
    let utterance = store.get_utterance("utt-1").unwrap();
    assert_eq!(utterance.selected_revision_id.as_deref(), Some(quick.revision_id.as_str()));
    assert_eq!(utterance.quick_asr_revision_id.as_deref(), Some(quick.revision_id.as_str()));

    let correction = store
        .add_transcript_revision(NewTranscriptRevision {
            utterance_id: "utt-1".to_string(),
            kind: TranscriptRevisionKind::AgentCorrection,
            text: "Hello, world!".to_string(),
            source_model: None,
            source_ref: Some(quick.revision_id.clone()),
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(store.list_transcript_revisions("utt-1").unwrap().len(), 3);
    assert_eq!(store.get_transcript_revision(&correction.revision_id).unwrap(), correction);

    // Selecting a revision updates the pointer; not yet in committed history.
    let selected = store
        .select_transcript_revision("utt-1", &quality.revision_id)
        .unwrap();
    assert!(!selected.context_dirty);
    assert_eq!(selected.revision.text, "hello world");
    assert_eq!(
        store.get_utterance("utt-1").unwrap().selected_revision_id.as_deref(),
        Some(quality.revision_id.as_str())
    );

    // Once the utterance is in committed history, re-selection marks context dirty.
    store
        .commit_context_rev(CommitContextRequest {
            session_id: "s1".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![HistoryRecord::turn(
                "t1",
                "hello world",
                Some("utt-1".to_string()),
                AssistantHistory::Speak {
                    text: "Hi!".to_string(),
                    close_audio: false,
                },
                Default::default(),
            )],
            token_count: Some(30),
            loom_checkpoint: None,
            metadata: Default::default(),
        })
        .unwrap();
    let selected = store
        .select_transcript_revision("utt-1", &quick.revision_id)
        .unwrap();
    assert!(selected.context_dirty);
    let events = store.read_session_events("s1").unwrap();
    let last = events.last().unwrap();
    assert_eq!(last.event_type, "transcript.revised");
    assert_eq!(last.data["context_dirty"], true);

    // Selecting a revision from another utterance is rejected.
    make_utterance(&store, "utt-2", "s1");
    assert!(matches!(
        store.select_transcript_revision("utt-2", &quick.revision_id),
        Err(StoreError::InvalidInput(_))
    ));

    // Revision immutability is enforced at the database layer too.
    let conn = rusqlite::Connection::open(store.db_path()).unwrap();
    let err = conn
        .execute(
            "UPDATE transcript_revisions SET text = 'tampered' WHERE revision_id = ?1",
            rusqlite::params![quick.revision_id],
        )
        .unwrap_err();
    assert!(err.to_string().contains("immutable"), "unexpected error: {err}");
    let err = conn
        .execute(
            "DELETE FROM transcript_revisions WHERE revision_id = ?1",
            rusqlite::params![quick.revision_id],
        )
        .unwrap_err();
    assert!(err.to_string().contains("immutable"), "unexpected error: {err}");
}

#[test]
fn utterance_status_updates_and_missing_revision_errors() {
    let (_tmp, _paths, store) = setup();
    make_utterance(&store, "utt-1", "s1");
    let updated = store
        .set_utterance_status("utt-1", UtteranceStatus::Transcribing)
        .unwrap();
    assert_eq!(updated.status, UtteranceStatus::Transcribing);
    assert!(matches!(
        store.add_transcript_revision(NewTranscriptRevision {
            utterance_id: "missing".to_string(),
            kind: TranscriptRevisionKind::QuickAsr,
            text: "x".to_string(),
            source_model: None,
            source_ref: None,
            metadata: Default::default(),
        }),
        Err(StoreError::NotFound(_))
    ));
}

#[test]
fn durable_queue_enqueue_activate_cancel_coalesce() {
    let (_tmp, _paths, store) = setup();
    for uid in ["u1", "u2", "u3", "u4"] {
        make_utterance(&store, uid, "s1");
    }

    let mut r1 = EnqueueRequest::new("s1", "u1", "utterance");
    r1.cancel_group = Some("g1".to_string());
    let e1 = store.enqueue_utterance(r1).unwrap();
    assert_eq!(e1.state, QueueState::Queued);
    assert_eq!(e1.position, 1);
    assert_eq!(e1.cancel_group.as_deref(), Some("g1"));

    let mut r2 = EnqueueRequest::new("s1", "u2", "utterance");
    r2.cancel_group = Some("g1".to_string());
    r2.coalesce_group = Some("cg".to_string());
    let e2 = store.enqueue_utterance(r2).unwrap();
    assert_eq!(e2.position, 2);

    let mut r3 = EnqueueRequest::new("s1", "u3", "utterance");
    r3.coalesce_group = Some("cg".to_string());
    let e3 = store.enqueue_utterance(r3).unwrap();
    assert_eq!(e3.position, 3);

    let mut r4 = EnqueueRequest::new("s1", "u4", "utterance");
    r4.cancel_group = Some("g2".to_string());
    let e4 = store.enqueue_utterance(r4).unwrap();
    assert_eq!(e4.position, 4);

    let queue = store.list_queue("s1").unwrap();
    assert_eq!(
        queue.iter().map(|e| e.utterance_id.as_str()).collect::<Vec<_>>(),
        vec!["u1", "u2", "u3", "u4"]
    );

    // Cross-session utterance queueing is rejected.
    store
        .create_session(CreateSessionRequest::new("s2", "S2"))
        .unwrap();
    assert!(matches!(
        store.enqueue_utterance(EnqueueRequest::new("s2", "u1", "utterance")),
        Err(StoreError::InvalidInput(_))
    ));

    // Activate next -> u1 active, dequeued event.
    let active = store.activate_next_queued("s1").unwrap().unwrap();
    assert_eq!(active.entry_id, e1.entry_id);
    assert_eq!(active.state, QueueState::Active);
    assert_eq!(store.get_queue_entry(&e1.entry_id).unwrap().state, QueueState::Active);
    let events = store.read_session_events("s1").unwrap();
    assert_eq!(events.last().unwrap().event_type, "utterance.dequeued");

    // Complete active entry -> done; completing/cancelling again fails.
    let done = store.complete_queue_entry(&e1.entry_id).unwrap();
    assert_eq!(done.state, QueueState::Done);
    assert!(matches!(
        store.complete_queue_entry(&e1.entry_id),
        Err(StoreError::InvalidState(_))
    ));
    assert!(matches!(
        store.cancel_queue_entry(&e1.entry_id, None),
        Err(StoreError::InvalidState(_))
    ));

    // Cancel a queued group as a unit: only queued entries in group cancelled.
    let cancelled = store
        .cancel_queue_group("s1", "g1", Some("user cancelled"))
        .unwrap();
    assert_eq!(cancelled.len(), 1);
    assert_eq!(cancelled[0].entry_id, e2.entry_id);
    assert_eq!(cancelled[0].state, QueueState::Cancelled);
    assert_eq!(cancelled[0].metadata["cancel_reason"], "user cancelled");
    assert_eq!(store.get_queue_entry(&e2.entry_id).unwrap().state, QueueState::Cancelled);

    // Coalesce group cg: keeps earliest queued (e3), marks later queued coalesced.
    // (e2 was already cancelled, so only e3 remains queued in cg -> nothing to coalesce.)
    let coalesced = store.coalesce_queue_group("s1", "cg", None).unwrap();
    assert!(coalesced.is_empty());

    // Add another queued entry in cg; coalesce marks later one coalesced into earlier.
    make_utterance(&store, "u5", "s1");
    let mut r5 = EnqueueRequest::new("s1", "u5", "utterance");
    r5.coalesce_group = Some("cg".to_string());
    let e5 = store.enqueue_utterance(r5).unwrap();
    assert_eq!(e5.position, 5);
    let coalesced = store.coalesce_queue_group("s1", "cg", Some("merge")).unwrap();
    assert_eq!(coalesced.len(), 1);
    assert_eq!(coalesced[0].entry_id, e5.entry_id);
    assert_eq!(coalesced[0].state, QueueState::Coalesced);
    assert_eq!(coalesced[0].metadata["coalesced_into"], e3.entry_id);
    // e3 stays queued and becomes next active.
    let next = store.activate_next_queued("s1").unwrap().unwrap();
    assert_eq!(next.entry_id, e3.entry_id);

    // Cancel a single queued entry.
    let cancelled4 = store
        .cancel_queue_entry(&e4.entry_id, Some("no longer needed"))
        .unwrap();
    assert_eq!(cancelled4.state, QueueState::Cancelled);
    assert!(matches!(
        store.cancel_queue_entry(&e4.entry_id, None),
        Err(StoreError::InvalidState(_))
    ));

    // No queued entries left (e3 active, e4/e5/e2 terminal, e1 done).
    assert!(store.activate_next_queued("s1").unwrap().is_none());

    let events = store.read_session_events("s1").unwrap();
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    for expected in [
        "utterance.queued",
        "utterance.dequeued",
        "utterance.completed",
        "utterance.cancelled",
        "utterance.coalesced",
    ] {
        assert!(types.contains(&expected), "missing {expected}: {types:?}");
    }
}

#[test]
fn turn_records_lifecycle() {
    let (_tmp, _paths, store) = setup();
    make_utterance(&store, "u1", "s1");
    let turn = store
        .start_turn("s1", "t1", TurnOrigin::Utterance, Some("u1"), Default::default())
        .unwrap();
    assert_eq!(turn.status, TurnStatus::Running);
    assert!(turn.ended_at.is_none());
    assert_eq!(turn.utterance_id.as_deref(), Some("u1"));
    let events = store.read_session_events("s1").unwrap();
    assert_eq!(events.last().unwrap().event_type, "turn.started");

    let completed = store
        .finish_turn(
            "t1",
            TurnStatus::Completed,
            Some("response-1"),
            serde_json::json!({"close_audio": false})
                .as_object()
                .unwrap()
                .clone(),
        )
        .unwrap();
    assert_eq!(completed.status, TurnStatus::Completed);
    assert!(completed.ended_at.is_some());
    assert_eq!(completed.final_response_rev.as_deref(), Some("response-1"));
    assert_eq!(completed.metadata["close_audio"], false);
    let events = store.read_session_events("s1").unwrap();
    assert_eq!(events.last().unwrap().event_type, "turn.completed");

    assert!(matches!(
        store.finish_turn("t1", TurnStatus::Failed, None, Default::default()),
        Err(StoreError::InvalidState(_))
    ));
    assert!(matches!(
        store.finish_turn("missing", TurnStatus::Failed, None, Default::default()),
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.start_turn("s1", "t2", TurnOrigin::Compaction, None, Default::default())
            .and_then(|_| store.finish_turn("t2", TurnStatus::Running, None, Default::default())),
        Err(StoreError::InvalidInput(_))
    ));
    assert!(matches!(
        store.start_turn("missing", "t3", TurnOrigin::Heartbeat, None, Default::default()),
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(store.list_turn_records("s1").unwrap().len(), 2);
}

#[test]
fn crash_restart_recovery_marks_incomplete_state_explicitly() {
    let (_tmp, paths, store) = setup();
    make_utterance(&store, "u1", "s1");
    // Canonical committed history that must survive restart.
    store
        .commit_context_rev(CommitContextRequest {
            session_id: "s1".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![HistoryRecord::turn(
                "t0",
                "old",
                None,
                AssistantHistory::Speak {
                    text: "ok".to_string(),
                    close_audio: false,
                },
                Default::default(),
            )],
            token_count: Some(5),
            loom_checkpoint: Some("cp".to_string()),
            metadata: Default::default(),
        })
        .unwrap();

    // Incomplete crash state: running turn, transcribing utterance, active queue.
    store
        .start_turn("s1", "t-run", TurnOrigin::Utterance, Some("u1"), Default::default())
        .unwrap();
    store
        .set_utterance_status("u1", UtteranceStatus::Transcribing)
        .unwrap();
    let entry = store.enqueue_utterance(EnqueueRequest::new("s1", "u1", "utterance")).unwrap();
    store.activate_next_queued("s1").unwrap().unwrap();
    assert_eq!(store.get_queue_entry(&entry.entry_id).unwrap().state, QueueState::Active);
    drop(store);

    let store = PersonaStore::open_required(&paths.persona_dir("alice")).unwrap();
    let report = store.recovery_report();
    assert_eq!(report.interrupted_turns, vec!["t-run".to_string()]);
    assert_eq!(report.interrupted_utterances, vec!["u1".to_string()]);
    assert_eq!(report.requeued_entries, vec![entry.entry_id.clone()]);

    let turn = store.get_turn_record("t-run").unwrap();
    assert_eq!(turn.status, TurnStatus::Interrupted);
    assert!(turn.ended_at.is_some());
    assert_eq!(turn.metadata["recovered"], "interrupted");

    let utterance = store.get_utterance("u1").unwrap();
    assert_eq!(utterance.status, UtteranceStatus::Interrupted);

    let queue_entry = store.get_queue_entry(&entry.entry_id).unwrap();
    assert_eq!(queue_entry.state, QueueState::Queued);
    assert_eq!(queue_entry.metadata["recovered"], "requeued");

    // History and context pointer preserved.
    assert_eq!(store.get_session("s1").unwrap().context_rev, 1);
    assert_eq!(store.read_history("s1").unwrap().len(), 1);

    // Recovery events appended.
    let events = store.read_session_events("s1").unwrap();
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert!(types.contains(&"turn.interrupted"));
    assert!(types.contains(&"utterance.interrupted"));
    assert!(types.contains(&"utterance.requeued"));

    // Idempotent on second restart.
    drop(store);
    let store2 = PersonaStore::open_required(&paths.persona_dir("alice")).unwrap();
    assert_eq!(store2.recovery_report(), &Default::default());
    let events2 = store2.read_session_events("s1").unwrap();
    assert_eq!(events2.len(), events.len());
}

#[test]
fn tool_state_and_feedback_catalog_roundtrip() {
    let (_tmp, _paths, store) = setup();

    store
        .set_tool_state("search", "cursor", &serde_json::json!({"page": 2}))
        .unwrap();
    store
        .set_tool_state("search", "cursor", &serde_json::json!({"page": 3}))
        .unwrap();
    store
        .set_tool_state("search", "history", &serde_json::json!([1, 2]))
        .unwrap();
    assert_eq!(
        store.get_tool_state("search", "cursor").unwrap(),
        Some(serde_json::json!({"page": 3}))
    );
    assert_eq!(store.get_tool_state("search", "missing").unwrap(), None);
    let all = store.list_tool_state("search").unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].0, "cursor");
    assert_eq!(all[1].0, "history");
    assert!(store.delete_tool_state("search", "cursor").unwrap());
    assert!(!store.delete_tool_state("search", "cursor").unwrap());
    assert!(matches!(
        store.set_tool_state("", "k", &serde_json::json!(1)),
        Err(StoreError::InvalidInput(_))
    ));

    let cue = store
        .set_feedback_cue(FeedbackCueInput {
            cue_id: "thinking".to_string(),
            spoken_text: Some("Still thinking".to_string()),
            display_text: Some("Still thinking…".to_string()),
            channels: FeedbackChannels::Both,
            voice: Some(serde_json::json!({"id": "default"})),
            earcon_id: None,
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(cue.cue_id, "thinking");
    assert_eq!(cue.channels, FeedbackChannels::Both);
    assert_eq!(cue.spoken_text.as_deref(), Some("Still thinking"));
    assert_eq!(store.get_feedback_cue("thinking").unwrap(), cue);
    let updated = store
        .set_feedback_cue(FeedbackCueInput {
            cue_id: "thinking".to_string(),
            spoken_text: None,
            display_text: Some("Thinking".to_string()),
            channels: FeedbackChannels::Displayed,
            voice: None,
            earcon_id: Some("soft-chime".to_string()),
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(updated.spoken_text, None);
    assert_eq!(updated.earcon_id.as_deref(), Some("soft-chime"));
    assert_eq!(store.list_feedback_cues().unwrap().len(), 1);
    assert!(matches!(
        store.set_feedback_cue(FeedbackCueInput {
            cue_id: "empty".to_string(),
            spoken_text: None,
            display_text: None,
            channels: FeedbackChannels::Spoken,
            voice: None,
            earcon_id: None,
            metadata: Default::default(),
        }),
        Err(StoreError::InvalidInput(_))
    ));
    assert!(matches!(
        store.get_feedback_cue("missing"),
        Err(StoreError::NotFound(_))
    ));
    assert!(store.delete_feedback_cue("thinking").unwrap());
    assert!(store.list_feedback_cues().unwrap().is_empty());
}
