// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::sync::Mutex;

use gabby::config::GabbyPaths;
use gabby::protocol::records::{AssistantHistory, HistoryRecord};
use gabby::store::{
    BindSurfaceRequest, BootstrapSeed, BootstrapSessionRequest, CommitContextRequest,
    ContextRevisionKind, CreateSessionRequest, ForkCheckpointRequest, ForkSessionRequest,
    NullCheckpointHook, PersonaStore, RebuildCheckpointRequest, SeedKind, SessionCheckpointHook,
    SessionKind, StoreError, create_persona, files,
};
use tempfile::TempDir;

fn setup() -> (TempDir, GabbyPaths, PersonaStore) {
    let tmp = TempDir::new().unwrap();
    let paths = GabbyPaths::new(tmp.path().join("home"));
    paths.ensure_layout().unwrap();
    let store = create_persona(&paths, "alice", Some("Alice"), serde_json::json!({})).unwrap();
    (tmp, paths, store)
}

fn turn_record(turn_id: &str, user: &str, utterance_id: Option<&str>, speak: Option<&str>) -> HistoryRecord {
    let assistant = match speak {
        Some(text) => AssistantHistory::Speak {
            text: text.to_string(),
            close_audio: false,
        },
        None => AssistantHistory::Silence { close_audio: true },
    };
    HistoryRecord::turn(turn_id, user, utterance_id.map(str::to_string), assistant, Default::default())
}

#[test]
fn session_create_files_and_log() {
    let (_tmp, paths, store) = setup();
    let mut req = CreateSessionRequest::new("s1", "Session One");
    req.system_text = Some("You are Gabby.".to_string());
    req.turn_suffix_text = Some("Reply briefly.".to_string());
    let session = store.create_session(req).unwrap();
    assert_eq!(session.session_id, "s1");
    assert_eq!(session.display_name, "Session One");
    assert_eq!(session.kind, SessionKind::Chat);
    assert_eq!(session.seed_kind, SeedKind::Empty);
    assert_eq!(session.context_rev, 0);
    assert_eq!(session.system_path, "sessions/s1/system.txt");
    assert_eq!(session.turn_suffix_path, "sessions/s1/turn_suffix.txt");
    assert_eq!(session.history_path, "sessions/s1/history.jsonl");
    assert_eq!(session.log_path, "sessions/s1/log.jsonl");
    assert_eq!(session.parent_session_id, None);
    assert_eq!(session.fork_context_rev, None);
    assert_eq!(session.owned_chat_session_id, None);

    // Authoritative text files and initial files exist with private modes.
    let system = paths.session_system_path("alice", "s1");
    assert_eq!(std::fs::read_to_string(&system).unwrap(), "You are Gabby.");
    assert_eq!(
        std::fs::read_to_string(paths.session_turn_suffix_path("alice", "s1")).unwrap(),
        "Reply briefly."
    );
    assert_eq!(std::fs::read(paths.session_history_path("alice", "s1")).unwrap(), b"");
    assert!(paths.session_snapshot_path("alice", "s1", 0).is_file());
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(&system).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let events = store.read_session_events("s1").unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].rev, 1);
    assert_eq!(events[0].event_type, "session.created");
    assert_eq!(events[0].session_id, "s1");

    assert_eq!(store.get_session("s1").unwrap(), session);
    assert_eq!(store.list_sessions().unwrap().len(), 1);
    assert!(matches!(
        store.create_session(CreateSessionRequest::new("s1", "dup")),
        Err(StoreError::AlreadyExists(_))
    ));
    assert!(matches!(
        store.create_session(CreateSessionRequest::new("bad/id", "x")),
        Err(StoreError::InvalidId { .. })
    ));
    assert!(matches!(
        store.create_session(CreateSessionRequest::new("empty-name", "  ")),
        Err(StoreError::InvalidInput(_))
    ));

    let renamed = store.rename_session("s1", "Renamed").unwrap();
    assert_eq!(renamed.display_name, "Renamed");
    let events = store.read_session_events("s1").unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].event_type, "session.renamed");
    assert_eq!(events[1].rev, 2);
}

#[test]
fn controller_session_links_owned_chat_session() {
    let (_tmp, _paths, store) = setup();
    let chat = store
        .create_session(CreateSessionRequest::new("chat1", "Chat"))
        .unwrap();
    assert_eq!(chat.kind, SessionKind::Chat);

    let mut req = CreateSessionRequest::new("ctrl1", "Hot Mic Controller");
    req.kind = SessionKind::Controller;
    req.owned_chat_session_id = Some("chat1".to_string());
    let ctrl = store.create_session(req).unwrap();
    assert_eq!(ctrl.kind, SessionKind::Controller);
    assert_eq!(ctrl.owned_chat_session_id.as_deref(), Some("chat1"));

    let mut bad = CreateSessionRequest::new("ctrl2", "Bad Link");
    bad.kind = SessionKind::Controller;
    bad.owned_chat_session_id = Some("missing".to_string());
    assert!(matches!(
        store.create_session(bad),
        Err(StoreError::NotFound(_))
    ));

    let mut bad2 = CreateSessionRequest::new("ctrl3", "Bad Link 2");
    bad2.kind = SessionKind::Controller;
    bad2.owned_chat_session_id = Some("ctrl1".to_string());
    assert!(matches!(
        store.create_session(bad2),
        Err(StoreError::InvalidInput(_))
    ));
}

#[test]
fn commit_context_revisions_snapshots_and_log() {
    let (_tmp, paths, store) = setup();
    store
        .create_session(CreateSessionRequest::new("s1", "S1"))
        .unwrap();

    let rev1 = store
        .commit_context_rev(CommitContextRequest {
            session_id: "s1".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![turn_record("t1", "hello", Some("u1"), Some("hi there"))],
            token_count: Some(42),
            loom_checkpoint: Some("gabby-s1-cp1".to_string()),
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(rev1.context_rev, 1);
    assert_eq!(rev1.parent_context_rev, Some(0));
    assert_eq!(rev1.token_count, Some(42));
    assert_eq!(rev1.loom_checkpoint.as_deref(), Some("gabby-s1-cp1"));
    assert_eq!(rev1.snapshot_path, "sessions/s1/history-snapshots/1.jsonl");
    assert_eq!(rev1.history_sha256.len(), 64);

    let snapshot_path = paths.session_snapshot_path("alice", "s1", 1);
    let snapshot_bytes = std::fs::read(&snapshot_path).unwrap();
    assert_eq!(
        gabby::store::sha256_hex(&snapshot_bytes),
        rev1.history_sha256
    );
    assert_eq!(
        std::fs::read(paths.session_history_path("alice", "s1")).unwrap(),
        snapshot_bytes
    );
    let history = store.read_history("s1").unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].utterance_id(), Some("u1"));
    let snapshot_history = store.read_history_snapshot("s1", 1).unwrap();
    assert_eq!(snapshot_history, history);

    let session = store.get_session("s1").unwrap();
    assert_eq!(session.context_rev, 1);
    assert_eq!(session.last_context_tokens, Some(42));
    assert_eq!(session.loom_checkpoint.as_deref(), Some("gabby-s1-cp1"));

    let rev2 = store
        .commit_context_rev(CommitContextRequest {
            session_id: "s1".to_string(),
            kind: ContextRevisionKind::BargeIn,
            records: vec![
                turn_record("t1", "hello", Some("u1"), Some("hi there")),
                HistoryRecord::barge_in(
                    "interrupting",
                    Some("u2".to_string()),
                    Default::default(),
                ),
            ],
            token_count: None,
            loom_checkpoint: None,
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(rev2.context_rev, 2);
    assert_eq!(rev2.parent_context_rev, Some(1));
    assert_eq!(rev2.kind, ContextRevisionKind::BargeIn);
    // Earlier snapshot stays immutable and unchanged; latest history has 2 lines.
    assert_eq!(std::fs::read(&snapshot_path).unwrap(), snapshot_bytes);
    assert_eq!(store.read_history("s1").unwrap().len(), 2);
    assert_eq!(store.read_history_snapshot("s1", 1).unwrap().len(), 1);

    let revisions = store.list_context_revisions("s1").unwrap();
    assert_eq!(revisions.len(), 2);
    assert_eq!(revisions[1], rev2);
    assert_eq!(
        store.get_context_revision("s1", 1).unwrap().unwrap().history_sha256,
        rev1.history_sha256
    );

    let events = store.read_session_events("s1").unwrap();
    let committed: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "context.committed")
        .collect();
    assert_eq!(committed.len(), 2);
    assert_eq!(committed[0].data["context_rev"], 1);
    assert_eq!(committed[0].data["kind"], "turn");
    assert_eq!(committed[1].data["context_rev"], 2);
    assert_eq!(committed[1].data["kind"], "barge_in");
    assert_eq!(committed[1].data["parent_context_rev"], 1);
    // Log revs are monotonic.
    let revs: Vec<u64> = events.iter().map(|e| e.rev).collect();
    assert_eq!(revs, vec![1, 2, 3]);

    // Cannot overwrite an existing immutable snapshot.
    let next_snapshot = paths.session_snapshot_path("alice", "s1", 3);
    std::fs::write(&next_snapshot, b"existing\n").unwrap();
    let err = store
        .commit_context_rev(CommitContextRequest {
            session_id: "s1".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![turn_record("t3", "x", None, Some("y"))],
            token_count: None,
            loom_checkpoint: None,
            metadata: Default::default(),
        })
        .unwrap_err();
    assert!(matches!(err, StoreError::AlreadyExists(_)));
    // Session context was not advanced by the failed commit.
    assert_eq!(store.get_session("s1").unwrap().context_rev, 2);

    // Empty commit invalid.
    assert!(matches!(
        store.commit_context_rev(CommitContextRequest {
            session_id: "s1".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![],
            token_count: None,
            loom_checkpoint: None,
            metadata: Default::default(),
        }),
        Err(StoreError::InvalidInput(_))
    ));
}

#[test]
fn compaction_commit_archives_previous_history() {
    let (_tmp, paths, store) = setup();
    store
        .create_session(CreateSessionRequest::new("s1", "S1"))
        .unwrap();
    store
        .commit_context_rev(CommitContextRequest {
            session_id: "s1".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![turn_record("t1", "hello", None, Some("hi"))],
            token_count: Some(10),
            loom_checkpoint: None,
            metadata: Default::default(),
        })
        .unwrap();
    let rev1_bytes = std::fs::read(paths.session_history_path("alice", "s1")).unwrap();

    let compacted = store
        .commit_context_rev(CommitContextRequest {
            session_id: "s1".to_string(),
            kind: ContextRevisionKind::Compaction,
            records: vec![HistoryRecord::compaction(
                "Summary of turn one.",
                Default::default(),
            )],
            token_count: Some(7),
            loom_checkpoint: Some("gabby-s1-cp2".to_string()),
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(compacted.context_rev, 2);
    assert_eq!(compacted.kind, ContextRevisionKind::Compaction);

    let archive_path = paths.session_archive_path("alice", "s1", 1);
    assert!(archive_path.exists());
    assert_eq!(std::fs::read(&archive_path).unwrap(), rev1_bytes);
    assert_eq!(store.archive_history_snapshot("s1", 1).unwrap().len(), 1);

    let history = store.read_history("s1").unwrap();
    assert_eq!(history.len(), 1);
    assert!(matches!(history[0], HistoryRecord::Compaction { .. }));
    let events = store.read_session_events("s1").unwrap();
    let last = events.last().unwrap();
    assert_eq!(last.event_type, "context.committed");
    assert_eq!(last.data["archive_path"], "sessions/s1/history-archive/1.jsonl");
}

struct RecordingHook {
    forks: Mutex<Vec<ForkCheckpointRequest>>,
    rebuilds: Mutex<Vec<RebuildCheckpointRequest>>,
    fork_result: Option<String>,
    rebuild_result: Option<String>,
}

impl SessionCheckpointHook for RecordingHook {
    fn fork_checkpoint(
        &self,
        request: &ForkCheckpointRequest,
    ) -> Result<Option<String>, String> {
        self.forks.lock().unwrap().push(request.clone());
        Ok(self.fork_result.clone())
    }

    fn request_rebuild(
        &self,
        request: &RebuildCheckpointRequest,
    ) -> Result<Option<String>, String> {
        self.rebuilds.lock().unwrap().push(request.clone());
        Ok(self.rebuild_result.clone())
    }
}

#[test]
fn fork_at_revision_creates_independent_session() {
    let (_tmp, paths, store) = setup();
    let mut create = CreateSessionRequest::new("src", "Source");
    create.system_text = Some("Source system".to_string());
    create.turn_suffix_text = Some("Source suffix".to_string());
    store.create_session(create).unwrap();
    store
        .commit_context_rev(CommitContextRequest {
            session_id: "src".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![turn_record("t1", "one", None, Some("uno"))],
            token_count: Some(11),
            loom_checkpoint: Some("src-cp1".to_string()),
            metadata: Default::default(),
        })
        .unwrap();
    store
        .commit_context_rev(CommitContextRequest {
            session_id: "src".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![
                turn_record("t1", "one", None, Some("uno")),
                turn_record("t2", "two", None, Some("dos")),
            ],
            token_count: Some(22),
            loom_checkpoint: Some("src-cp2".to_string()),
            metadata: Default::default(),
        })
        .unwrap();

    let hook = RecordingHook {
        forks: Mutex::new(Vec::new()),
        rebuilds: Mutex::new(Vec::new()),
        fork_result: Some("fork-cp".to_string()),
        rebuild_result: Some("rebuilt-cp".to_string()),
    };
    let fork = store
        .fork_session(
            ForkSessionRequest {
                source_session_id: "src".to_string(),
                new_session_id: "fork1".to_string(),
                display_name: "Fork One".to_string(),
                context_rev: Some(1),
                system_text: None,
                turn_suffix_text: Some("Fork suffix".to_string()),
                metadata: serde_json::json!({"reason": "test"})
                    .as_object()
                    .unwrap()
                    .clone(),
            },
            Some(&hook),
        )
        .unwrap();
    assert_eq!(fork.session_id, "fork1");
    assert_eq!(fork.seed_kind, SeedKind::Fork);
    assert_eq!(fork.parent_session_id.as_deref(), Some("src"));
    assert_eq!(fork.fork_context_rev, Some(1));
    assert_eq!(fork.context_rev, 1);
    assert_eq!(fork.loom_checkpoint.as_deref(), Some("fork-cp"));
    assert_eq!(fork.last_context_tokens, Some(11));
    assert_eq!(fork.metadata["reason"], "test");

    // Source system copied, turn suffix overridden; files created.
    assert_eq!(
        std::fs::read_to_string(paths.session_system_path("alice", "fork1")).unwrap(),
        "Source system"
    );
    assert_eq!(
        std::fs::read_to_string(paths.session_turn_suffix_path("alice", "fork1")).unwrap(),
        "Fork suffix"
    );
    // History equals source snapshot rev 1, not latest rev 2.
    assert_eq!(store.read_history("fork1").unwrap(), store.read_history_snapshot("src", 1).unwrap());
    assert_eq!(store.read_history("fork1").unwrap().len(), 1);
    let fork_revs = store.list_context_revisions("fork1").unwrap();
    assert_eq!(fork_revs.len(), 1);
    assert_eq!(fork_revs[0].context_rev, 1);
    assert_eq!(fork_revs[0].history_sha256, store.get_context_revision("src", 1).unwrap().unwrap().history_sha256);

    // Hook saw the request and rebuild seam works.
    let calls = hook.forks.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].source_session_id, "src");
    assert_eq!(calls[0].new_session_id, "fork1");
    assert_eq!(calls[0].context_rev, 1);
    assert_eq!(calls[0].source_checkpoint.as_deref(), Some("src-cp1"));
    assert_eq!(calls[0].persona_id, "alice");
    drop(calls);

    let rebuilt = store.request_checkpoint_rebuild(&hook, "fork1").unwrap();
    assert_eq!(rebuilt.as_deref(), Some("rebuilt-cp"));
    assert_eq!(store.get_session("fork1").unwrap().loom_checkpoint.as_deref(), Some("rebuilt-cp"));
    assert_eq!(hook.rebuilds.lock().unwrap()[0].context_rev, 1);

    // Independent: committing in the fork does not affect the source.
    store
        .commit_context_rev(CommitContextRequest {
            session_id: "fork1".to_string(),
            kind: ContextRevisionKind::Turn,
            records: vec![
                turn_record("t1", "one", None, Some("uno")),
                turn_record("f1", "forked", None, Some("yes")),
            ],
            token_count: Some(20),
            loom_checkpoint: Some("fork1-cp2".to_string()),
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(store.get_session("fork1").unwrap().context_rev, 2);
    assert_eq!(store.get_session("src").unwrap().context_rev, 2);
    assert_eq!(store.read_history("src").unwrap().len(), 2);
    assert_eq!(store.read_history("fork1").unwrap().len(), 2);
    assert_eq!(store.read_history("fork1").unwrap()[1].kind(), "turn");

    // Events recorded in the fork.
    let events = store.read_session_events("fork1").unwrap();
    assert_eq!(events[0].event_type, "session.forked");
    assert_eq!(events[0].data["parent_session_id"], "src");
    assert_eq!(events[0].data["fork_context_rev"], 1);

    // Fork at rev 0 gives empty history; missing rev and duplicate target error.
    let fork0 = store
        .fork_session(
            ForkSessionRequest {
                source_session_id: "src".to_string(),
                new_session_id: "fork0".to_string(),
                display_name: "Fork Zero".to_string(),
                context_rev: Some(0),
                system_text: None,
                turn_suffix_text: None,
                metadata: Default::default(),
            },
            Some(&NullCheckpointHook),
        )
        .unwrap();
    assert_eq!(fork0.context_rev, 0);
    assert!(store.read_history("fork0").unwrap().is_empty());
    assert_eq!(fork0.loom_checkpoint, None);

    assert!(matches!(
        store.fork_session(
            ForkSessionRequest {
                source_session_id: "src".to_string(),
                new_session_id: "fork-bad".to_string(),
                display_name: "Bad".to_string(),
                context_rev: Some(99),
                system_text: None,
                turn_suffix_text: None,
                metadata: Default::default(),
            },
            None,
        ),
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.fork_session(
            ForkSessionRequest {
                source_session_id: "src".to_string(),
                new_session_id: "fork1".to_string(),
                display_name: "Dup".to_string(),
                context_rev: None,
                system_text: None,
                turn_suffix_text: None,
                metadata: Default::default(),
            },
            None,
        ),
        Err(StoreError::AlreadyExists(_))
    ));
}

#[test]
fn bootstrap_from_context_blob_and_summary() {
    let (_tmp, _paths, store) = setup();

    let blob_session = store
        .bootstrap_session(BootstrapSessionRequest {
            new_session_id: "blob1".to_string(),
            display_name: "Blob Session".to_string(),
            kind: SessionKind::Chat,
            owned_chat_session_id: None,
            seed: BootstrapSeed::ContextBlob {
                summary_text: "Prior conversation summary.".to_string(),
                metadata: serde_json::json!({"source": "import"})
                    .as_object()
                    .unwrap()
                    .clone(),
            },
            system_text: Some("sys".to_string()),
            turn_suffix_text: None,
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(blob_session.seed_kind, SeedKind::ContextBlob);
    assert_eq!(blob_session.context_rev, 1);
    let history = store.read_history("blob1").unwrap();
    assert_eq!(history.len(), 1);
    match &history[0] {
        HistoryRecord::Compaction { summary_text, metadata, .. } => {
            assert_eq!(summary_text, "Prior conversation summary.");
            assert_eq!(metadata["seed_kind"], "context_blob");
            assert_eq!(metadata["source"], "import");
        }
        other => panic!("expected compaction record, got {other:?}"),
    }
    let revs = store.list_context_revisions("blob1").unwrap();
    assert_eq!(revs.len(), 1);
    assert_eq!(revs[0].context_rev, 1);
    assert_eq!(revs[0].kind, ContextRevisionKind::Compaction);
    assert_eq!(revs[0].parent_context_rev, Some(0));
    assert_eq!(
        store.get_context_revision("blob1", 1).unwrap().unwrap().history_sha256,
        revs[0].history_sha256
    );
    let blobs = store.list_context_blobs().unwrap();
    assert_eq!(blobs.len(), 1);
    assert_eq!(blobs[0].summary_text, "Prior conversation summary.");
    assert_eq!(store.get_context_blob(&blobs[0].blob_id).unwrap(), blobs[0]);
    let events = store.read_session_events("blob1").unwrap();
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(types, vec!["session.bootstrapped", "context.committed"]);
    assert_eq!(events[0].data["seed_kind"], "context_blob");
    assert_eq!(events[1].data["context_rev"], 1);

    let summary_session = store
        .bootstrap_session(BootstrapSessionRequest {
            new_session_id: "sum1".to_string(),
            display_name: "Summary Session".to_string(),
            kind: SessionKind::Chat,
            owned_chat_session_id: None,
            seed: BootstrapSeed::Summary {
                summary_text: "Summary seed.".to_string(),
                metadata: Default::default(),
            },
            system_text: None,
            turn_suffix_text: None,
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(summary_session.seed_kind, SeedKind::Summary);
    assert_eq!(summary_session.context_rev, 1);
    assert_eq!(store.list_context_blobs().unwrap().len(), 2);

    let empty = store
        .bootstrap_session(BootstrapSessionRequest {
            new_session_id: "empty1".to_string(),
            display_name: "Empty Seed".to_string(),
            kind: SessionKind::Chat,
            owned_chat_session_id: None,
            seed: BootstrapSeed::Empty,
            system_text: None,
            turn_suffix_text: None,
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(empty.seed_kind, SeedKind::Empty);
    assert_eq!(empty.context_rev, 0);
    let events = store.read_session_events("empty1").unwrap();
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert!(types.contains(&"session.created"));
    assert!(types.contains(&"session.bootstrapped"));

    // Empty summary blob is rejected.
    assert!(matches!(
        store.bootstrap_session(BootstrapSessionRequest {
            new_session_id: "badblob".to_string(),
            display_name: "Bad".to_string(),
            kind: SessionKind::Chat,
            owned_chat_session_id: None,
            seed: BootstrapSeed::ContextBlob {
                summary_text: "   ".to_string(),
                metadata: Default::default(),
            },
            system_text: None,
            turn_suffix_text: None,
            metadata: Default::default(),
        }),
        Err(StoreError::Record(_))
    ));
}

#[test]
fn surface_bindings_are_persistent_and_switch_events_logged() {
    let (_tmp, _paths, store) = setup();
    store
        .create_session(CreateSessionRequest::new("s1", "S1"))
        .unwrap();
    store
        .create_session(CreateSessionRequest::new("s2", "S2"))
        .unwrap();

    let surface = store
        .bind_surface(BindSurfaceRequest {
            surface_id: "mic1".to_string(),
            modality: "utturn".to_string(),
            owner_agent: Some("web-ui".to_string()),
            session_id: "s1".to_string(),
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(surface.bound_session_id.as_deref(), Some("s1"));
    assert!(surface.bound_at.is_some());
    assert_eq!(store.get_surface("mic1").unwrap(), surface);
    assert_eq!(store.list_surfaces().unwrap().len(), 1);
    let events = store.read_session_events("s1").unwrap();
    assert_eq!(events.last().unwrap().event_type, "surface.bound");

    let switched = store
        .bind_surface(BindSurfaceRequest {
            surface_id: "mic1".to_string(),
            modality: "utturn".to_string(),
            owner_agent: Some("web-ui".to_string()),
            session_id: "s2".to_string(),
            metadata: Default::default(),
        })
        .unwrap();
    assert_eq!(switched.bound_session_id.as_deref(), Some("s2"));
    let s2_events = store.read_session_events("s2").unwrap();
    assert_eq!(s2_events.last().unwrap().event_type, "surface.switched");
    assert_eq!(s2_events.last().unwrap().data["from_session_id"], "s1");
    assert_eq!(s2_events.last().unwrap().data["to_session_id"], "s2");
    let s1_events = store.read_session_events("s1").unwrap();
    assert_eq!(s1_events.last().unwrap().event_type, "surface.switched");

    assert!(matches!(
        store.bind_surface(BindSurfaceRequest {
            surface_id: "mic2".to_string(),
            modality: "utturn".to_string(),
            owner_agent: None,
            session_id: "missing".to_string(),
            metadata: Default::default(),
        }),
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.bind_surface(BindSurfaceRequest {
            surface_id: "bad id".to_string(),
            modality: "utturn".to_string(),
            owner_agent: None,
            session_id: "s1".to_string(),
            metadata: Default::default(),
        }),
        Err(StoreError::InvalidId { .. })
    ));
}

#[test]
fn session_log_file_corruption_is_explicit() {
    let (_tmp, paths, store) = setup();
    store
        .create_session(CreateSessionRequest::new("s1", "S1"))
        .unwrap();
    let log_path = paths.session_log_path("alice", "s1");
    let mut text = std::fs::read_to_string(&log_path).unwrap();
    text.push_str("not json\n");
    std::fs::write(&log_path, text).unwrap();
    assert!(matches!(
        store.read_session_events("s1"),
        Err(StoreError::Corrupt(_))
    ));
    let _ = files::now_string();
}
