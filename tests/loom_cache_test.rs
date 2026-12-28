// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use gabby::config::{GabbyConfig, ModelAlias};
use gabby::loom::{
    CacheEvent, CacheStatus, CancelToken, ChatMessage, ChatRequest, ChatStreamEvent,
    CheckpointRequest, FakeChatResponse, FakeLoom, FakeWrite, LoomError, LoomHttpClient,
    SessionCacheManager, checkpoint_name, default_chat_writes, session_key,
    validate_checkpoint_name,
};

fn config_for(base_url: &str) -> GabbyConfig {
    let mut config = GabbyConfig::default();
    config.loom.endpoint = base_url.to_string();
    for (alias, deployment, preset) in [
        ("chat", "test-chat-deployment", "test-chat-preset"),
        ("quick-asr", "test-quick-deployment", "test-quick-preset"),
        ("quality-asr", "test-quality-deployment", "test-quality-preset"),
        ("tts", "test-tts-deployment", "test-tts-preset"),
    ] {
        config.aliases.insert(
            alias.to_string(),
            ModelAlias {
                deployment: deployment.to_string(),
                preset: preset.to_string(),
                endpoint: None,
                attributes: Default::default(),
            },
        );
    }
    config
}

fn manager_for(fake: &FakeLoom) -> SessionCacheManager {
    let client = Arc::new(LoomHttpClient::from_config(&config_for(&fake.base_url())).unwrap());
    SessionCacheManager::new(client, "chat")
}

fn request() -> ChatRequest {
    ChatRequest::new("chat", vec![ChatMessage::user("hi")])
}

async fn run_request(fake: &FakeLoom, manager: &SessionCacheManager, mut req: ChatRequest) {
    fake.push_chat(FakeChatResponse::sse(default_chat_writes(
        "test-chat-deployment",
        &["ok"],
    )));
    let mut rx = manager
        .backend()
        .chat_stream(req.clone(), CancelToken::new())
        .await
        .unwrap();
    let mut got_finished = false;
    while let Some(item) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timeout")
    {
        match item.unwrap() {
            ChatStreamEvent::Finished { .. } => got_finished = true,
            ChatStreamEvent::Error { error } => panic!("stream error {error:?}"),
            _ => {}
        }
    }
    assert!(got_finished);
    // Keep req mutable usage warnings away in tests.
    req.session_key = None;
}

#[tokio::test]
async fn pin_after_commit_manages_last_good_checkpoint_and_old_pins() {
    let fake = FakeLoom::start();
    let manager = manager_for(&fake);
    let route = manager.prepare_request("s1", 0, &mut request());
    assert_eq!(route.session_key, "gabby-s1");
    assert_eq!(route.checkpoint, None);
    assert!(!route.rebuilding);
    let mut req = request();
    manager.prepare_request("s1", 0, &mut req);
    assert_eq!(req.session_key.as_deref(), Some("gabby-s1"));
    assert_eq!(req.checkpoint, None);
    run_request(&fake, &manager, req).await;

    let name1 = checkpoint_name("s1", 1);
    validate_checkpoint_name(&name1).unwrap();
    assert!(name1.len() <= 64);
    assert_ne!(name1, checkpoint_name("s1", 2));
    assert_ne!(name1, checkpoint_name("s2", 1));

    let pin1 = manager.pin_after_commit("s1", 1).await.unwrap();
    assert_eq!(pin1.checkpoint, name1);
    assert_eq!(pin1.position, Some(10));
    assert_eq!(pin1.previous_checkpoint, None);
    assert!(!pin1.previous_deleted);
    assert!(pin1.cleanup_error.is_none());
    let state = manager.state("s1").unwrap();
    assert_eq!(state.status, CacheStatus::Ready);
    assert_eq!(state.context_rev, 1);
    assert_eq!(state.last_good_checkpoint.as_deref(), Some(name1.as_str()));
    let events = manager.take_events();
    assert!(events.iter().any(|e| matches!(e, CacheEvent::SessionKeyAssigned { .. })));
    assert!(events.iter().any(|e| matches!(
        e,
        CacheEvent::CheckpointPinned { context_rev: 1, checkpoint, .. } if checkpoint == &name1
    )));

    // Normal prepare uses session key + last-good checkpoint.
    let mut req = request();
    let route = manager.prepare_request("s1", 1, &mut req);
    assert_eq!(route.session_key, "gabby-s1");
    assert_eq!(route.checkpoint.as_deref(), Some(name1.as_str()));
    assert!(!route.rebuilding);
    assert_eq!(req.session_key.as_deref(), Some("gabby-s1"));
    assert_eq!(req.checkpoint.as_deref(), Some(name1.as_str()));
    assert_eq!(req.alias, "chat");
    run_request(&fake, &manager, req).await;

    // Pinning the same revision again is a cheap no-op without duplicate pin.
    let same = manager.pin_after_commit("s1", 1).await.unwrap();
    assert_eq!(same.checkpoint, name1);
    assert!(same.previous_checkpoint.is_none());

    // New commit rev 2 pins name2 and deletes old pin name1.
    let name2 = checkpoint_name("s1", 2);
    let pin2 = manager.pin_after_commit("s1", 2).await.unwrap();
    assert_eq!(pin2.checkpoint, name2);
    assert_eq!(pin2.previous_checkpoint.as_deref(), Some(name1.as_str()));
    assert!(pin2.previous_deleted);
    let state = manager.state("s1").unwrap();
    assert_eq!(state.context_rev, 2);
    assert_eq!(state.last_good_checkpoint.as_deref(), Some(name2.as_str()));
    let events = manager.take_events();
    assert!(events.iter().any(|e| matches!(
        e,
        CacheEvent::CheckpointDeleted { checkpoint, .. } if checkpoint == &name1
    )));

    // Old pin is gone on the backend; new pin works for chat rewind.
    let err = manager
        .backend()
        .delete_checkpoint(CheckpointRequest {
            alias: "chat".to_string(),
            name: name1.clone(),
            session_key: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, LoomError::NotFound { .. }));
    let mut req = request();
    manager.prepare_request("s1", 2, &mut req);
    assert_eq!(req.checkpoint.as_deref(), Some(name2.as_str()));
    run_request(&fake, &manager, req).await;

    // Suspend/delete last-good wrappers.
    let suspended = manager.suspend_last_good("s1").await.unwrap();
    assert_eq!(suspended.host_snapshot_bytes, Some(4096));
    let deleted = manager.delete_last_good("s1").await.unwrap();
    assert!(!deleted.pinned);
    assert_eq!(manager.state("s1").unwrap().last_good_checkpoint, None);
    assert!(matches!(
        manager.delete_last_good("s1").await,
        Err(LoomError::NotFound { .. })
    ));
    assert!(matches!(
        manager.suspend_last_good("s1").await,
        Err(LoomError::NotFound { .. })
    ));
}

#[tokio::test]
async fn restart_loss_triggers_explicit_rebuilding_context_and_recovery() {
    let fake = FakeLoom::start();
    let manager = manager_for(&fake);
    let mut req = request();
    manager.prepare_request("s1", 0, &mut req);
    run_request(&fake, &manager, req).await;
    let name1 = manager.pin_after_commit("s1", 1).await.unwrap().checkpoint;
    manager.take_events();

    // Server restart loses session/checkpoint state.
    fake.simulate_restart();
    let mut req = request();
    let route = manager.prepare_request("s1", 1, &mut req);
    assert_eq!(route.checkpoint.as_deref(), Some(name1.as_str()));
    assert!(!route.rebuilding);
    let err = manager
        .backend()
        .chat_stream(req, CancelToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, LoomError::NotFound { .. }));

    let event = manager.handle_chat_error("s1", &err, true).expect("rebuild event");
    assert!(matches!(event, CacheEvent::RebuildingContext { .. }));
    let state = manager.state("s1").unwrap();
    assert!(matches!(state.status, CacheStatus::RebuildingContext { .. }));
    assert_eq!(state.last_good_checkpoint, None);
    assert_eq!(state.last_good_position, None);
    let events = manager.take_events();
    assert_eq!(
        events.iter().filter(|e| matches!(e, CacheEvent::RebuildingContext { .. })).count(),
        1
    );

    // While rebuilding, prepare omits checkpoint and carries full history.
    let mut req = request();
    let route = manager.prepare_request("s1", 1, &mut req);
    assert!(route.rebuilding);
    assert_eq!(route.checkpoint, None);
    assert_eq!(req.session_key.as_deref(), Some("gabby-s1"));
    assert_eq!(req.checkpoint, None);
    run_request(&fake, &manager, req).await;

    // Pin after rebuild returns to Ready and emits ContextRebuilt.
    let name2 = checkpoint_name("s1", 2);
    let pin = manager.pin_after_commit("s1", 2).await.unwrap();
    assert_eq!(pin.checkpoint, name2);
    let state = manager.state("s1").unwrap();
    assert_eq!(state.status, CacheStatus::Ready);
    assert_eq!(state.last_good_checkpoint.as_deref(), Some(name2.as_str()));
    let events = manager.take_events();
    assert!(events.iter().any(|e| matches!(
        e,
        CacheEvent::ContextRebuilt { context_rev: 2, .. }
    )));

    // Explicit canonical rebuild entry for a fresh session.
    let mut req = request();
    let route = manager.prepare_rebuild_request("s2", 3, &mut req);
    assert!(route.rebuilding);
    assert_eq!(route.checkpoint, None);
    assert_eq!(req.checkpoint, None);
    let rebuild_events = manager.take_events();
    assert!(rebuild_events
        .iter()
        .any(|e| matches!(e, CacheEvent::SessionKeyAssigned { .. })));
    assert!(rebuild_events
        .iter()
        .any(|e| matches!(e, CacheEvent::RebuildingContext { .. })));
}

#[tokio::test]
async fn pin_failure_marks_rebuilding_and_returns_explicit_errors() {
    let fake = FakeLoom::start();
    let manager = manager_for(&fake);
    let mut req = request();
    manager.prepare_request("s1", 0, &mut req);
    run_request(&fake, &manager, req).await;
    let name1 = manager.pin_after_commit("s1", 1).await.unwrap().checkpoint;
    manager.take_events();

    fake.simulate_restart();
    let err = manager.pin_after_commit("s1", 2).await.unwrap_err();
    assert!(matches!(err, LoomError::NotFound { .. }));
    let state = manager.state("s1").unwrap();
    assert!(matches!(state.status, CacheStatus::RebuildingContext { .. }));
    assert_eq!(state.last_good_checkpoint, None);
    let events = manager.take_events();
    assert!(events.iter().any(|e| matches!(e, CacheEvent::CheckpointPinFailed { .. })));
    assert!(events.iter().any(|e| matches!(e, CacheEvent::RebuildingContext { .. })));
    let _ = name1;

    // Non-cache errors do not trigger rebuild and leave state intact.
    let manager2 = manager_for(&fake);
    let mut req = request();
    manager2.prepare_request("s3", 0, &mut req);
    run_request(&fake, &manager2, req).await;
    manager2.pin_after_commit("s3", 1).await.unwrap();
    let manager2_state_before = manager2.state("s3").unwrap();
    let unavailable = LoomError::Unavailable {
        code: "UNAVAILABLE".to_string(),
        message: "busy".to_string(),
    };
    assert!(manager2.handle_chat_error("s3", &unavailable, true).is_none());
    assert_eq!(manager2.state("s3").unwrap(), manager2_state_before);

    // InvalidRequest only triggers rebuild when a checkpoint was used.
    let invalid = LoomError::InvalidRequest {
        code: "INVALID_ARGUMENT".to_string(),
        message: "checkpoint history mismatch".to_string(),
    };
    assert!(manager2.handle_chat_error("s3", &invalid, false).is_none());
    assert!(manager2.handle_chat_error("s3", &invalid, true).is_some());
    assert!(matches!(
        manager2.state("s3").unwrap().status,
        CacheStatus::RebuildingContext { .. }
    ));
    // NotFound triggers rebuild even without an explicit checkpoint.
    let manager3 = manager_for(&fake);
    let not_found = LoomError::NotFound {
        message: "session missing".to_string(),
    };
    assert!(manager3.handle_chat_error("s4", &not_found, false).is_some());
}

#[tokio::test]
async fn fork_and_rewind_routes_use_source_checkpoint_and_destination_session() {
    let fake = FakeLoom::start();
    let manager = manager_for(&fake);
    // Create source session and pin rev 1.
    let mut req = request();
    manager.prepare_request("src", 0, &mut req);
    run_request(&fake, &manager, req).await;
    let cp1 = manager.pin_after_commit("src", 1).await.unwrap().checkpoint;
    fake.take_requests();

    // Fork to a new destination session uses source checkpoint + destination session.
    let mut fork_req = request();
    let route = manager.prepare_fork_request("src", 1, "fork1", &mut fork_req);
    assert_eq!(route.session_id, "fork1");
    assert_eq!(route.session_key, session_key("fork1"));
    assert_eq!(route.checkpoint.as_deref(), Some(cp1.as_str()));
    assert_eq!(fork_req.session_key.as_deref(), Some("gabby-fork1"));
    assert_eq!(fork_req.checkpoint.as_deref(), Some(cp1.as_str()));
    run_request(&fake, &manager, fork_req).await;
    let requests = fake.take_requests();
    assert_eq!(requests[0].header("x-loom-session"), Some("gabby-fork1"));
    assert_eq!(requests[0].header("x-loom-checkpoint"), Some(cp1.as_str()));

    // Rewind same session uses session key + target checkpoint name.
    let mut rewind_req = request();
    let route = manager.prepare_rewind_request("src", 1, &mut rewind_req);
    assert_eq!(route.checkpoint.as_deref(), Some(cp1.as_str()));
    assert_eq!(rewind_req.session_key.as_deref(), Some("gabby-src"));
    run_request(&fake, &manager, rewind_req).await;
    let requests = fake.take_requests();
    assert_eq!(requests[0].header("x-loom-session"), Some("gabby-src"));
    assert_eq!(requests[0].header("x-loom-checkpoint"), Some(cp1.as_str()));

    // Fork at an unpinned/missing revision fails as typed NotFound.
    let mut missing_req = request();
    let route = manager.prepare_fork_request("src", 99, "fork-missing", &mut missing_req);
    assert_eq!(
        route.checkpoint.as_deref(),
        Some(checkpoint_name("src", 99).as_str())
    );
    let err = manager
        .backend()
        .chat_stream(missing_req, CancelToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, LoomError::NotFound { .. }));
    // The destination session key still got assigned by fork routing.
    assert!(manager.state("fork-missing").is_some());

    // Fork without source state uses deterministic checkpoint name.
    assert_eq!(
        checkpoint_name("src", 1),
        checkpoint_name("src", 1)
    );
    validate_checkpoint_name(&checkpoint_name(&"s".repeat(64), 12345678901234u64)).unwrap();
}

#[tokio::test]
async fn backend_errors_and_writes_are_surfaced_not_silently_fallback() {
    let fake = FakeLoom::start();
    fake.push_chat(FakeChatResponse::sse(vec![FakeWrite::data_json(&serde_json::json!({
        "id": "x", "object": "chat.completion.chunk", "created": 1,
        "model": "test-chat-deployment",
        "choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop", "logprobs": null}]
    })), FakeWrite::done()]));
    let manager = manager_for(&fake);
    let mut req = request();
    manager.prepare_request("s1", 0, &mut req);
    run_request(&fake, &manager, req).await;
    // Pin fails with Busy (competing session activity) -> RebuildingContext.
    fake.set_session_busy("gabby-s1", true);
    let err = manager.pin_after_commit("s1", 1).await.unwrap_err();
    assert!(matches!(err, LoomError::Busy { .. }));
    assert!(matches!(
        manager.state("s1").unwrap().status,
        CacheStatus::RebuildingContext { .. }
    ));
    // Pin fails with generic 503 -> no rebuild status change but event recorded.
    fake.set_session_busy("gabby-s1", false);
    let manager2 = manager_for(&fake);
    let mut req = request();
    manager2.prepare_request("s2", 0, &mut req);
    run_request(&fake, &manager2, req).await;
    fake.set_checkpoint_error(
        503,
        serde_json::json!({"error": {"message": "pins full", "code": "RESOURCE_EXHAUSTED", "type": "loom_request_error"}}),
    );
    let err = manager2.pin_after_commit("s2", 1).await.unwrap_err();
    assert!(matches!(err, LoomError::Unavailable { .. }));
    assert_eq!(manager2.state("s2").unwrap().status, CacheStatus::Ready);
    let events = manager2.take_events();
    assert!(events.iter().any(|e| matches!(e, CacheEvent::CheckpointPinFailed { .. })));
}
