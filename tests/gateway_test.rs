// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use gabby::config::{GabbyConfig, GabbyPaths, JsonlLogger, ModelAlias};
use gabby::daemons::{
    bind_unix_listener, encode_wav_pcm16, parse_wav_pcm16, serve_http, serve_unix, Gateway,
    GatewayOptions,
};
use gabby::loom::{CancelToken, FakeChatResponse, FakeLoom, LoomHttpClient};
use gabby::protocol::records::{AssistantHistory, HistoryRecord, SessionEvent};
use gabby::protocol::view::SessionView;
use gabby::protocol::wire::{
    ClientMessage, Command, ServerMessage, PROTOCOL_VERSION,
};
use gabby::store::{open_persona, CommitContextRequest, ContextRevisionKind, NewUtterance};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::WebSocketStream;

fn test_config(base_url: &str) -> GabbyConfig {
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

struct TestServer {
    addr: SocketAddr,
    paths: GabbyPaths,
    gateway: std::sync::Arc<Gateway>,
    shutdown: CancelToken,
    _tmp: TempDir,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

async fn start_gateway(fake: &FakeLoom, options: GatewayOptions) -> TestServer {
    let tmp = TempDir::new().unwrap();
    let paths = GabbyPaths::new(tmp.path().join("home"));
    paths.ensure_layout().unwrap();
    let config = test_config(&fake.base_url());
    let client = std::sync::Arc::new(LoomHttpClient::from_config(&config).unwrap());
    let logger = std::sync::Arc::new(JsonlLogger::open(&paths.daemon_log()).unwrap());
    let gateway = Gateway::new(
        paths.clone(),
        config,
        client,
        Some(logger),
        options,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = CancelToken::new();
    let gw = std::sync::Arc::clone(&gateway);
    let shutdown_clone = shutdown.clone();
    tokio::spawn(async move {
        let _ = serve_http(gw, listener, shutdown_clone).await;
    });
    TestServer {
        addr,
        paths,
        gateway,
        shutdown,
        _tmp: tmp,
    }
}

struct TestWs {
    ws: WebSocketStream<TcpStream>,
    buffered: Vec<ServerMessage>,
    events: Vec<SessionEvent>,
    event_cursor: usize,
    seq: u64,
}

impl TestWs {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        let url = format!("ws://{addr}/v1/ws");
        let (ws, _resp) = tokio_tungstenite::client_async(url, stream).await.unwrap();
        Self {
            ws,
            buffered: Vec::new(),
            events: Vec::new(),
            event_cursor: 0,
            seq: 0,
        }
    }

    fn next_request_id(&mut self, prefix: &str) -> String {
        self.seq += 1;
        format!("{prefix}-{}", self.seq)
    }

    async fn send_message(&mut self, message: &ClientMessage) {
        let text = serde_json::to_string(message).unwrap();
        self.ws.send(WsMessage::Text(text.into())).await.unwrap();
    }

    async fn recv_raw(&mut self) -> ServerMessage {
        loop {
            let msg = timeout(Duration::from_secs(5), self.ws.next())
                .await
                .expect("websocket timeout")
                .expect("websocket closed")
                .expect("websocket error");
            match msg {
                WsMessage::Text(text) => {
                    let parsed: ServerMessage = serde_json::from_str(text.as_str()).unwrap();
                    if let ServerMessage::Event { event, .. } = &parsed {
                        self.events.push(event.clone());
                    }
                    return parsed;
                }
                WsMessage::Ping(p) => {
                    let _ = self.ws.send(WsMessage::Pong(p)).await;
                }
                WsMessage::Close(_) => panic!("websocket closed while waiting"),
                _ => {}
            }
        }
    }

    async fn request_raw(
        &mut self,
        message: ClientMessage,
        request_id: &str,
    ) -> ServerMessage {
        if let Some(pos) = self.buffered.iter().position(|m| match m {
            ServerMessage::Result { request_id: rid, .. }
            | ServerMessage::Error { request_id: Some(rid), .. }
            | ServerMessage::Attached { request_id: rid, .. } => rid == request_id,
            _ => false,
        }) {
            return self.buffered.remove(pos);
        }
        self.send_message(&message).await;
        loop {
            let msg = self.recv_raw().await;
            let matches = match &msg {
                ServerMessage::Event { .. } => continue,
                ServerMessage::Result { request_id: rid, .. }
                | ServerMessage::Attached { request_id: rid, .. } => rid == request_id,
                ServerMessage::Error { request_id: Some(rid), .. } => rid == request_id,
                ServerMessage::Error { request_id: None, .. } => true,
                ServerMessage::Hello { .. } => false,
            };
            if matches {
                return msg;
            }
            self.buffered.push(msg);
        }
    }

    async fn command(&mut self, command: Command) -> ServerMessage {
        let rid = self.next_request_id("cmd");
        self.request_raw(
            ClientMessage::Command {
                v: PROTOCOL_VERSION,
                request_id: rid.clone(),
                persona_id: None,
                session_id: None,
                command,
            },
            &rid,
        )
        .await
    }

    async fn command_with_context(
        &mut self,
        persona_id: Option<String>,
        session_id: Option<String>,
        command: Command,
    ) -> ServerMessage {
        let rid = self.next_request_id("cmd");
        self.request_raw(
            ClientMessage::Command {
                v: PROTOCOL_VERSION,
                request_id: rid.clone(),
                persona_id,
                session_id,
                command,
            },
            &rid,
        )
        .await
    }

    async fn command_ok(&mut self, command: Command) -> Value {
        match self.command(command).await {
            ServerMessage::Result { result, .. } => result,
            other => panic!("expected command result, got {other:?}"),
        }
    }

    async fn command_err(&mut self, command: Command) -> (String, String) {
        match self.command(command).await {
            ServerMessage::Error { error, .. } => (error.code, error.message),
            other => panic!("expected command error, got {other:?}"),
        }
    }

    async fn hello(&mut self) {
        let rid = self.next_request_id("hello");
        self.send_message(&ClientMessage::Hello {
            v: PROTOCOL_VERSION,
            client: Some("gateway-test".to_string()),
        })
        .await;
        loop {
            match self.recv_raw().await {
                ServerMessage::Hello {
                    v,
                    protocol_version,
                    server,
                    ..
                } => {
                    assert_eq!(v, PROTOCOL_VERSION);
                    assert_eq!(protocol_version, PROTOCOL_VERSION);
                    assert_eq!(server, "gabby");
                    break;
                }
                ServerMessage::Event { .. } => continue,
                other => panic!("unexpected before hello: {other:?}"),
            }
        }
        let _ = rid;
    }

    async fn attach(
        &mut self,
        persona_id: Option<&str>,
        session_id: &str,
        since_rev: Option<u64>,
    ) -> (SessionView, Vec<SessionEvent>, bool) {
        let rid = self.next_request_id("attach");
        let msg = self.request_raw(
            ClientMessage::Attach {
                v: PROTOCOL_VERSION,
                request_id: rid.clone(),
                persona_id: persona_id.map(str::to_string),
                session_id: session_id.to_string(),
                since_rev,
            },
            &rid,
        )
        .await;
        match msg {
            ServerMessage::Attached {
                view, replay, gap, ..
            } => (view, replay, gap),
            other => panic!("expected attached, got {other:?}"),
        }
    }

    async fn wait_event<F>(&mut self, predicate: F) -> SessionEvent
    where
        F: Fn(&SessionEvent) -> bool,
    {
        loop {
            if let Some(pos) = self.events[self.event_cursor..]
                .iter()
                .position(|e| predicate(e))
            {
                let idx = self.event_cursor + pos;
                let event = self.events[idx].clone();
                self.event_cursor = idx + 1;
                return event;
            }
            let msg = self.recv_raw().await;
            if !matches!(msg, ServerMessage::Event { .. }) {
                self.buffered.push(msg);
            }
        }
    }
}

async fn setup_session(ws: &mut TestWs, persona: &str, session: &str) -> SessionView {
    ws.hello().await;
    let _ = ws
        .command_ok(Command::PersonaCreate {
            persona_id: persona.to_string(),
            display_name: Some(persona.to_string()),
            defaults: None,
        })
        .await;
    let _ = ws
        .command_ok(Command::SessionCreate {
            persona_id: persona.to_string(),
            session_id: session.to_string(),
            display_name: Some(session.to_string()),
            kind: None,
            owned_chat_session_id: None,
            system_text: None,
            turn_suffix_text: None,
            metadata: None,
        })
        .await;
    let (view, _, _) = ws.attach(Some(persona), session, None).await;
    view
}

async fn bind_surface(ws: &mut TestWs, surface: &str, session: &str) -> Value {
    ws.command_ok(Command::SurfaceBind {
        surface_id: surface.to_string(),
        modality: Some("utturn".to_string()),
        owner_agent: Some("gateway-test".to_string()),
        session_id: Some(session.to_string()),
    })
    .await
}

#[tokio::test]
async fn http_static_health_protocol_and_public_ui_only() {
    let fake = FakeLoom::start();
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let client = reqwest::Client::new();
    let base = format!("http://{}", srv.addr);

    let resp = client.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    assert!(resp
        .headers()
        .get("content-security-policy")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("default-src 'self'"));
    let html = resp.text().await.unwrap();
    assert!(html.contains("Gabby Debug Console"));
    assert!(html.contains("/app.js"));
    assert!(html.contains("Raw Protocol Inspector"));

    let resp = client.get(format!("{base}/app.js")).send().await.unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    let js = resp.text().await.unwrap();
    assert!(js.contains("/v1/ws"));
    assert!(js.contains("capture_begin"));
    assert!(js.contains("capture_append"));
    assert!(js.contains("capture_commit"));
    assert!(js.contains("transcript_quality"));
    assert!(js.contains("queue_coalesce"));
    assert!(js.contains("queue_cancel_group"));
    // M4 debug UI knobs: turn text/cancel, feedback catalog, voice/earcon
    // options, fork/bootstrap/switch, TTS playback, context stats/log tail.
    for needle in [
        "turn_text",
        "turn_cancel",
        "interrupt",
        "barge_in",
        "session.switch_applied",
        "session_fork",
        "session_bootstrap",
        "session_settings",
        "feedback_list",
        "feedback_set",
        "earcon_list",
        "context_stats",
        "context_compact",
        "compact-mode",
        "log_tail",
        "playback.audio",
        "playback.started",
        "earcon.play",
        "response.final",
    ] {
        assert!(js.contains(needle) || html.contains(needle), "UI missing {needle}");
    }
    assert!(html.contains("Turn, Response &amp; Speech"));
    assert!(html.contains("Feedback Catalog &amp; Earcons"));
    assert!(html.contains("Context, Checkpoints &amp; Cache"));
    // Debug UI uses only public protocol routes.
    assert!(!js.contains("/admin"));
    assert!(!js.contains("/v1/internal"));
    assert!(!js.contains("privileged"));

    let resp = client.get(format!("{base}/v1/health")).send().await.unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    let health: Value = resp.json().await.unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["server"], "gabby");
    assert_eq!(health["version"], "0.1.0");
    assert_eq!(health["protocol_version"], 1);

    // Stateless public protocol over HTTP.
    let post = |body: Value| {
        let client = client.clone();
        let url = format!("{base}/v1/protocol");
        async move { client.post(url).json(&body).send().await.unwrap() }
    };
    let resp = post(json!({
        "type": "command", "v": 1, "request_id": "r1",
        "command": {"command": "persona_create", "persona_id": "alice", "display_name": "Alice"}
    }))
    .await;
    assert_eq!(resp.status().as_u16(), 200);
    let msg: ServerMessage = resp.json().await.unwrap();
    match msg {
        ServerMessage::Result { result, .. } => {
            assert_eq!(result["persona_id"], "alice");
            assert_eq!(result["schema_version"], 1);
        }
        other => panic!("unexpected {other:?}"),
    }
    let resp = post(json!({
        "type": "command", "v": 1, "request_id": "r2",
        "command": {"command": "session_create", "persona_id": "alice", "session_id": "s1",
                    "display_name": "Session One", "system_text": "You are Gabby."}
    }))
    .await;
    let msg: ServerMessage = resp.json().await.unwrap();
    match msg {
        ServerMessage::Result { result, .. } => {
            assert_eq!(result["session_id"], "s1");
            assert_eq!(result["context_rev"], 0);
        }
        other => panic!("unexpected {other:?}"),
    }
    let resp = post(json!({
        "type": "command", "v": 1, "request_id": "r3",
        "command": {"command": "session_show", "persona_id": "alice", "session_id": "s1"}
    }))
    .await;
    let msg: ServerMessage = resp.json().await.unwrap();
    match msg {
        ServerMessage::Result { result, .. } => {
            assert_eq!(result["persona_id"], "alice");
            assert_eq!(result["session_id"], "s1");
            assert_eq!(result["schema_version"], 1);
            assert_eq!(result["queue"], json!([]));
        }
        other => panic!("unexpected {other:?}"),
    }
    // Unsupported protocol version -> typed error envelope.
    let resp = post(json!({"type": "hello", "v": 99})).await;
    let msg: ServerMessage = resp.json().await.unwrap();
    assert!(matches!(
        msg,
        ServerMessage::Error { error, .. } if error.code == "unsupported_version"
    ));
    // Bad JSON / unknown route.
    let resp = client
        .post(format!("{base}/v1/protocol"))
        .body("not json")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 400);
    let resp = client.get(format!("{base}/v1/does-not-exist")).send().await.unwrap();
    assert_eq!(resp.status().as_u16(), 404);
    // WebSocket route without upgrade -> 426.
    let resp = client.get(format!("{base}/v1/ws")).send().await.unwrap();
    assert_eq!(resp.status().as_u16(), 426);
}

#[tokio::test]
async fn ws_attach_capture_asr_revisions_select_abort_and_queue() {
    let fake = FakeLoom::start();
    fake.set_transcribe(
        "hello world",
        json!({"service_ms": 10.0, "first_transcript_ms": 5.0}),
    );
    // M4 auto-starts a turn when quick ASR completes; script an explicit
    // model failure so this M3 test keeps observing the revision/queue paths
    // without committing a turn into history.
    fake.push_chat(FakeChatResponse::error(
        503,
        json!({"error": {"message": "temporary model unavailable", "code": "UNAVAILABLE", "type": "loom_request_error"}}),
    ));
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let view = setup_session(&mut ws, "alice", "s1").await;
    assert_eq!(view.persona_id, "alice");
    assert_eq!(view.session_id, "s1");
    assert_eq!(view.kind.as_str(), "chat");
    assert_eq!(view.seed_kind.as_str(), "empty");
    assert_eq!(view.context_rev, 0);
    assert_eq!(view.rev, 1);
    assert_eq!(view.queue.len(), 0);
    assert_eq!(view.bindings.len(), 0);

    // Bind surface and observe surface.bound event.
    let surface = bind_surface(&mut ws, "mic1", "s1").await;
    assert_eq!(surface["bound_session_id"], "s1");
    let ev = ws.wait_event(|e| e.event_type == "surface.bound").await;
    assert_eq!(ev.data["surface_id"], "mic1");

    // Capture raw PCM16 chunks -> WAV artifact + queue + quick ASR.
    let pcm = vec![1u8, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0];
    let begin = ws
        .command_ok(Command::CaptureBegin {
            surface_id: "mic1".to_string(),
            sample_rate: 16000,
            channels: 1,
        })
        .await;
    let utterance_id = begin["utterance_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "capture.started").await;
    let half = base64::engine::general_purpose::STANDARD.encode(&pcm[..6]);
    ws.command_ok(Command::CaptureAppend {
        utterance_id: utterance_id.clone(),
        pcm_base64: half,
    })
    .await;
    let half2 = base64::engine::general_purpose::STANDARD.encode(&pcm[6..]);
    let appended = ws
        .command_ok(Command::CaptureAppend {
            utterance_id: utterance_id.clone(),
            pcm_base64: half2,
        })
        .await;
    assert_eq!(appended["total_bytes"], pcm.len());
    let commit = ws
        .command_ok(Command::CaptureCommit {
            utterance_id: utterance_id.clone(),
        })
        .await;
    assert_eq!(commit["utterance"]["status"], "captured");
    assert_eq!(commit["utterance"]["sample_rate"], 16000);
    assert_eq!(commit["queue_entry"]["state"], "queued");
    let job_id = commit["job_id"].as_str().unwrap().to_string();
    assert!(job_id.starts_with("asr-"));

    ws.wait_event(|e| e.event_type == "capture.committed").await;
    let revised = ws
        .wait_event(|e| e.event_type == "transcript.revised" && e.data["kind"] == "quick_asr")
        .await;
    assert_eq!(revised.data["selected"], true);
    assert_eq!(revised.data["utterance_id"], utterance_id);
    let completed = ws
        .wait_event(|e| e.event_type == "asr.completed" && e.data["job_id"] == job_id)
        .await;
    assert_eq!(completed.data["alias"], "quick-asr");

    // WAV artifact exists with expected geometry; temp file cleaned.
    let wav_path = srv
        .paths
        .persona_audio_dir("alice")
        .join(format!("{utterance_id}.wav"));
    let wav = std::fs::read(&wav_path).unwrap();
    let wav_info = parse_wav_pcm16(&wav).unwrap();
    assert_eq!(wav_info.sample_rate, 16000);
    assert_eq!(wav_info.channels, 1);
    assert_eq!(wav_info.pcm_bytes, pcm.len());
    let temp_path = srv
        .paths
        .persona_audio_dir("alice")
        .join(".tmp")
        .join(format!("{utterance_id}.pcm"));
    assert!(!temp_path.exists());
    // Fake Loom received the quick alias deployment with multipart audio.
    let transcribe_requests: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/audio/transcriptions")
        .collect();
    assert_eq!(transcribe_requests.len(), 1);
    assert_eq!(
        transcribe_requests[0].header("x-loom-model"),
        Some("test-quick-deployment")
    );
    let body_text = transcribe_requests[0].body_text();
    assert!(body_text.contains("test-quick-deployment"));
    assert!(body_text.contains(&format!("{utterance_id}.wav")));
    assert!(body_text.contains("RIFF"));

    // Transcript list and snapshot expose immutable revision and queue entry.
    let list = ws
        .command_ok(Command::TranscriptList {
            utterance_id: utterance_id.clone(),
        })
        .await;
    assert_eq!(list["revisions"].as_array().unwrap().len(), 1);
    let quick_revision_id = list["revisions"][0]["revision_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(list["revisions"][0]["kind"], "quick_asr");
    assert_eq!(list["revisions"][0]["text"], "hello world");
    assert_eq!(list["selected_revision_id"], quick_revision_id);
    // Auto-started turn fails explicitly on the scripted model error and
    // cancels its active queue entry without touching history.
    let turn_failed = ws.wait_event(|e| e.event_type == "turn.failed").await;
    assert!(turn_failed.data["status"] == "failed");
    let snapshot = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snapshot["recent_utterances"][0]["selected_text"], "hello world");
    assert_eq!(snapshot["queue"][0]["state"], "cancelled");
    assert!(snapshot["active_turn"].is_null());
    assert_eq!(snapshot["bindings"][0]["surface_id"], "mic1");

    // Quality ASR creates a second immutable revision without changing selection.
    fake.set_transcribe(
        "Hello world!",
        json!({"service_ms": 25.0, "first_transcript_ms": 12.0}),
    );
    let quality = ws
        .command_ok(Command::TranscriptQuality {
            utterance_id: utterance_id.clone(),
            language: Some("en".to_string()),
        })
        .await;
    let quality_job_id = quality["job_id"].as_str().unwrap().to_string();
    let revised2 = ws
        .wait_event(|e| {
            e.event_type == "transcript.revised"
                && e.data["kind"] == "quality_asr"
                && e.data["job_id"].is_null()
                && e.session_id == "s1"
        })
        .await;
    assert_eq!(revised2.data["selected"], false);
    ws.wait_event(|e| e.event_type == "asr.completed" && e.data["job_id"] == quality_job_id)
        .await;
    let list = ws
        .command_ok(Command::TranscriptList {
            utterance_id: utterance_id.clone(),
        })
        .await;
    assert_eq!(list["revisions"].as_array().unwrap().len(), 2);
    let quality_revision_id = list["revisions"][1]["revision_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(list["revisions"][1]["kind"], "quality_asr");
    assert_eq!(list["revisions"][1]["text"], "Hello world!");
    assert_eq!(list["selected_revision_id"], quick_revision_id);
    assert_eq!(
        list["revisions"][1]["metadata"]["preset"],
        "test-quality-preset"
    );
    // Quality request used quality-asr deployment alias.
    let quality_req = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/audio/transcriptions")
        .last()
        .unwrap();
    assert_eq!(
        quality_req.header("x-loom-model"),
        Some("test-quality-deployment")
    );

    // Select quality revision -> selected pointer moves; context not dirty yet.
    let selected = ws
        .command_ok(Command::TranscriptSelect {
            utterance_id: utterance_id.clone(),
            revision_id: quality_revision_id.clone(),
        })
        .await;
    assert_eq!(selected["context_dirty"], false);
    assert_eq!(selected["revision"]["text"], "Hello world!");
    let revised3 = ws
        .wait_event(|e| {
            e.event_type == "transcript.revised"
                && e.data["selected"] == true
                && e.data["revision_id"] == quality_revision_id
        })
        .await;
    assert_eq!(revised3.data["context_dirty"], false);
    let snapshot = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snapshot["recent_utterances"][0]["selected_text"], "Hello world!");

    // Commit a turn referencing the utterance, then re-select quick revision:
    // context_dirty becomes true and rebuild-relevant event is logged.
    {
        let store = open_persona(&srv.paths, "alice").unwrap();
        store
            .commit_context_rev(CommitContextRequest {
                session_id: "s1".to_string(),
                kind: ContextRevisionKind::Turn,
                records: vec![HistoryRecord::turn(
                    "t1",
                    "hello world",
                    Some(utterance_id.clone()),
                    AssistantHistory::Speak {
                        text: "Hi!".to_string(),
                        close_audio: false,
                    },
                    Default::default(),
                )],
                token_count: Some(30),
                loom_checkpoint: Some("cp1".to_string()),
                metadata: Default::default(),
            })
            .unwrap();
    }
    let selected_quick = ws
        .command_ok(Command::TranscriptSelect {
            utterance_id: utterance_id.clone(),
            revision_id: quick_revision_id.clone(),
        })
        .await;
    assert_eq!(selected_quick["context_dirty"], true);
    let revised4 = ws
        .wait_event(|e| {
            e.event_type == "transcript.revised"
                && e.data["revision_id"] == quick_revision_id
                && e.data["context_dirty"] == true
        })
        .await;
    assert_eq!(revised4.data["context_dirty"], true);

    // Queue commands: enqueue with groups, coalesce, cancel group, cancel entry.
    // Use a separate utterance without a selected transcript so the M4 turn
    // loop does not immediately consume the queue entries.
    {
        let store = open_persona(&srv.paths, "alice").unwrap();
        store
            .create_utterance(NewUtterance::new("utt-queue", "s1"))
            .unwrap();
    }
    let e2 = ws
        .command_ok(Command::QueueEnqueue {
            utterance_id: "utt-queue".to_string(),
            kind: None,
            coalesce_group: Some("cg".to_string()),
            cancel_group: Some("cgc".to_string()),
        })
        .await;
    let e2_id = e2["entry_id"].as_str().unwrap().to_string();
    let e3 = ws
        .command_ok(Command::QueueEnqueue {
            utterance_id: "utt-queue".to_string(),
            kind: None,
            coalesce_group: Some("cg".to_string()),
            cancel_group: None,
        })
        .await;
    let e3_id = e3["entry_id"].as_str().unwrap().to_string();
    let e4 = ws
        .command_ok(Command::QueueEnqueue {
            utterance_id: "utt-queue".to_string(),
            kind: Some("utterance".to_string()),
            coalesce_group: None,
            cancel_group: Some("cgc".to_string()),
        })
        .await;
    let e4_id = e4["entry_id"].as_str().unwrap().to_string();
    let e5 = ws
        .command_ok(Command::QueueEnqueue {
            utterance_id: "utt-queue".to_string(),
            kind: Some("utterance".to_string()),
            coalesce_group: None,
            cancel_group: None,
        })
        .await;
    let e5_id = e5["entry_id"].as_str().unwrap().to_string();
    let coalesced = ws
        .command_ok(Command::QueueCoalesce {
            coalesce_group: "cg".to_string(),
            reason: Some("merge".to_string()),
            session_id: None,
        })
        .await;
    assert_eq!(coalesced.as_array().unwrap().len(), 1);
    assert_eq!(coalesced[0]["entry_id"], e3_id);
    assert_eq!(coalesced[0]["state"], "coalesced");
    assert_eq!(coalesced[0]["metadata"]["coalesced_into"], e2_id);
    ws.wait_event(|e| e.event_type == "utterance.coalesced").await;
    let cancelled = ws
        .command_ok(Command::QueueCancelGroup {
            cancel_group: "cgc".to_string(),
            reason: Some("cancel".to_string()),
            session_id: None,
        })
        .await;
    assert_eq!(cancelled.as_array().unwrap().len(), 2);
    let cancelled_ids: Vec<&str> = cancelled
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["entry_id"].as_str().unwrap())
        .collect();
    assert!(cancelled_ids.contains(&e2_id.as_str()));
    assert!(cancelled_ids.contains(&e4_id.as_str()));
    ws.wait_event(|e| e.event_type == "utterance.cancelled").await;
    let queue = ws.command_ok(Command::QueueList { session_id: None }).await;
    let entries = queue.as_array().unwrap();
    assert_eq!(entries.len(), 5);
    let snapshot = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snapshot["queue"][0]["state"], "cancelled");
    let (code, _) = ws
        .command_err(Command::QueueActivate { session_id: None })
        .await;
    assert_eq!(code, "no_transcript");
    let cancelled_entry = ws
        .command_ok(Command::QueueCancelEntry {
            entry_id: e5_id.clone(),
            reason: Some("user".to_string()),
        })
        .await;
    assert_eq!(cancelled_entry["state"], "cancelled");

    // Abort an in-flight capture: explicit event, aborted utterance, temp cleanup.
    let begin2 = ws
        .command_ok(Command::CaptureBegin {
            surface_id: "mic1".to_string(),
            sample_rate: 16000,
            channels: 1,
        })
        .await;
    let abort_id = begin2["utterance_id"].as_str().unwrap().to_string();
    ws.command_ok(Command::CaptureAppend {
        utterance_id: abort_id.clone(),
        pcm_base64: base64::engine::general_purpose::STANDARD.encode([1u8, 0, 2, 0]),
    })
    .await;
    let aborted = ws
        .command_ok(Command::CaptureAbort {
            utterance_id: abort_id.clone(),
            reason: Some("user".to_string()),
        })
        .await;
    assert_eq!(aborted["status"], "aborted");
    let ev = ws
        .wait_event(|e| e.event_type == "capture.aborted" && e.data["utterance_id"] == abort_id)
        .await;
    assert_eq!(ev.data["reason"], "user");
    let snapshot = ws.command_ok(Command::Snapshot).await;
    let aborted_utt = snapshot["recent_utterances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["utterance"]["utterance_id"] == abort_id)
        .unwrap();
    assert_eq!(aborted_utt["utterance"]["status"], "aborted");
    assert!(!srv
        .paths
        .persona_audio_dir("alice")
        .join(".tmp")
        .join(format!("{abort_id}.pcm"))
        .exists());
}

#[tokio::test]
async fn capture_timeout_disconnect_observer_and_attach_replay_gap() {
    let fake = FakeLoom::start();
    let options = GatewayOptions {
        capture_timeout: Duration::from_millis(80),
        ..Default::default()
    };
    let srv = start_gateway(&fake, options).await;
    let mut primary = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut primary, "alice", "s1").await;
    bind_surface(&mut primary, "mic1", "s1").await;
    primary.wait_event(|e| e.event_type == "surface.bound").await;

    // Observer on the same session (multiple attach/observe).
    let mut observer = TestWs::connect(srv.addr).await;
    observer.hello().await;
    let (obs_view, _, _) = observer.attach(Some("alice"), "s1", None).await;
    assert_eq!(obs_view.session_id, "s1");

    // Timeout produces explicit capture.timeout event and cleans up.
    let begin = primary
        .command_ok(Command::CaptureBegin {
            surface_id: "mic1".to_string(),
            sample_rate: 16000,
            channels: 1,
        })
        .await;
    let timeout_id = begin["utterance_id"].as_str().unwrap().to_string();
    primary.wait_event(|e| e.event_type == "capture.started").await;
    let ev = observer
        .wait_event(|e| e.event_type == "capture.timeout" && e.data["utterance_id"] == timeout_id)
        .await;
    assert_eq!(ev.data["reason"], "timeout");
    let snapshot = observer.command_ok(Command::Snapshot).await;
    assert!(snapshot["active_capture"].is_null());
    let aborted_utt = snapshot["recent_utterances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["utterance"]["utterance_id"] == timeout_id)
        .unwrap();
    assert_eq!(aborted_utt["utterance"]["status"], "aborted");
    assert!(!srv
        .paths
        .persona_audio_dir("alice")
        .join(".tmp")
        .join(format!("{timeout_id}.pcm"))
        .exists());

    // Disconnect of the capture owner aborts the capture explicitly.
    bind_surface(&mut primary, "mic2", "s1").await;
    primary.wait_event(|e| e.event_type == "surface.bound" && e.data["surface_id"] == "mic2").await;
    let begin = primary
        .command_ok(Command::CaptureBegin {
            surface_id: "mic2".to_string(),
            sample_rate: 16000,
            channels: 1,
        })
        .await;
    let disconnect_id = begin["utterance_id"].as_str().unwrap().to_string();
    primary
        .command_ok(Command::CaptureAppend {
            utterance_id: disconnect_id.clone(),
            pcm_base64: base64::engine::general_purpose::STANDARD.encode([1u8, 0, 2, 0]),
        })
        .await;
    drop(primary);
    let ev = observer
        .wait_event(|e| {
            e.event_type == "capture.disconnected"
                && e.data["utterance_id"] == disconnect_id
        })
        .await;
    assert_eq!(ev.data["reason"], "disconnect");
    let snapshot = observer.command_ok(Command::Snapshot).await;
    let disc_utt = snapshot["recent_utterances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["utterance"]["utterance_id"] == disconnect_id)
        .unwrap();
    assert_eq!(disc_utt["utterance"]["status"], "aborted");

    // Attach replay from since_rev; future since_rev yields explicit gap.
    let mut replayer = TestWs::connect(srv.addr).await;
    replayer.hello().await;
    let (view, replay, gap) = replayer.attach(None, "s1", Some(0)).await;
    assert!(!gap);
    assert_eq!(view.session_id, "s1");
    assert!(!replay.is_empty());
    assert_eq!(replay[0].rev, 1);
    let revs: Vec<u64> = replay.iter().map(|e| e.rev).collect();
    assert!(revs.windows(2).all(|w| w[0] < w[1]));

    let mut gap_ws = TestWs::connect(srv.addr).await;
    gap_ws.hello().await;
    let (_view, replay, gap) = gap_ws.attach(Some("alice"), "s1", Some(999_999)).await;
    assert!(gap);
    assert!(replay.is_empty());

    let mut fresh_ws = TestWs::connect(srv.addr).await;
    fresh_ws.hello().await;
    let (view, replay, gap) = fresh_ws.attach(Some("alice"), "s1", None).await;
    assert!(!gap);
    assert!(replay.is_empty());
    assert!(view.rev >= 1);
    assert!(view.last_events.len() <= 20);
}

#[tokio::test]
async fn session_switch_is_locked_and_surface_bound_and_rejects_active_capture() {
    let fake = FakeLoom::start();
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    let _ = ws
        .command_ok(Command::SessionCreate {
            persona_id: "alice".to_string(),
            session_id: "s2".to_string(),
            display_name: Some("S2".to_string()),
            kind: None,
            owned_chat_session_id: None,
            system_text: None,
            turn_suffix_text: None,
            metadata: None,
        })
        .await;
    let _ = ws
        .command_ok(Command::SessionCreate {
            persona_id: "alice".to_string(),
            session_id: "s3".to_string(),
            display_name: Some("S3".to_string()),
            kind: None,
            owned_chat_session_id: None,
            system_text: None,
            turn_suffix_text: None,
            metadata: None,
        })
        .await;
    bind_surface(&mut ws, "mic", "s1").await;
    ws.wait_event(|e| e.event_type == "surface.bound" && e.session_id == "s1").await;

    // Switching to another session via explicit locked command updates surface.
    let switched = ws
        .command_ok(Command::SessionSwitch {
            session_id: "s2".to_string(),
            persona_id: None,
            surface_id: Some("mic".to_string()),
        })
        .await;
    assert_eq!(switched["session_id"], "s2");
    assert_eq!(switched["bindings"][0]["surface_id"], "mic");
    assert_eq!(switched["bindings"][0]["bound_session_id"], "s2");
    let switched_events = switched["last_events"].as_array().unwrap();
    let switched_ev = switched_events
        .iter()
        .find(|e| e["type"] == "surface.switched")
        .expect("surface.switched in switch snapshot");
    assert_eq!(switched_ev["data"]["from_session_id"], "s1");
    assert_eq!(switched_ev["data"]["to_session_id"], "s2");

    // Connection is locked to s2: explicit session_id s1 is rejected; session
    // switch without surface still works.
    let locked = ws
        .command_with_context(None, Some("s1".to_string()), Command::Snapshot)
        .await;
    match locked {
        ServerMessage::Error { error, .. } => assert_eq!(error.code, "session_locked"),
        other => panic!("expected session_locked, got {other:?}"),
    }

    // Active capture on surface blocks a switch (no silent drop).
    let begin = ws
        .command_ok(Command::CaptureBegin {
            surface_id: "mic".to_string(),
            sample_rate: 16000,
            channels: 1,
        })
        .await;
    let capture_id = begin["utterance_id"].as_str().unwrap().to_string();
    ws.command_ok(Command::CaptureAppend {
        utterance_id: capture_id.clone(),
        pcm_base64: base64::engine::general_purpose::STANDARD.encode([1u8, 0, 2, 0]),
    })
    .await;
    let (code, message) = ws
        .command_err(Command::SessionSwitch {
            session_id: "s1".to_string(),
            persona_id: None,
            surface_id: Some("mic".to_string()),
        })
        .await;
    assert_eq!(code, "capture_active", "message: {message}");
    // Still attached to s2 and surface still bound to s2.
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["session_id"], "s2");
    assert_eq!(snap["bindings"][0]["bound_session_id"], "s2");
    ws.command_ok(Command::CaptureAbort {
        utterance_id: capture_id,
        reason: Some("test".to_string()),
    })
    .await;
    ws.wait_event(|e| e.event_type == "capture.aborted").await;
    let switched_back = ws
        .command_ok(Command::SessionSwitch {
            session_id: "s1".to_string(),
            persona_id: None,
            surface_id: Some("mic".to_string()),
        })
        .await;
    assert_eq!(switched_back["session_id"], "s1");
    assert_eq!(switched_back["bindings"][0]["bound_session_id"], "s1");

    // Fork/bootstrapped session plumbing via public protocol.
    let forked = ws
        .command_ok(Command::SessionFork {
            persona_id: "alice".to_string(),
            source_session_id: "s2".to_string(),
            new_session_id: "s2-fork".to_string(),
            display_name: Some("Fork".to_string()),
            context_rev: Some(0),
            system_text: None,
            turn_suffix_text: None,
            metadata: None,
        })
        .await;
    assert_eq!(forked["seed_kind"], "fork");
    assert_eq!(forked["parent_session_id"], "s2");
    let bootstrapped = ws
        .command_ok(Command::SessionBootstrap {
            persona_id: "alice".to_string(),
            new_session_id: "s2-boot".to_string(),
            display_name: Some("Boot".to_string()),
            kind: None,
            seed_kind: Some("context_blob".to_string()),
            summary_text: "summary seed".to_string(),
            system_text: None,
            turn_suffix_text: None,
            metadata: None,
        })
        .await;
    assert_eq!(bootstrapped["seed_kind"], "context_blob");
    assert_eq!(bootstrapped["context_rev"], 1);
    let _ = ws
        .command_ok(Command::SessionSwitch {
            session_id: "s2-boot".to_string(),
            persona_id: None,
            surface_id: None,
        })
        .await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["session_id"], "s2-boot");
    assert_eq!(snap["context_rev"], 1);
    // Binding a non-existent session is rejected.
    let (code, _) = ws
        .command_err(Command::SurfaceBind {
            surface_id: "mic".to_string(),
            modality: None,
            owner_agent: None,
            session_id: Some("missing".to_string()),
        })
        .await;
    assert_eq!(code, "not_found");
    let _ = ws.command_ok(Command::SurfaceList).await;
}

#[tokio::test]
async fn asr_jobs_timeout_cancel_and_failure_paths() {
    let fake = FakeLoom::start();
    fake.set_transcribe_delay(600);
    let options = GatewayOptions {
        asr_timeout: Duration::from_millis(100),
        ..Default::default()
    };
    let srv = start_gateway(&fake, options).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    bind_surface(&mut ws, "mic", "s1").await;
    ws.wait_event(|e| e.event_type == "surface.bound").await;

    // Upload a valid WAV; quick ASR job exceeds asr_timeout -> explicit failure.
    let pcm = vec![1u8, 0, 2, 0, 3, 0, 4, 0];
    let wav = encode_wav_pcm16(16000, 1, &pcm).unwrap();
    let uploaded = ws
        .command_ok(Command::CaptureUpload {
            surface_id: "mic".to_string(),
            audio_base64: base64::engine::general_purpose::STANDARD.encode(&wav),
            media_type: Some("audio/wav".to_string()),
            sample_rate: None,
            channels: None,
        })
        .await;
    let utt = uploaded["utterance"]["utterance_id"].as_str().unwrap().to_string();
    let job_id = uploaded["job_id"].as_str().unwrap().to_string();
    let ev = ws
        .wait_event(|e| e.event_type == "asr.failed" && e.data["job_id"] == job_id)
        .await;
    assert_eq!(ev.data["reason"], "timeout");
    let jobs = ws.command_ok(Command::AsrJobs { session_id: None }).await;
    let job = jobs
        .as_array()
        .unwrap()
        .iter()
        .find(|j| j["job_id"] == job_id)
        .unwrap();
    assert_eq!(job["status"], "failed");
    assert_eq!(job["error"], "timeout");
    let snap = ws.command_ok(Command::Snapshot).await;
    let utt_view = snap["recent_utterances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["utterance"]["utterance_id"] == utt)
        .unwrap();
    assert_eq!(utt_view["utterance"]["status"], "failed");
    assert!(utt_view["revisions"].as_array().unwrap().is_empty());

    // Cancel a running job before it times out (fresh gateway with longer timeout).
    let fake2 = FakeLoom::start();
    fake2.set_transcribe_delay(400);
    let srv2 = start_gateway(
        &fake2,
        GatewayOptions {
            asr_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    )
    .await;
    let mut ws2 = TestWs::connect(srv2.addr).await;
    let _ = setup_session(&mut ws2, "alice", "s1").await;
    bind_surface(&mut ws2, "mic", "s1").await;
    ws2.wait_event(|e| e.event_type == "surface.bound").await;
    let uploaded2 = ws2
        .command_ok(Command::CaptureUpload {
            surface_id: "mic".to_string(),
            audio_base64: base64::engine::general_purpose::STANDARD.encode(&wav),
            media_type: Some("audio/wav".to_string()),
            sample_rate: None,
            channels: None,
        })
        .await;
    let utt2 = uploaded2["utterance"]["utterance_id"].as_str().unwrap().to_string();
    let job2 = uploaded2["job_id"].as_str().unwrap().to_string();
    let cancelled = ws2
        .command_ok(Command::AsrCancel {
            job_id: job2.clone(),
            reason: Some("user cancel".to_string()),
        })
        .await;
    assert_eq!(cancelled["status"], "cancelled");
    let cancelled_ev = ws2
        .wait_event(|e| e.event_type == "asr.cancelled" && e.data["job_id"] == job2)
        .await;
    assert_eq!(cancelled_ev.data["reason"], "user cancel");
    // Wait past the fake transcribe delay: cancelled job must not commit a revision.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let list = ws2
        .command_ok(Command::TranscriptList {
            utterance_id: utt2.clone(),
        })
        .await;
    assert!(list["revisions"].as_array().unwrap().is_empty());
    let snap2 = ws2.command_ok(Command::Snapshot).await;
    let utt2_view = snap2["recent_utterances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["utterance"]["utterance_id"] == utt2)
        .unwrap();
    assert_eq!(utt2_view["utterance"]["status"], "interrupted");
    // Cancel of terminal job is an explicit invalid_state error.
    let (code, _) = ws2
        .command_err(Command::AsrCancel {
            job_id: job2,
            reason: None,
        })
        .await;
    assert_eq!(code, "invalid_state");

    // Backend failure maps to explicit asr.failed + utterance failed.
    let fake3 = FakeLoom::start();
    fake3.set_transcribe_error(
        503,
        json!({"error": {"message": "asr busy", "code": "UNAVAILABLE", "type": "loom_request_error"}}),
    );
    let srv3 = start_gateway(&fake3, GatewayOptions::default()).await;
    let mut ws3 = TestWs::connect(srv3.addr).await;
    let _ = setup_session(&mut ws3, "alice", "s1").await;
    bind_surface(&mut ws3, "mic", "s1").await;
    ws3.wait_event(|e| e.event_type == "surface.bound").await;
    let uploaded3 = ws3
        .command_ok(Command::CaptureUpload {
            surface_id: "mic".to_string(),
            audio_base64: base64::engine::general_purpose::STANDARD.encode(&wav),
            media_type: Some("audio/pcm".to_string()),
            sample_rate: Some(16000),
            channels: Some(1),
        })
        .await;
    let job3 = uploaded3["job_id"].as_str().unwrap().to_string();
    let failed = ws3
        .wait_event(|e| e.event_type == "asr.failed" && e.data["job_id"] == job3)
        .await;
    assert_eq!(failed.data["error_kind"], "unavailable");
    let jobs = ws3.command_ok(Command::AsrJobs { session_id: None }).await;
    assert_eq!(jobs[0]["status"], "failed");
}

#[tokio::test]
async fn sse_replays_and_streams_live_events() {
    let fake = FakeLoom::start();
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let client = reqwest::Client::new();
    let base = format!("http://{}", srv.addr);
    let post = |body: Value| {
        let client = client.clone();
        let url = format!("{base}/v1/protocol");
        async move { client.post(url).json(&body).send().await.unwrap() }
    };
    post(json!({"type":"command","v":1,"request_id":"r1",
        "command":{"command":"persona_create","persona_id":"alice"}}))
    .await;
    post(json!({"type":"command","v":1,"request_id":"r2",
        "command":{"command":"session_create","persona_id":"alice","session_id":"s1"}}))
    .await;

    let resp = client
        .get(format!(
            "{base}/v1/events?persona_id=alice&session_id=s1&since_rev=0"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers().get("content-type").unwrap().to_str().unwrap(),
        "text/event-stream"
    );
    let mut stream = resp.bytes_stream();
    let mut buffer = String::new();

    // Replay includes session.created.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !buffer.contains("session.created") {
        let chunk = timeout(deadline - tokio::time::Instant::now(), stream.next())
            .await
            .expect("replay timeout")
            .expect("stream ended")
            .expect("stream error");
        buffer.push_str(&String::from_utf8_lossy(&chunk));
    }
    assert!(buffer.contains("data: {"));

    // Live event: bind a surface through the public protocol while SSE is open.
    post(json!({
        "type": "command", "v": 1, "request_id": "r3",
        "persona_id": "alice", "session_id": "s1",
        "command": {"command": "surface_bind", "surface_id": "mic1",
                    "modality": "utturn", "owner_agent": "sse-test"}
    }))
    .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !buffer.contains("surface.bound") {
        let chunk = timeout(deadline - tokio::time::Instant::now(), stream.next())
            .await
            .expect("live event timeout")
            .expect("stream ended")
            .expect("stream error");
        buffer.push_str(&String::from_utf8_lossy(&chunk));
    }
    // Parse a data line as a valid SessionEvent envelope.
    let line = buffer
        .lines()
        .find(|l| l.starts_with("data: ") && l.contains("surface.bound"))
        .unwrap();
    let event: SessionEvent = serde_json::from_str(line.trim_start_matches("data: ")).unwrap();
    assert_eq!(event.session_id, "s1");
    assert_eq!(event.event_type, "surface.bound");
    assert_eq!(event.v, 1);
    drop(stream);

    // Future since_rev is an explicit gap error.
    let resp = client
        .get(format!(
            "{base}/v1/events?persona_id=alice&session_id=s1&since_rev=999999"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 404);
    let value: Value = resp.json().await.unwrap();
    assert_eq!(value["error"]["code"], "gap");
}

#[tokio::test]
async fn unix_socket_protocol_parity() {
    let fake = FakeLoom::start();
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let socket_path = srv.paths.socket_path();
    let listener = bind_unix_listener(&socket_path).unwrap();
    let mode = std::fs::metadata(&socket_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    let shutdown = CancelToken::new();
    let shutdown_clone = shutdown.clone();
    let gw = std::sync::Arc::clone(&srv.gateway);
    tokio::spawn(async move {
        let _ = serve_unix(gw, listener, shutdown_clone).await;
    });
    let stream = UnixStream::connect(&socket_path).await.unwrap();
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    async fn send_line(write_half: &mut tokio::net::unix::OwnedWriteHalf, message: Value) {
        let mut line = serde_json::to_string(&message).unwrap();
        line.push('\n');
        write_half.write_all(line.as_bytes()).await.unwrap();
        write_half.flush().await.unwrap();
    }
    async fn read_message(
        reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    ) -> ServerMessage {
        let mut line = String::new();
        timeout(Duration::from_secs(5), reader.read_line(&mut line))
            .await
            .expect("unix read timeout")
            .unwrap();
        serde_json::from_str::<ServerMessage>(&line).unwrap()
    }

    send_line(&mut write_half, json!({"type":"hello","v":1,"client":"unix-test"})).await;
    let msg = read_message(&mut reader).await;
    assert!(matches!(msg, ServerMessage::Hello { .. }));

    send_line(&mut write_half, json!({"type":"command","v":1,"request_id":"u1",
        "command":{"command":"persona_create","persona_id":"alice"}}))
    .await;
    let msg = read_message(&mut reader).await;
    assert!(matches!(msg, ServerMessage::Result { .. }));

    send_line(&mut write_half, json!({"type":"command","v":1,"request_id":"u2",
        "command":{"command":"session_create","persona_id":"alice","session_id":"s1"}}))
    .await;
    let msg = read_message(&mut reader).await;
    assert!(matches!(msg, ServerMessage::Result { .. }));

    send_line(&mut write_half, json!({"type":"attach","v":1,"request_id":"u3",
        "persona_id":"alice","session_id":"s1"}))
    .await;
    // Skip any event frames before the attached response.
    let attached = loop {
        match read_message(&mut reader).await {
            ServerMessage::Event { .. } => continue,
            other => break other,
        }
    };
    match attached {
        ServerMessage::Attached { view, gap, .. } => {
            assert_eq!(view.session_id, "s1");
            assert!(!gap);
        }
        other => panic!("expected attached, got {other:?}"),
    }
    send_line(&mut write_half, json!({"type":"command","v":1,"request_id":"u4",
        "command":{"command":"snapshot"}}))
    .await;
    let msg = read_message(&mut reader).await;
    match msg {
        ServerMessage::Result { result, .. } => assert_eq!(result["session_id"], "s1"),
        other => panic!("expected result, got {other:?}"),
    }
    // Bad line produces typed protocol error.
    write_half.write_all(b"not json\n").await.unwrap();
    write_half.flush().await.unwrap();
    let msg = read_message(&mut reader).await;
    assert!(matches!(
        msg,
        ServerMessage::Error { error, .. } if error.code == "bad_request"
    ));
    shutdown.cancel();
    let _ = tokio::fs::remove_file(&socket_path).await;
    let _ = &srv.gateway;
}
