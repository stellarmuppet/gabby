// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use gabby::config::{GabbyConfig, GabbyPaths, JsonlLogger, ModelAlias};
use gabby::daemons::{
    encode_wav_pcm16, serve_http, Gateway, GatewayOptions, COMPACTION_INSTRUCTION,
    EXTENSION_INSTRUCTION, EXTENSION_USER_PROMPT,
};
use gabby::loom::{CancelToken, FakeChatResponse, FakeLoom, FakeWrite, LoomHttpClient};
use gabby::protocol::records::SessionEvent;
use gabby::protocol::view::SessionView;
use gabby::protocol::wire::{
    ClientMessage, Command, ServerMessage, PROTOCOL_VERSION,
};
use gabby::store::open_persona;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::WebSocketStream;

const CHAT_MODEL: &str = "test-chat-deployment";

fn test_config(base_url: &str) -> GabbyConfig {
    let mut config = GabbyConfig::default();
    config.loom.endpoint = base_url.to_string();
    for (alias, deployment, preset) in [
        ("chat", CHAT_MODEL, "test-chat-preset"),
        ("quick-asr", "test-quick-deployment", "test-quick-preset"),
        ("quality-asr", "test-quality-deployment", "test-quality-preset"),
        ("tts", "test-tts-deployment", "test-tts-preset"),
    ] {
        let mut attributes = serde_json::Map::new();
        if alias == "tts" {
            attributes.insert("voice".to_string(), json!("test-voice"));
        }
        config.aliases.insert(
            alias.to_string(),
            ModelAlias {
                deployment: deployment.to_string(),
                preset: preset.to_string(),
                endpoint: None,
                attributes,
            },
        );
    }
    config
}

struct TestServer {
    addr: SocketAddr,
    paths: GabbyPaths,
    _shutdown: CancelToken,
    _tmp: TempDir,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self._shutdown.cancel();
    }
}

async fn start_gateway(fake: &FakeLoom, options: GatewayOptions) -> TestServer {
    start_gateway_with_voice(fake, options, true).await
}

async fn start_gateway_with_voice(
    fake: &FakeLoom,
    options: GatewayOptions,
    voice: bool,
) -> TestServer {
    let tmp = TempDir::new().unwrap();
    let paths = GabbyPaths::new(tmp.path().join("home"));
    paths.ensure_layout().unwrap();
    let mut config = test_config(&fake.base_url());
    if !voice {
        config.aliases.get_mut("tts").unwrap().attributes.clear();
    }
    let client = Arc::new(LoomHttpClient::from_config(&config).unwrap());
    let logger = Arc::new(JsonlLogger::open(&paths.daemon_log()).unwrap());
    let gateway = Gateway::new(paths.clone(), config, client, Some(logger), options).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = CancelToken::new();
    let shutdown_clone = shutdown.clone();
    tokio::spawn(async move {
        let _ = serve_http(gateway, listener, shutdown_clone).await;
    });
    TestServer {
        addr,
        paths,
        _shutdown: shutdown,
        _tmp: tmp,
    }
}

async fn start_gateway_with_config(
    fake: &FakeLoom,
    options: GatewayOptions,
    mut config: GabbyConfig,
) -> TestServer {
    let tmp = TempDir::new().unwrap();
    let paths = GabbyPaths::new(tmp.path().join("home"));
    paths.ensure_layout().unwrap();
    config.loom.endpoint = fake.base_url();
    let client = Arc::new(LoomHttpClient::from_config(&config).unwrap());
    let logger = Arc::new(JsonlLogger::open(&paths.daemon_log()).unwrap());
    let gateway = Gateway::new(paths.clone(), config, client, Some(logger), options).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = CancelToken::new();
    let shutdown_clone = shutdown.clone();
    tokio::spawn(async move {
        let _ = serve_http(gateway, listener, shutdown_clone).await;
    });
    TestServer {
        addr,
        paths,
        _shutdown: shutdown,
        _tmp: tmp,
    }
}

fn compaction_config(base_url: &str) -> GabbyConfig {
    let mut config = test_config(base_url);
    config.context.max_tokens = 1000;
    config.context.soft_ratio = 0.8;
    config.context.hard_ratio = 0.9;
    config.context.output_headroom_tokens = 0;
    config
}

fn compaction_plan(summary: &str, delay_ms: u64) -> FakeChatResponse {
    let args = serde_json::to_string(&json!({"summary_text": summary})).unwrap();
    let mut writes = vec![FakeWrite::data_json(&chunk(
        json!({"role": "assistant"}),
        None,
    ))];
    let calls = json!([{
        "index": 0,
        "id": "call-compact",
        "type": "function",
        "function": {"name": "compaction.commit", "arguments": args}
    }]);
    let call_chunk = FakeWrite::data_json(&chunk(json!({"tool_calls": calls}), None));
    if delay_ms > 0 {
        writes.push(FakeWrite::delayed(call_chunk.bytes, delay_ms));
    } else {
        writes.push(call_chunk);
    }
    writes.push(FakeWrite::data_json(&chunk(json!({}), Some("tool_calls"))));
    writes.push(FakeWrite::data_json(&usage_chunk(30, 6)));
    writes.push(FakeWrite::done());
    FakeChatResponse::sse(writes)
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
        let wait = if std::env::var("GABBY_TEST_SLOW").is_ok() {
            Duration::from_secs(20)
        } else {
            Duration::from_secs(5)
        };
        loop {
            let msg = timeout(wait, self.ws.next())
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

    async fn request_raw(&mut self, message: ClientMessage, request_id: &str) -> ServerMessage {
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

    async fn command_raw(&mut self, command: Command) -> ServerMessage {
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

    async fn command_ok(&mut self, command: Command) -> Value {
        match self.command_raw(command).await {
            ServerMessage::Result { result, .. } => result,
            other => panic!("expected command result, got {other:?}"),
        }
    }

    async fn command_err(&mut self, command: Command) -> (String, String) {
        match self.command_raw(command).await {
            ServerMessage::Error { error, .. } => (error.code, error.message),
            other => panic!("expected command error, got {other:?}"),
        }
    }

    async fn hello(&mut self) {
        self.send_message(&ClientMessage::Hello {
            v: PROTOCOL_VERSION,
            client: Some("turn-test".to_string()),
        })
        .await;
        loop {
            match self.recv_raw().await {
                ServerMessage::Hello { .. } => break,
                ServerMessage::Event { .. } => continue,
                other => panic!("unexpected before hello: {other:?}"),
            }
        }
    }

    async fn reattach(&mut self, persona_id: &str, session_id: &str) -> SessionView {
        let rid = self.next_request_id("attach");
        let msg = self
            .request_raw(
                ClientMessage::Attach {
                    v: PROTOCOL_VERSION,
                    request_id: rid.clone(),
                    persona_id: Some(persona_id.to_string()),
                    session_id: session_id.to_string(),
                    since_rev: None,
                },
                &rid,
            )
            .await;
        match msg {
            ServerMessage::Attached { view, .. } => view,
            other => panic!("expected attached, got {other:?}"),
        }
    }

    async fn wait_event<F>(&mut self, predicate: F) -> SessionEvent
    where
        F: Fn(&SessionEvent) -> bool,
    {
        loop {
            // Live playback events and log events interleave, so searches
            // scan the full received event list rather than a monotonic cursor.
            if let Some(pos) = self.events.iter().position(|e| predicate(e)) {
                let event = self.events[pos].clone();
                self.event_cursor = self.event_cursor.max(pos + 1);
                return event;
            }
            let msg = self.recv_raw().await;
            if !matches!(msg, ServerMessage::Event { .. }) {
                self.buffered.push(msg);
            }
        }
    }

    fn seen_event<F>(&self, predicate: F) -> Option<SessionEvent>
    where
        F: Fn(&SessionEvent) -> bool,
    {
        self.events.iter().find(|e| predicate(e)).cloned()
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
            system_text: Some("You are Gabby.".to_string()),
            turn_suffix_text: Some("Keep replies short.".to_string()),
            metadata: None,
        })
        .await;
    let (view, _, _) = {
        let rid = ws.next_request_id("attach");
        let msg = ws
            .request_raw(
                ClientMessage::Attach {
                    v: PROTOCOL_VERSION,
                    request_id: rid.clone(),
                    persona_id: Some(persona.to_string()),
                    session_id: session.to_string(),
                    since_rev: None,
                },
                &rid,
            )
            .await;
        match msg {
            ServerMessage::Attached { view, replay, gap, .. } => (view, replay, gap),
            other => panic!("expected attached, got {other:?}"),
        }
    };
    ws.command_ok(Command::SurfaceBind {
        surface_id: "mic".to_string(),
        modality: Some("utturn".to_string()),
        owner_agent: Some("turn-test".to_string()),
        session_id: Some(session.to_string()),
    })
    .await;
    view
}

fn chunk(delta: Value, finish: Option<&str>) -> Value {
    let mut choice = json!({"index": 0, "delta": delta, "logprobs": null});
    if let Some(reason) = finish {
        choice["finish_reason"] = json!(reason);
    }
    json!({
        "id": "fake-chat-1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": CHAT_MODEL,
        "choices": [choice],
        "usage": null,
    })
}

fn usage_chunk(prompt: u64, completion: u64) -> Value {
    json!({
        "id": "fake-chat-1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": CHAT_MODEL,
        "choices": [],
        "usage": {
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "total_tokens": prompt + completion,
            "prompt_tokens_details": {"cached_tokens": 2}
        },
        "timings": {
            "cache_n": 2,
            "prompt_n": prompt.saturating_sub(2),
            "prompt_ms": 1.0,
            "predicted_n": completion,
            "predicted_ms": 2.0,
            "queue_ms": 0.1
        }
    })
}

fn content_plan(content_parts: &[&str]) -> FakeChatResponse {
    let mut writes = vec![FakeWrite::data_json(&chunk(
        json!({"role": "assistant"}),
        None,
    ))];
    for part in content_parts {
        writes.push(FakeWrite::data_json(&chunk(json!({"content": part}), None)));
    }
    writes.push(FakeWrite::data_json(&chunk(json!({}), Some("stop"))));
    writes.push(FakeWrite::data_json(&usage_chunk(20, 4)));
    writes.push(FakeWrite::done());
    FakeChatResponse::sse(writes)
}

fn delayed_plan(content: &str, delay_ms: u64) -> FakeChatResponse {
    let mut writes = vec![FakeWrite::data_json(&chunk(
        json!({"role": "assistant"}),
        None,
    ))];
    let chunk_bytes = FakeWrite::data_json(&chunk(json!({"content": content}), None));
    writes.push(FakeWrite::delayed(chunk_bytes.bytes, delay_ms));
    writes.push(FakeWrite::data_json(&chunk(json!({}), Some("stop"))));
    writes.push(FakeWrite::data_json(&usage_chunk(20, 4)));
    writes.push(FakeWrite::done());
    FakeChatResponse::sse(writes)
}

fn tool_plan(content_before: Option<&str>, calls: &[(&str, &str, &str)]) -> FakeChatResponse {
    let mut writes = vec![FakeWrite::data_json(&chunk(
        json!({"role": "assistant"}),
        None,
    ))];
    if let Some(content) = content_before {
        writes.push(FakeWrite::data_json(&chunk(
            json!({"content": content}),
            None,
        )));
    }
    let tool_calls: Vec<Value> = calls
        .iter()
        .enumerate()
        .map(|(i, (id, name, args))| {
            json!({
                "index": i,
                "id": id,
                "type": "function",
                "function": {"name": name, "arguments": args}
            })
        })
        .collect();
    writes.push(FakeWrite::data_json(&chunk(
        json!({"tool_calls": tool_calls}),
        None,
    )));
    writes.push(FakeWrite::data_json(&chunk(json!({}), Some("tool_calls"))));
    writes.push(FakeWrite::data_json(&usage_chunk(30, 5)));
    writes.push(FakeWrite::done());
    FakeChatResponse::sse(writes)
}

fn ack_plan() -> FakeChatResponse {
    content_plan(&["<context-ack/>"])
}

fn read_history(srv: &TestServer, persona: &str, session: &str) -> String {
    std::fs::read_to_string(srv.paths.session_history_path(persona, session))
        .unwrap_or_default()
}

fn read_session_metadata_readonly(paths: &GabbyPaths, persona: &str, session: &str) -> Value {
    let conn = rusqlite::Connection::open_with_flags(
        paths.persona_db(persona),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    let raw: String = conn
        .query_row(
            "SELECT metadata_json FROM sessions WHERE session_id = ?1",
            rusqlite::params![session],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

fn read_surface_bound_readonly(paths: &GabbyPaths, persona: &str, surface: &str) -> Option<String> {
    let conn = rusqlite::Connection::open_with_flags(
        paths.persona_db(persona),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    conn.query_row(
        "SELECT bound_session_id FROM surfaces WHERE surface_id = ?1",
        rusqlite::params![surface],
        |row| row.get(0),
    )
    .unwrap()
}

fn read_session_log(srv: &TestServer, persona: &str, session: &str) -> String {
    std::fs::read_to_string(srv.paths.session_log_path(persona, session)).unwrap_or_default()
}

#[tokio::test]
async fn turn_text_speak_controls_extension_tts_and_history_exclusion() {
    let fake = FakeLoom::start();
    fake.set_speech_pcm(vec![0u8, 0, 1, 0, 2, 0, 3, 0]);
    // Split control markup across content deltas to exercise the inner codec.
    fake.push_chat(content_plan(&[
        "Hello ",
        "there <voice id=\"v2\"",
        " speed=\"1.1\"/>",
        "<feedback id=\"thinking\" channels=\"displayed\"/>",
        "<earcon id=\"ack\"/>",
        "<close-audio/>",
    ]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;

    let submitted = ws
        .command_ok(Command::TurnText {
            text: "hi".to_string(),
            surface_id: Some("mic".to_string()),
            coalesce_group: None,
            cancel_group: None,
        })
        .await;
    assert!(submitted["utterance"]["utterance_id"].as_str().unwrap().starts_with("utt-"));
    assert_eq!(submitted["revision"]["kind"], "agent_correction");
    assert_eq!(submitted["revision"]["metadata"]["origin"], "user_text");
    assert_eq!(submitted["revision"]["source_model"], "user");
    assert_eq!(submitted["revision"]["text"], "hi");

    let feedback = ws
        .wait_event(|e| e.event_type == "feedback.cue" && e.data["cue_id"] == "thinking")
        .await;
    assert_eq!(feedback.data["source"], "model");
    assert_eq!(feedback.data["channels"], "displayed");
    assert_eq!(feedback.data["spoken_text"], "Still thinking");
    assert_eq!(feedback.data["ephemeral"], true);
    ws.wait_event(|e| e.event_type == "earcon.play" && e.data["id"] == "ack")
        .await;
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    assert_eq!(final_ev.data["outcome_kind"], "speak");
    assert_eq!(final_ev.data["outcome"]["kind"], "speak");
    assert_eq!(final_ev.data["outcome"]["text"], "Hello there");
    assert_eq!(final_ev.data["close_audio"], true);
    assert_eq!(final_ev.data["voice"]["id"], "v2");
    assert_eq!(final_ev.data["voice"]["speed"], 1.1);
    assert_eq!(final_ev.data["speech_plan"]["alias"], "tts");
    assert_eq!(final_ev.data["speech_plan"]["input"], "Hello there");
    assert_eq!(final_ev.data["speech_plan"]["voice"]["id"], "v2");

    let pb_started = ws
        .wait_event(|e| e.event_type == "playback.started" && e.data["kind"] == "response")
        .await;
    assert_eq!(pb_started.data["alias"], "tts");
    assert_eq!(pb_started.data["sample_rate"], 24000);
    let pb_audio = ws
        .wait_event(|e| e.event_type == "playback.audio" && e.data["kind"] == "response")
        .await;
    assert_eq!(
        pb_audio.data["pcm_base64"].as_str().unwrap(),
        base64::engine::general_purpose::STANDARD.encode([0u8, 0, 1, 0, 2, 0, 3, 0])
    );
    ws.wait_event(|e| e.event_type == "playback.finished" && e.data["kind"] == "response")
        .await;
    ws.wait_event(|e| e.event_type == "context.committed" && e.data["context_rev"] == 1)
        .await;
    ws.wait_event(|e| e.event_type == "checkpoint.pinned").await;
    ws.wait_event(|e| e.event_type == "turn.completed").await;

    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["active_turn"].is_null());
    assert_eq!(snap["queue"][0]["state"], "done");
    assert!(snap["loom_checkpoint"]
        .as_str()
        .unwrap()
        .ends_with("-r1"));
    assert_eq!(snap["last_context_tokens"], 46);

    // Canonical history contains only corrected transcript + final response.
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 1);
    let record: Value = serde_json::from_str(history_text.lines().next().unwrap()).unwrap();
    assert_eq!(record["type"], "turn");
    assert_eq!(record["user_text"], "hi");
    assert_eq!(record["assistant"]["kind"], "speak");
    assert_eq!(record["assistant"]["text"], "Hello there");
    assert_eq!(record["assistant"]["close_audio"], true);
    for forbidden in [
        "<",
        ">",
        "context-ack",
        "silent-response",
        "Keep replies short.",
        EXTENSION_INSTRUCTION,
        "Control channel",
        "Turn signal",
        "reasoning",
    ] {
        assert!(
            !history_text.contains(forbidden),
            "history leaked {forbidden:?}: {history_text}"
        );
    }
    let snapshot_path = srv
        .paths
        .session_snapshot_path("alice", "s1", 1);
    assert_eq!(std::fs::read_to_string(snapshot_path).unwrap(), history_text);

    // Session event ledger never contains raw control markup or ephemeral
    // instructions/reasoning/tool scratch.
    let log_text = read_session_log(&srv, "alice", "s1");
    for forbidden in [
        "<voice",
        "<feedback",
        "<earcon",
        "<close-audio",
        "<silent-response",
        "<context-ack",
        "context-ack",
        "Control channel (v1)",
        "Keep replies short.",
        EXTENSION_INSTRUCTION,
    ] {
        assert!(
            !log_text.contains(forbidden),
            "session log leaked {forbidden:?}"
        );
    }
    for ev in &ws.events {
        if ev.event_type == "response.final" || ev.event_type == "turn.phase" || ev.event_type == "turn.usage" {
            let text = serde_json::to_string(&ev.data).unwrap();
            assert!(!text.contains("<voice") && !text.contains("<context-ack"), "{text}");
        }
    }

    // Fake Loom saw structured prompt boundaries, full canonical history,
    // tools, stateless token count, extension ack request, and TTS body.
    let requests = fake.requests();
    let chat_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .collect();
    assert_eq!(chat_requests.len(), 2, "turn + extension ack");
    for req in &chat_requests {
        assert_eq!(req.header("x-loom-session"), Some("gabby-alice--s1"));
        assert_eq!(req.header("x-loom-checkpoint"), None);
    }
    let first_body = chat_requests[0].json_body();
    let messages = first_body["messages"].as_array().unwrap();
    let roles: Vec<&str> = messages
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        vec!["system", "developer", "developer", "developer", "user"]
    );
    assert_eq!(messages[0]["content"], "You are Gabby.");
    assert_eq!(messages[1]["content"], "Keep replies short.");
    assert!(messages[2]["content"]
        .as_str()
        .unwrap()
        .starts_with("Control channel (v1):"));
    assert!(messages[3]["content"]
        .as_str()
        .unwrap()
        .starts_with("Turn signal (JSON):"));
    assert_eq!(messages[4]["content"], "hi");
    let tool_names: Vec<&str> = first_body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["function"]["name"].as_str().unwrap())
        .collect();
    assert!(tool_names.contains(&"utterance.quality_transcribe"));
    assert!(tool_names.contains(&"utterance.revise_transcript"));
    assert!(tool_names.contains(&"session.switch"));
    assert!(tool_names.contains(&"feedback.emit"));
    assert!(tool_names.contains(&"earcon.play"));
    assert!(tool_names.contains(&"turn.finish"));
    assert_eq!(first_body["stream"], true);

    let extension_body = chat_requests[1].json_body();
    let ext_messages = extension_body["messages"].as_array().unwrap();
    assert!(extension_body["tools"].is_null() || extension_body.get("tools").is_none());
    assert_eq!(extension_body["enable_thinking"], false);
    let ext_roles: Vec<&str> = ext_messages
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        ext_roles,
        vec![
            "system", "user", "assistant", "developer", "developer", "user"
        ]
    );
    assert_eq!(ext_messages[1]["content"], "hi");
    assert_eq!(ext_messages[2]["content"], "Hello there");
    assert!(ext_messages[3]["content"]
        .as_str()
        .unwrap()
        .starts_with("Control channel (v1):"));
    assert_eq!(ext_messages[4]["content"], EXTENSION_INSTRUCTION);
    assert_eq!(ext_messages[5]["content"], EXTENSION_USER_PROMPT);

    let token_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.path == "/v1/chat/completions/input_tokens")
        .collect();
    // Exact token counts: before-turn planned shape + after-commit canonical
    // budget evaluation (both stateless: no session/checkpoint headers).
    assert_eq!(token_requests.len(), 2);
    for token_request in &token_requests {
        assert_eq!(token_request.header("x-loom-session"), None);
        assert_eq!(token_request.header("x-loom-checkpoint"), None);
    }

    let speech_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.path == "/v1/audio/speech")
        .collect();
    assert_eq!(speech_requests.len(), 1);
    let speech_body = speech_requests[0].json_body();
    assert_eq!(speech_body["model"], "test-tts-deployment");
    assert_eq!(speech_body["input"], "Hello there");
    assert_eq!(speech_body["voice"], "v2");
    assert_eq!(speech_body["speed"], 1.1);
    assert_eq!(speech_body["stream_format"], "sse");

    let checkpoint_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.path.starts_with("/v1/checkpoints/"))
        .collect();
    assert_eq!(checkpoint_requests.len(), 1);
    assert!(checkpoint_requests[0].path.ends_with("-r1"));
    assert_eq!(
        checkpoint_requests[0].header("x-loom-model"),
        Some(CHAT_MODEL)
    );
}

#[tokio::test]
async fn turn_silence_earcon_close_audio_has_no_tts() {
    let fake = FakeLoom::start();
    fake.push_chat(content_plan(&[
        "<silent-response/>",
        "<close-audio/>",
        "<earcon id=\"done\"/>",
    ]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "quiet please".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    assert_eq!(final_ev.data["outcome_kind"], "silence");
    assert_eq!(final_ev.data["outcome"]["kind"], "silence");
    assert_eq!(final_ev.data["close_audio"], true);
    assert!(final_ev.data["speech_plan"].is_null());
    ws.wait_event(|e| e.event_type == "earcon.play" && e.data["id"] == "done")
        .await;
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    assert!(ws
        .seen_event(|e| e.event_type == "playback.started" && e.data["kind"] == "response")
        .is_none());
    let speech_requests = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/audio/speech")
        .count();
    assert_eq!(speech_requests, 0);

    let history_text = read_history(&srv, "alice", "s1");
    let record: Value = serde_json::from_str(history_text.lines().next().unwrap()).unwrap();
    assert_eq!(record["user_text"], "quiet please");
    assert_eq!(record["assistant"]["kind"], "silence");
    assert_eq!(record["assistant"]["close_audio"], true);
    assert!(!history_text.contains("<") && !history_text.contains(">"));

    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["active_turn"].is_null());
}

#[tokio::test]
async fn utturn_capture_auto_turn_tool_loop_quality_revise_and_ephemeral_exclusion() {
    let fake = FakeLoom::start();
    fake.set_transcribe("hello world", json!({"service_ms": 8.0}));
    fake.set_speech_pcm(vec![5u8, 0, 6, 0]);
    // Plan 1: model requests quality transcription (with an intermediate cue).
    fake.push_chat(tool_plan(
        Some("<feedback id=\"working\" channels=\"both\"/>"),
        &[("call-q", "utterance.quality_transcribe", "{}")],
    ));
    // Plan 2: revise transcript + ephemeral cues + unknown tool error result.
    fake.push_chat(tool_plan(
        None,
        &[
            ("call-r", "utterance.revise_transcript", "{\"text\":\"Hello, world!\"}"),
            ("call-f", "feedback.emit", "{\"id\":\"thinking\",\"channels\":\"displayed\"}"),
            ("call-e", "earcon.play", "{\"id\":\"ack\"}"),
            ("call-x", "does.not_exist", "{\"x\":1}"),
        ],
    ));
    // Plan 3: final response using corrected transcript.
    fake.push_chat(content_plan(&["You said: Hello, world!"]));
    // Plan 4: extension ack.
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;

    let pcm = vec![1u8, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0];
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
    let utterance_id = uploaded["utterance"]["utterance_id"].as_str().unwrap().to_string();

    // Quick ASR completes and automatically starts the utturn turn loop.
    ws.wait_event(|e| e.event_type == "asr.completed" && e.data["alias"] == "quick-asr")
        .await;
    let quality_started = ws
        .wait_event(|e| {
            e.event_type == "tool.started" && e.data["tool"] == "utterance.quality_transcribe"
        })
        .await;
    assert_eq!(quality_started.data["call_id"], "call-q");
    let quality_finished = ws
        .wait_event(|e| {
            e.event_type == "tool.finished" && e.data["tool"] == "utterance.quality_transcribe"
        })
        .await;
    assert_eq!(quality_finished.data["status"], "ok");
    assert_eq!(quality_finished.data["result"]["selected"], true);
    assert_eq!(quality_finished.data["result"]["text"], "hello world");
    let quality_rev_id = quality_finished.data["result"]["revision_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Intermediate feedback cue event and TTS feedback playback.
    let working = ws
        .wait_event(|e| e.event_type == "feedback.cue" && e.data["cue_id"] == "working")
        .await;
    assert_eq!(working.data["source"], "model");
    assert_eq!(working.data["channels"], "both");

    ws.wait_event(|e| e.event_type == "tool.finished" && e.data["tool"] == "utterance.revise_transcript")
        .await;
    ws.wait_event(|e| e.event_type == "tool.finished" && e.data["tool"] == "feedback.emit")
        .await;
    ws.wait_event(|e| e.event_type == "tool.finished" && e.data["tool"] == "earcon.play")
        .await;
    let unknown = ws
        .wait_event(|e| e.event_type == "tool.finished" && e.data["tool"] == "does.not_exist")
        .await;
    assert_eq!(unknown.data["status"], "error");
    assert_eq!(unknown.data["result"]["ok"], false);
    assert_eq!(unknown.data["result"]["error"]["code"], "unknown_tool");
    ws.wait_event(|e| e.event_type == "earcon.play" && e.data["id"] == "ack")
        .await;

    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    assert_eq!(final_ev.data["outcome"]["text"], "You said: Hello, world!");
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["active_turn"].is_null());

    // Transcript revisions are immutable and append-only; selected transcript
    // at commit is the agent correction.
    let list = ws
        .command_ok(Command::TranscriptList {
            utterance_id: utterance_id.clone(),
        })
        .await;
    let revisions = list["revisions"].as_array().unwrap();
    let kinds: Vec<&str> = revisions
        .iter()
        .map(|r| r["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, vec!["quick_asr", "quality_asr", "agent_correction"]);
    assert!(revisions.iter().any(|r| r["revision_id"] == quality_rev_id));
    let selected_id = list["selected_revision_id"].as_str().unwrap();
    let selected = revisions
        .iter()
        .find(|r| r["revision_id"] == selected_id)
        .unwrap();
    assert_eq!(selected["kind"], "agent_correction");
    assert_eq!(selected["text"], "Hello, world!");

    let history_text = read_history(&srv, "alice", "s1");
    let record: Value = serde_json::from_str(history_text.lines().next().unwrap()).unwrap();
    assert_eq!(record["user_text"], "Hello, world!");
    assert_eq!(record["assistant"]["text"], "You said: Hello, world!");
    for forbidden in [
        "<",
        ">",
        "does.not_exist",
        "utterance.quality_transcribe",
        "reasoning",
        "Control channel",
    ] {
        assert!(
            !history_text.contains(forbidden),
            "history leaked {forbidden:?}: {history_text}"
        );
    }

    // Follow-up requests include structured assistant tool_calls + role:tool
    // results (never merged into free text), and the final step sees all four.
    let chat_requests: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .collect();
    assert_eq!(chat_requests.len(), 4);
    let second = chat_requests[1].json_body();
    let second_messages = second["messages"].as_array().unwrap();
    let tool_msg = second_messages
        .iter()
        .find(|m| m["role"] == "tool" && m["tool_call_id"] == "call-q")
        .expect("quality tool result message");
    assert!(tool_msg["content"]
        .as_str()
        .unwrap()
        .contains(&quality_rev_id));
    let assistant_call = second_messages
        .iter()
        .find(|m| m["role"] == "assistant" && m.get("tool_calls").is_some())
        .expect("assistant tool_calls message");
    assert_eq!(
        assistant_call["tool_calls"][0]["function"]["name"],
        "utterance.quality_transcribe"
    );
    let third = chat_requests[2].json_body();
    let third_messages = third["messages"].as_array().unwrap();
    let tool_ids: Vec<&str> = third_messages
        .iter()
        .filter(|m| m["role"] == "tool")
        .map(|m| m["tool_call_id"].as_str().unwrap())
        .collect();
    for id in ["call-q", "call-f", "call-e", "call-r", "call-x"] {
        assert!(tool_ids.contains(&id), "missing tool result {id}: {tool_ids:?}");
    }
    let unknown_msg = third_messages
        .iter()
        .find(|m| m["role"] == "tool" && m["tool_call_id"] == "call-x")
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(unknown_msg["content"].as_str().unwrap()).unwrap()["error"]
            ["code"],
        "unknown_tool"
    );

    // Quality job used quality-asr alias; speech synthesized the feedback cue
    // and the final response (channels=both for working).
    let requests = fake.requests();
    let quality_req = requests
        .iter()
        .filter(|r| r.path == "/v1/audio/transcriptions")
        .last()
        .unwrap();
    assert_eq!(
        quality_req.header("x-loom-model"),
        Some("test-quality-deployment")
    );
    let speech_inputs: Vec<String> = requests
        .iter()
        .filter(|r| r.path == "/v1/audio/speech")
        .map(|r| r.json_body()["input"].as_str().unwrap().to_string())
        .collect();
    assert!(speech_inputs.iter().any(|s| s == "One moment"));
    assert!(speech_inputs.iter().any(|s| s == "You said: Hello, world!"));
    let audio = fake.addr();
    let _ = audio;

    // No raw control markup in session log/events.
    let log_text = read_session_log(&srv, "alice", "s1");
    for forbidden in [
        "<feedback",
        "<earcon",
        "<voice",
        "<context-ack",
        "context-ack",
        "Control channel (v1)",
        EXTENSION_INSTRUCTION,
    ] {
        assert!(!log_text.contains(forbidden), "log leaked {forbidden:?}");
    }
    ws.command_ok(Command::ContextStats).await;
    let _ = srv;
}

#[tokio::test]
async fn session_switch_tool_waits_until_turn_completion() {
    let fake = FakeLoom::start();
    fake.push_chat(tool_plan(
        None,
        &[("call-sw", "session.switch", "{\"session_id\":\"s2\"}")],
    ));
    fake.push_chat(content_plan(&["Switching now."]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::SessionCreate {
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
    ws.command_ok(Command::TurnText {
        text: "go to two".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let requested = ws.wait_event(|e| e.event_type == "session.switch_requested").await;
    assert_eq!(requested.data["to_session_id"], "s2");
    let finished = ws
        .wait_event(|e| e.event_type == "tool.finished" && e.data["tool"] == "session.switch")
        .await;
    assert_eq!(finished.data["status"], "ok");
    assert_eq!(finished.data["result"]["applied"], "after_turn");
    // Surface is still on s1 until the turn boundary.
    let mid = ws.command_ok(Command::Snapshot).await;
    assert_eq!(mid["pending_switch"], "s2");
    assert_eq!(mid["bindings"][0]["bound_session_id"], "s1");
    ws.wait_event(|e| e.event_type == "session.switch_applied").await;
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert!(snap["pending_switch"].is_null());
    assert!(snap["bindings"].as_array().unwrap().is_empty());
    let store = open_persona(&srv.paths, "alice").unwrap();
    let surface = store.get_surface("mic").unwrap();
    assert_eq!(surface.bound_session_id.as_deref(), Some("s2"));
    let s2_events = store.read_session_events("s2").unwrap();
    assert!(s2_events
        .iter()
        .any(|e| e.event_type == "surface.switched" && e.data["from_session_id"] == "s1"));
}

#[tokio::test]
async fn turn_cancel_is_cooperative_and_rolls_back() {
    let fake = FakeLoom::start();
    // Hold the stream open after emitting a partial content chunk so the
    // turn stays in Generating until cancelled.
    let writes = vec![
        FakeWrite::data_json(&chunk(json!({"role": "assistant"}), None)),
        FakeWrite::data_json(&chunk(json!({"content": "partial"}), None)),
    ];
    fake.push_chat(FakeChatResponse::sse_hold_open(writes, 20));
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "cancel me".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "generating")
        .await;
    let cancel = ws.command_ok(Command::TurnCancel { reason: Some("test".to_string()), cancel_queued_group: None }).await;
    assert_eq!(cancel["cancel_requested"], true);
    ws.wait_event(|e| e.event_type == "turn.cancel_requested").await;
    let cancelled = ws.wait_event(|e| e.event_type == "turn.cancelled").await;
    assert_eq!(cancelled.data["status"], "cancelled");
    let error = ws.wait_event(|e| e.event_type == "error").await;
    assert_eq!(error.data["code"], "turn_cancelled");
    assert_eq!(error.data["cancelled"], true);
    assert!(ws
        .seen_event(|e| e.event_type == "response.final")
        .is_none());
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 0);
    assert!(snap["active_turn"].is_null());
    assert_eq!(snap["queue"][0]["state"], "cancelled");
    assert_eq!(read_history(&srv, "alice", "s1"), "");
    // No active turn anymore -> explicit no_active_turn error.
    let (code, _) = ws.command_err(Command::TurnCancel { reason: None, cancel_queued_group: None }).await;
    assert_eq!(code, "no_active_turn");
    // The HTTP stream was dropped, which FakeLoom observes as a disconnect.
    let mut observed = false;
    for _ in 0..100 {
        if fake.cancel_observed() {
            observed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(observed, "fake loom should observe client disconnect on cancel");
}

#[tokio::test]
async fn extension_failure_falls_back_to_explicit_rebuild() {
    let fake = FakeLoom::start();
    // Turn response, then a non-ack extension reply, then rebuild ack.
    fake.push_chat(content_plan(&["Committed answer."]));
    fake.push_chat(content_plan(&["I am not an ack."]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "extend me".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "response.final").await;
    ws.wait_event(|e| e.event_type == "context.committed" && e.data["context_rev"] == 1)
        .await;
    let rebuilding = ws
        .wait_event(|e| e.event_type == "context.rebuilding")
        .await;
    assert_eq!(rebuilding.data["context_rev"], 1);
    let rebuilt = ws.wait_event(|e| e.event_type == "context.rebuilt").await;
    assert_eq!(rebuilt.data["context_rev"], 1);
    ws.wait_event(|e| e.event_type == "checkpoint.pinned").await;
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    assert!(ws
        .seen_event(|e| e.event_type == "context.rebuild_failed")
        .is_none());
    let stats = ws.command_ok(Command::ContextStats).await;
    assert_eq!(stats["state_phase"], "idle");
    assert_eq!(stats["cache"]["status"], "ready");
    assert_eq!(stats["context_revisions"].as_array().unwrap().len(), 1);
    assert_eq!(stats["context_revisions"][0]["token_count"], 46);

    let chat_requests: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .collect();
    assert_eq!(chat_requests.len(), 3);
    // Rebuild request carries full canonical history (user + assistant) and
    // the extension instruction; never the rejected reply.
    let rebuild_body = chat_requests[2].json_body();
    let messages = rebuild_body["messages"].as_array().unwrap();
    let roles: Vec<&str> = messages
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        vec![
            "system", "user", "assistant", "developer", "developer", "user"
        ]
    );
    assert_eq!(messages[1]["content"], "extend me");
    assert_eq!(messages[2]["content"], "Committed answer.");
    assert!(messages[3]["content"]
        .as_str()
        .unwrap()
        .starts_with("Control channel (v1):"));
    assert_eq!(messages[4]["content"], EXTENSION_INSTRUCTION);
    assert_eq!(messages[5]["content"], EXTENSION_USER_PROMPT);
    assert!(!rebuild_body.to_string().contains("not an ack"));
    // Canonical history still has only the single committed turn.
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 1);
    assert!(history_text.contains("Committed answer."));
    assert!(!history_text.contains("not an ack"));
    let log_text = read_session_log(&srv, "alice", "s1");
    assert!(log_text.contains("context.rebuilding"));
    assert!(log_text.contains("context.rebuilt"));
}

#[tokio::test]
async fn extension_pin_failure_surfaces_explicit_rebuild_failed() {
    let fake = FakeLoom::start();
    fake.push_chat(content_plan(&["Speak once."]));
    fake.push_chat(ack_plan());
    fake.push_chat(ack_plan());
    // Every checkpoint pin fails with missing session/checkpoint -> explicit
    // RebuildingContext then explicit rebuild failed, canonical turn kept.
    fake.set_checkpoint_error(
        404,
        json!({"error": {"message": "checkpoint capacity gone", "code": "NOT_FOUND", "type": "loom_request_error"}}),
    );
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "hello".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "response.final").await;
    ws.wait_event(|e| e.event_type == "context.committed" && e.data["context_rev"] == 1)
        .await;
    ws.wait_event(|e| e.event_type == "context.rebuilding").await;
    let failed = ws.wait_event(|e| e.event_type == "context.rebuild_failed").await;
    assert_eq!(failed.data["context_rev"], 1);
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["active_turn"].is_null());
    let stats = ws.command_ok(Command::ContextStats).await;
    assert_eq!(stats["state_phase"], "idle");
    assert!(stats["cache"]["status"]["rebuilding_context"].is_object());
    let history_text = read_history(&srv, "alice", "s1");
    assert!(history_text.contains("Speak once."));
    let log_text = read_session_log(&srv, "alice", "s1");
    assert!(log_text.contains("context.rebuild_failed"));
}

#[tokio::test]
async fn pre_commit_cache_loss_rebuilds_and_retries_once() {
    let fake = FakeLoom::start();
    // First chat attempt returns 404 NOT_FOUND (cache loss) -> explicit
    // RebuildingContext -> ack rebuild -> retry succeeds.
    fake.push_chat(FakeChatResponse::error(
        404,
        json!({"error": {"message": "session not found", "code": "NOT_FOUND", "type": "loom_request_error"}}),
    ));
    fake.push_chat(ack_plan());
    fake.push_chat(content_plan(&["Recovered answer."]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "retry me".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "context.rebuilding").await;
    let rebuilt = ws.wait_event(|e| e.event_type == "context.rebuilt").await;
    assert_eq!(rebuilt.data["context_rev"], 0);
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    assert_eq!(final_ev.data["outcome"]["text"], "Recovered answer.");
    let committed = ws
        .wait_event(|e| e.event_type == "context.committed" && e.data["context_rev"] == 1)
        .await;
    assert_eq!(committed.data["context_rev"], 1);
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 1);
    assert!(history_text.contains("Recovered answer."));
    let chat_requests = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .count();
    assert_eq!(chat_requests, 4, "failed attempt + rebuild ack + retry + extension ack");
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert_eq!(snap["queue"][0]["state"], "done");
}

#[tokio::test]
async fn automatic_feedback_cue_is_rate_limited_and_spoken_then_silence() {
    let fake = FakeLoom::start();
    fake.set_speech_pcm(vec![9u8, 0, 8, 0]);
    // Long model wait triggers an automatic progress cue; the response is
    // silence so no response playback races the feedback playback.
    fake.push_chat(delayed_plan("<silent-response/>", 220));
    fake.push_chat(ack_plan());
    let options = GatewayOptions {
        auto_feedback_delay: Duration::from_millis(30),
        feedback_rate_limit: Duration::from_millis(1000),
        ..Default::default()
    };
    let srv = start_gateway(&fake, options).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "slow one".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let cue = ws.wait_event(|e| e.event_type == "feedback.cue").await;
    assert_eq!(cue.data["cue_id"], "thinking");
    assert_eq!(cue.data["source"], "automatic");
    assert_eq!(cue.data["channels"], "both");
    assert_eq!(cue.data["spoken_text"], "Still thinking");
    assert_eq!(cue.data["display_text"], "Still thinking");
    let started = ws
        .wait_event(|e| e.event_type == "playback.started" && e.data["kind"] == "feedback")
        .await;
    assert_eq!(started.data["cue_id"], "thinking");
    ws.wait_event(|e| e.event_type == "playback.audio" && e.data["kind"] == "feedback")
        .await;
    ws.wait_event(|e| e.event_type == "playback.finished" && e.data["kind"] == "feedback")
        .await;
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    assert_eq!(final_ev.data["outcome_kind"], "silence");
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    // Only one automatic cue for the wait (throttle + per-step one-shot).
    let automatic_cues = ws
        .events
        .iter()
        .filter(|e| e.event_type == "feedback.cue" && e.data["source"] == "automatic")
        .count();
    assert_eq!(automatic_cues, 1);
    let speech_requests: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/audio/speech")
        .collect();
    assert_eq!(speech_requests.len(), 1);
    let speech_body = speech_requests[0].json_body();
    assert_eq!(speech_body["input"], "Still thinking");
    assert_eq!(speech_body["voice"], "test-voice");
    // Feedback cue is ephemeral: not in history.
    let history_text = read_history(&srv, "alice", "s1");
    assert!(!history_text.contains("Still thinking"));
    assert!(history_text.contains("\"silence\""));
}

#[tokio::test]
async fn step_cap_boundary_error_and_failure_advances_next_turn() {
    let fake = FakeLoom::start();
    // Step cap = 1: two tool rounds exceed the cap.
    fake.push_chat(tool_plan(
        None,
        &[("call-1", "feedback.emit", "{\"id\":\"working\",\"channels\":\"displayed\"}")],
    ));
    fake.push_chat(tool_plan(
        None,
        &[("call-2", "feedback.emit", "{\"id\":\"working\",\"channels\":\"displayed\"}")],
    ));
    // Boundary control error (unknown element) fails closed with typed error.
    fake.push_chat(content_plan(&["bad <unknown/> control"]));
    // Next normal turn succeeds and proves the session returns to Idle cleanly.
    fake.push_chat(content_plan(&["All good."]));
    fake.push_chat(ack_plan());
    let options = GatewayOptions {
        tool_step_cap: 1,
        ..Default::default()
    };
    let srv = start_gateway(&fake, options).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;

    ws.command_ok(Command::TurnText {
        text: "too many tools".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let err_ev = ws.wait_event(|e| e.event_type == "error").await;
    assert_eq!(err_ev.data["code"], "tool_step_cap");
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 0);
    assert!(snap["active_turn"].is_null());
    assert_eq!(read_history(&srv, "alice", "s1"), "");

    // Boundary protocol error.
    ws.command_ok(Command::TurnText {
        text: "bad markup".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let boundary = ws
        .wait_event(|e| e.event_type == "error" && e.data["code"] == "control_boundary")
        .await;
    assert!(boundary.data["message"]
        .as_str()
        .unwrap()
        .contains("fail closed"));
    assert!(!boundary.data["message"].as_str().unwrap().contains('<'));
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 0);
    assert!(snap["active_turn"].is_null());
    let log_text = read_session_log(&srv, "alice", "s1");
    assert!(!log_text.contains("<unknown/>"));

    // Third turn succeeds; failed turns left no partial history.
    ws.command_ok(Command::TurnText {
        text: "try again".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    assert_eq!(final_ev.data["outcome"]["text"], "All good.");
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(history_text.lines().next().unwrap()).unwrap()["user_text"],
        "try again"
    );
}

#[tokio::test]
async fn session_settings_feedback_catalog_and_tts_failure_are_explicit() {
    let fake = FakeLoom::start();
    fake.push_chat(content_plan(&["Session voice reply."]));
    fake.push_chat(ack_plan());
    fake.set_speech_error(
        503,
        json!({"error": {"message": "tts unavailable", "code": "UNAVAILABLE", "type": "loom_request_error"}}),
    );
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;

    // Feedback catalog commands: built-ins + persona override.
    let catalog = ws.command_ok(Command::FeedbackList).await;
    let ids: Vec<&str> = catalog
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["cue_id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"thinking"));
    assert!(ids.contains(&"checking-heard"));
    ws.command_ok(Command::FeedbackSet {
        cue_id: "thinking".to_string(),
        spoken_text: Some("Hmm, thinking".to_string()),
        display_text: Some("Thinking...".to_string()),
        channels: Some("both".to_string()),
        earcon_id: None,
        voice: None,
    })
    .await;
    let catalog = ws.command_ok(Command::FeedbackList).await;
    let thinking = catalog
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["cue_id"] == "thinking")
        .unwrap();
    assert_eq!(thinking["spoken_text"], "Hmm, thinking");
    ws.command_ok(Command::FeedbackDelete { cue_id: "thinking".to_string() })
        .await;
    let catalog = ws.command_ok(Command::FeedbackList).await;
    let thinking = catalog
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["cue_id"] == "thinking")
        .unwrap();
    assert_eq!(thinking["spoken_text"], "Still thinking");
    let earcons = ws.command_ok(Command::EarconList).await;
    assert!(earcons
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["id"] == "ack"));

    // Session voice tweak + turn signal override are stored in session
    // metadata and influence the resolved speech plan.
    let view = ws
        .command_ok(Command::SessionSettings {
            voice: Some(json!({"id": "session-voice", "speed": 1.25})),
            turn_signal: Some(json!({"response_style": "concise", "max_sentences": 2})),
        })
        .await;
    assert_eq!(view["session_id"], "s1");

    ws.command_ok(Command::TurnText {
        text: "use session voice".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    assert_eq!(final_ev.data["voice"]["id"], "session-voice");
    assert_eq!(final_ev.data["voice"]["speed"], 1.25);
    // TTS failure is an explicit playback.failed event; context commit and
    // turn completion do not block on synthesis.
    let failed = ws
        .wait_event(|e| e.event_type == "playback.failed" && e.data["kind"] == "response")
        .await;
    assert_eq!(failed.data["error_kind"], "unavailable");
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);

    // TTS with no configured default voice fails explicitly (no hardcoded
    // voice ids in code).
    let fake2 = FakeLoom::start();
    fake2.push_chat(content_plan(&["No voice configured."]));
    fake2.push_chat(ack_plan());
    let srv2 = start_gateway_with_voice(&fake2, GatewayOptions::default(), false).await;
    let mut ws2 = TestWs::connect(srv2.addr).await;
    let _ = setup_session(&mut ws2, "bob", "s1").await;
    ws2.command_ok(Command::TurnText {
        text: "hello".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let failed = ws2
        .wait_event(|e| e.event_type == "playback.failed" && e.data["kind"] == "response")
        .await;
    assert_eq!(failed.data["error_kind"], "invalid_request");
    ws2.wait_event(|e| e.event_type == "turn.completed").await;
    let _ = srv2;
}

#[tokio::test]
async fn turn_cancel_rejected_during_non_cancellable_extension() {
    let fake = FakeLoom::start();
    fake.push_chat(content_plan(&["Almost done."]));
    // Extension ack request stays open with no finish event.
    fake.push_chat(FakeChatResponse::sse_hold_open(
        vec![FakeWrite::data_json(&chunk(json!({"role": "assistant"}), None))],
        20,
    ));
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "finish commit".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "response.final").await;
    ws.wait_event(|e| e.event_type == "context.committed").await;
    let extending = ws
        .wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "extending_context")
        .await;
    assert_eq!(extending.data["session_phase"], "extending_context");
    let (code, message) = ws.command_err(Command::TurnCancel { reason: Some("too late".into()), cancel_queued_group: None }).await;
    assert_eq!(code, "not_cancellable", "message: {message}");
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["active_turn"]["phase"], "extending_context");
    assert_eq!(snap["context_rev"], 1);
    assert!(ws
        .seen_event(|e| e.event_type == "turn.cancelled")
        .is_none());
}


#[tokio::test]
async fn m5_cancel_scope_cancels_active_and_queued_group_entries() {
    let fake = FakeLoom::start();
    fake.push_chat(FakeChatResponse::sse_hold_open(
        vec![
            FakeWrite::data_json(&chunk(json!({"role": "assistant"}), None)),
            FakeWrite::data_json(&chunk(json!({"content": "working"}), None)),
        ],
        20,
    ));
    fake.push_chat(content_plan(&["After cancel."]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    let a = ws
        .command_ok(Command::TurnText {
            text: "first active".to_string(),
            surface_id: Some("mic".to_string()),
            coalesce_group: None,
            cancel_group: Some("g1".to_string()),
        })
        .await;
    let a_utt = a["utterance"]["utterance_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "generating")
        .await;
    let b = ws
        .command_ok(Command::TurnText {
            text: "queued same group".to_string(),
            surface_id: Some("mic".to_string()),
            coalesce_group: None,
            cancel_group: Some("g1".to_string()),
        })
        .await;
    let b_utt = b["utterance"]["utterance_id"].as_str().unwrap().to_string();
    let b_entry = b["queue_entry"]["entry_id"].as_str().unwrap().to_string();
    let snap = ws.command_ok(Command::Snapshot).await;
    let states: Vec<(&str, &str)> = snap["queue"]
        .as_array()
        .unwrap()
        .iter()
        .map(|q| (q["state"].as_str().unwrap(), q["utterance_id"].as_str().unwrap()))
        .collect();
    assert!(states.contains(&("active", a_utt.as_str())));
    assert!(states.contains(&("queued", b_utt.as_str())));

    let cancel = ws
        .command_ok(Command::TurnCancel {
            reason: Some("stop scope".to_string()),
            cancel_queued_group: Some(true),
        })
        .await;
    assert_eq!(cancel["accepted"], true);
    assert_eq!(cancel["cancelled"], true);
    assert_eq!(cancel["partial"], false);
    assert_eq!(cancel["cancel_requested"], true);
    let entries = cancel["cancelled_queue_entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["entry_id"], b_entry);
    assert_eq!(entries[0]["utterance_id"], b_utt);
    assert_eq!(entries[0]["state"], "cancelled");

    let requested = ws.wait_event(|e| e.event_type == "turn.cancel_requested").await;
    assert_eq!(requested.data["already_cancelling"], false);
    let scope = ws.wait_event(|e| e.event_type == "turn.cancel_scope").await;
    assert_eq!(scope.data["cancel_group"], "g1");
    assert_eq!(scope.data["cancelled_entry_ids"][0], b_entry);
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "cancelling")
        .await;
    let cancelled_b = ws
        .wait_event(|e| e.event_type == "utterance.cancelled" && e.data["utterance_id"] == b_utt)
        .await;
    assert_eq!(cancelled_b.data["cancel_group"], "g1");
    let cancelled_turn = ws.wait_event(|e| e.event_type == "turn.cancelled").await;
    assert_eq!(cancelled_turn.data["status"], "cancelled");
    let error = ws
        .wait_event(|e| e.event_type == "error" && e.data["code"] == "turn_cancelled")
        .await;
    assert_eq!(error.data["cancelled"], true);
    let snap = ws.command_ok(Command::Snapshot).await;
    assert!(snap["active_turn"].is_null());
    assert_eq!(snap["context_rev"], 0);
    for q in snap["queue"].as_array().unwrap() {
        assert_eq!(q["state"], "cancelled");
    }
    assert_eq!(read_history(&srv, "alice", "s1"), "");
    // The cancelled queued entry must never start a model request; the next
    // fresh text turn consumes the next plan and succeeds.
    let c = ws
        .command_ok(Command::TurnText {
            text: "try again".to_string(),
            surface_id: Some("mic".to_string()),
            coalesce_group: None,
            cancel_group: None,
        })
        .await;
    assert_eq!(c["revision"]["text"], "try again");
    let final_ev = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "After cancel.")
        .await;
    let turn_id = final_ev.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn_id)
        .await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 1);
    assert!(history_text.contains("try again"));
    assert!(!history_text.contains("queued same group"));
}

#[tokio::test]
async fn m5_interrupt_partial_during_extension_and_idle_playback_options() {
    let fake = FakeLoom::start();
    fake.set_speech_pcm(vec![1u8, 0, 2, 0, 3, 0]);
    fake.set_speech_delay(300);
    fake.push_chat(content_plan(&["Speaking while extending."]));
    fake.push_chat(delayed_plan("<context-ack/>", 300));
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;

    // Idle interrupt: explicit rejected/no-op result + event, no playback.
    let idle_interrupt = ws
        .command_ok(Command::Interrupt {
            reason: Some("nothing active".to_string()),
            cancel_queued_group: None,
        })
        .await;
    assert_eq!(idle_interrupt["accepted"], false);
    assert_eq!(idle_interrupt["partial"], false);
    assert_eq!(idle_interrupt["cancelled"], false);
    assert_eq!(idle_interrupt["reason"], "no_active_turn");
    assert_eq!(idle_interrupt["playback_interrupted"], 0);

    ws.command_ok(Command::TurnText {
        text: "say then extend".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "response.final").await;
    ws.wait_event(|e| e.event_type == "playback.started" && e.data["kind"] == "response")
        .await;
    ws.wait_event(|e| e.event_type == "context.committed" && e.data["context_rev"] == 1)
        .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "extending_context")
        .await;
    // Non-cancellable extension: interrupt is explicit partial, stops speech.
    let partial = ws
        .command_ok(Command::Interrupt {
            reason: Some("stop talking".to_string()),
            cancel_queued_group: None,
        })
        .await;
    assert_eq!(partial["accepted"], false);
    assert_eq!(partial["partial"], true);
    assert_eq!(partial["cancelled"], false);
    assert!(partial["reason"]
        .as_str()
        .unwrap()
        .contains("not_cancellable:extending_context"));
    assert_eq!(partial["playback_interrupted"], 1);
    ws.wait_event(|e| {
        e.event_type == "playback.interrupted" && e.data["kind"] == "response"
    })
    .await;
    let interrupt_event = ws
        .wait_event(|e| e.event_type == "interrupt.requested" && e.data["partial"] == true)
        .await;
    assert_eq!(interrupt_event.data["playback_interrupted"], 1);
    // Turn still finishes commit+extension cleanly; no turn.cancelled.
    let turn_completed = ws.wait_event(|e| e.event_type == "turn.completed").await;
    assert_eq!(turn_completed.data["status"], "completed");
    assert!(ws.seen_event(|e| e.event_type == "turn.cancelled").is_none());
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["active_turn"].is_null());
    assert_eq!(read_history(&srv, "alice", "s1").lines().count(), 1);
}

#[tokio::test]
async fn m5_interrupt_during_idle_playback_stops_speech() {
    let fake = FakeLoom::start();
    fake.set_speech_pcm(vec![4u8, 0, 5, 0, 6, 0]);
    fake.set_speech_delay(300);
    fake.push_chat(content_plan(&["Long speech."]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "talk".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    let turn_id = final_ev.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn_id)
        .await;
    ws.wait_event(|e| e.event_type == "playback.started" && e.data["kind"] == "response")
        .await;
    let result = ws
        .command_ok(Command::Interrupt {
            reason: Some("shh".to_string()),
            cancel_queued_group: None,
        })
        .await;
    assert_eq!(result["accepted"], false);
    assert_eq!(result["partial"], false);
    assert_eq!(result["reason"], "no_active_turn");
    assert_eq!(result["playback_interrupted"], 1);
    ws.wait_event(|e| {
        e.event_type == "playback.interrupted" && e.data["kind"] == "response"
    })
    .await;
    assert!(ws
        .seen_event(|e| e.event_type == "playback.finished" && e.data["kind"] == "response")
        .is_none());
}

#[tokio::test]
async fn m5_barge_in_text_during_generation_cancels_and_records_half_turn() {
    let fake = FakeLoom::start();
    fake.push_chat(FakeChatResponse::sse_hold_open(
        vec![
            FakeWrite::data_json(&chunk(json!({"role": "assistant"}), None)),
            FakeWrite::data_json(&chunk(json!({"content": "partial"}), None)),
        ],
        20,
    ));
    fake.push_chat(ack_plan()); // extension ack for barge-in record
    fake.push_chat(content_plan(&["Next reply."]));
    fake.push_chat(ack_plan()); // extension ack for next turn
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "first question".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "generating")
        .await;
    let barge = ws
        .command_ok(Command::BargeIn {
            text: Some("actually wait".to_string()),
            utterance_id: None,
            audio_base64: None,
            media_type: None,
            surface_id: Some("mic".to_string()),
            sample_rate: None,
            channels: None,
            reason: Some("user interrupted".to_string()),
            cancel_queued_group: Some(false),
            cancel_group: None,
        })
        .await;
    assert_eq!(barge["source"], "text");
    assert_eq!(barge["cancel_requested"], true);
    assert_eq!(barge["commit_race"], "pre_commit_cancel");
    assert_eq!(barge["queued_after_commit"], false);
    assert_eq!(barge["transcript_ready"], true);
    let barge_in_id = barge["barge_in_id"].as_str().unwrap().to_string();
    let requested = ws.wait_event(|e| e.event_type == "barge_in.requested").await;
    assert_eq!(requested.data["barge_in_id"], barge_in_id);
    ws.wait_event(|e| e.event_type == "turn.cancelled").await;
    ws.wait_event(|e| e.event_type == "barge_in.started" && e.data["barge_in_id"] == barge_in_id)
        .await;
    let recorded = ws
        .wait_event(|e| e.event_type == "barge_in.recorded" && e.data["barge_in_id"] == barge_in_id)
        .await;
    assert_eq!(recorded.data["context_rev"], 1);
    assert_eq!(recorded.data["user_text"], "actually wait");
    ws.wait_event(|e| {
        e.event_type == "checkpoint.pinned"
            && e.data.get("barge_in_id").and_then(Value::as_str) == Some(barge_in_id.as_str())
    })
    .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "idle" && e.data["turn_id"] == barge_in_id)
        .await;
    assert!(ws.seen_event(|e| e.event_type == "response.final").is_none());
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["active_turn"].is_null());
    assert!(snap["pending_barge_in"].is_null());
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 1);
    let record: Value = serde_json::from_str(history_text.lines().next().unwrap()).unwrap();
    assert_eq!(record["type"], "barge_in");
    assert_eq!(record["user_text"], "actually wait");
    assert!(record.get("assistant").is_none());
    assert!(!history_text.contains("partial"));
    let barge_entry_id = barge["entry_id"].as_str().unwrap();
    let entry = snap["queue"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["entry_id"] == barge_entry_id)
        .unwrap();
    assert_eq!(entry["state"], "cancelled");
    assert_eq!(entry["metadata"]["cancel_reason"], "barge_in_recorded");
    let revisions = ws
        .command_ok(Command::ContextStats {})
        .await;
    assert_eq!(revisions["context_revisions"][0]["kind"], "barge_in");

    // Fake Loom observed the cancelled HTTP stream.
    let mut observed = false;
    for _ in 0..100 {
        if fake.cancel_observed() {
            observed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(observed);
    // Next normal turn runs after the barge-in half-turn on canonical history.
    ws.command_ok(Command::TurnText {
        text: "second question".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final_ev = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "Next reply.")
        .await;
    let turn2 = final_ev.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn2)
        .await;
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 2);
    assert!(history_text.lines().next().unwrap().contains("\"barge_in\""));
    assert!(history_text.contains("second question"));
    // The next turn's canonical request includes the barge-in record rendered
    // as separate developer marker + user half-turn message.
    let chats: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .collect();
    let last_turn_body = chats[chats.len() - 2].json_body();
    let roles: Vec<&str> = last_turn_body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert!(roles.contains(&"user"));
    let contents: Vec<String> = last_turn_body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["content"].as_str().map(str::to_string))
        .collect();
    assert!(contents.iter().any(|c| c == "actually wait"));
    assert!(contents
        .iter()
        .any(|c| c.contains("interrupted the previous assistant turn")));
    assert!(contents.iter().any(|c| c == "second question"));
}

#[tokio::test]
async fn m5_barge_in_audio_waits_for_quick_asr_and_cancel_group_cancels_pending() {
    let fake = FakeLoom::start();
    fake.set_transcribe("barge in audio words", json!({"service_ms": 5.0}));
    fake.set_transcribe_delay(150);
    fake.push_chat(ack_plan()); // extension ack for barge-in record
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    let wav = encode_wav_pcm16(16000, 1, &[1u8, 0, 2, 0, 3, 0, 4, 0]).unwrap();
    let wav_b64 = base64::engine::general_purpose::STANDARD.encode(&wav);
    let barge = ws
        .command_ok(Command::BargeIn {
            text: None,
            utterance_id: None,
            audio_base64: Some(wav_b64.clone()),
            media_type: Some("audio/wav".to_string()),
            surface_id: Some("mic".to_string()),
            sample_rate: None,
            channels: None,
            reason: None,
            cancel_queued_group: None,
            cancel_group: Some("bg".to_string()),
        })
        .await;
    assert_eq!(barge["source"], "audio");
    assert_eq!(barge["transcript_ready"], false);
    assert_eq!(barge["commit_race"], "idle");
    let barge_in_id = barge["barge_in_id"].as_str().unwrap().to_string();
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["pending_barge_in"]["barge_in_id"], barge_in_id);
    ws.wait_event(|e| e.event_type == "barge_in.requested" && e.data["source"] == "audio")
        .await;
    ws.wait_event(|e| e.event_type == "asr.completed" && e.data["alias"] == "quick-asr")
        .await;
    let recorded = ws
        .wait_event(|e| e.event_type == "barge_in.recorded" && e.data["barge_in_id"] == barge_in_id)
        .await;
    assert_eq!(recorded.data["context_rev"], 1);
    assert_eq!(recorded.data["user_text"], "barge in audio words");
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "idle" && e.data["turn_id"] == barge_in_id)
        .await;
    let history_text = read_history(&srv, "alice", "s1");
    let record: Value = serde_json::from_str(history_text.lines().next().unwrap()).unwrap();
    assert_eq!(record["type"], "barge_in");
    assert_eq!(record["user_text"], "barge in audio words");
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["active_turn"].is_null());
    let utt = snap["recent_utterances"][0]["utterance"]["utterance_id"].as_str().unwrap().to_string();
    assert_eq!(utt, barge["utterance_id"].as_str().unwrap());
    let list = ws
        .command_ok(Command::TranscriptList { utterance_id: utt })
        .await;
    assert_eq!(list["revisions"][0]["kind"], "quick_asr");
    assert_eq!(list["revisions"][0]["text"], "barge in audio words");

    // Pending audio barge-in cancelled by its durable cancel group before
    // quick ASR finishes -> explicit barge_in.cancelled, no history record.
    fake.set_transcribe_delay(300);
    let barge2 = ws
        .command_ok(Command::BargeIn {
            text: None,
            utterance_id: None,
            audio_base64: Some(wav_b64),
            media_type: Some("audio/wav".to_string()),
            surface_id: Some("mic".to_string()),
            sample_rate: None,
            channels: None,
            reason: None,
            cancel_queued_group: None,
            cancel_group: Some("bg2".to_string()),
        })
        .await;
    let barge2_id = barge2["barge_in_id"].as_str().unwrap().to_string();
    let cancelled = ws
        .command_ok(Command::QueueCancelGroup {
            cancel_group: "bg2".to_string(),
            reason: Some("user cancelled barge-in".to_string()),
            session_id: None,
        })
        .await;
    assert_eq!(cancelled.as_array().unwrap().len(), 1);
    let cancelled_ev = ws
        .wait_event(|e| e.event_type == "barge_in.cancelled" && e.data["barge_in_id"] == barge2_id)
        .await;
    assert_eq!(cancelled_ev.data["reason"], "queue_entry_cancelled");
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(ws
        .seen_event(|e| e.event_type == "barge_in.recorded" && e.data["barge_in_id"] == barge2_id)
        .is_none());
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["pending_barge_in"].is_null());
    assert_eq!(read_history(&srv, "alice", "s1").lines().count(), 1);
}

#[tokio::test]
async fn m5_barge_in_during_extension_appends_after_committed_turn() {
    let fake = FakeLoom::start();
    fake.push_chat(content_plan(&["Committed reply."]));
    fake.push_chat(delayed_plan("<context-ack/>", 250));
    fake.push_chat(ack_plan()); // barge-in extension ack
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "before".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "context.committed" && e.data["context_rev"] == 1)
        .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "extending_context")
        .await;
    let barge = ws
        .command_ok(Command::BargeIn {
            text: Some("after commit".to_string()),
            utterance_id: None,
            audio_base64: None,
            media_type: None,
            surface_id: Some("mic".to_string()),
            sample_rate: None,
            channels: None,
            reason: None,
            cancel_queued_group: Some(true),
            cancel_group: None,
        })
        .await;
    assert_eq!(barge["queued_after_commit"], true);
    assert_eq!(barge["cancel_requested"], false);
    assert_eq!(barge["turn_cancelled"], false);
    assert_eq!(barge["commit_race"], "after_commit");
    let barge_id = barge["barge_in_id"].as_str().unwrap().to_string();
    // The committed turn completes with its checkpoint; barge-in is recorded
    // on top of it as a new context revision.
    ws.wait_event(|e| e.event_type == "turn.completed").await;
    ws.wait_event(|e| {
        e.event_type == "checkpoint.pinned" && e.data["context_rev"] == 1
    })
    .await;
    let recorded = ws
        .wait_event(|e| e.event_type == "barge_in.recorded" && e.data["barge_in_id"] == barge_id)
        .await;
    assert_eq!(recorded.data["context_rev"], 2);
    assert_eq!(recorded.data["user_text"], "after commit");
    ws.wait_event(|e| {
        e.event_type == "checkpoint.pinned" && e.data["context_rev"] == 2
    })
    .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "idle" && e.data["turn_id"] == barge_id)
        .await;
    assert!(ws.seen_event(|e| e.event_type == "turn.cancelled").is_none());
    let history_text = read_history(&srv, "alice", "s1");
    let lines: Vec<Value> = history_text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["type"], "turn");
    assert_eq!(lines[0]["user_text"], "before");
    assert_eq!(lines[0]["assistant"]["text"], "Committed reply.");
    assert_eq!(lines[1]["type"], "barge_in");
    assert_eq!(lines[1]["user_text"], "after commit");
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 2);
    assert!(snap["active_turn"].is_null());
}

#[tokio::test]
async fn m5_ui_session_switch_waits_for_turn_cancel_or_completion() {
    // Part A: finish-turn-then-switch with surface Switching transaction.
    let fake = FakeLoom::start();
    fake.push_chat(delayed_plan("Switching after reply.", 220));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::SessionCreate {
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
    let mut observer = TestWs::connect(srv.addr).await;
    observer.hello().await;
    let _ = observer.reattach("alice", "s2").await;

    ws.command_ok(Command::TurnText {
        text: "finish me".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "generating")
        .await;
    // Active capture on the target surface rejects the switch request.
    let cap = ws
        .command_ok(Command::CaptureBegin {
            surface_id: "mic".to_string(),
            sample_rate: 16000,
            channels: 1,
        })
        .await;
    let cap_id = cap["utterance_id"].as_str().unwrap().to_string();
    ws.command_ok(Command::CaptureAppend {
        utterance_id: cap_id.clone(),
        pcm_base64: base64::engine::general_purpose::STANDARD.encode([1u8, 0, 2, 0]),
    })
    .await;
    let (code, _) = ws
        .command_err(Command::SessionSwitch {
            session_id: "s2".to_string(),
            persona_id: None,
            surface_id: Some("mic".to_string()),
        })
        .await;
    assert_eq!(code, "capture_active");
    ws.command_ok(Command::CaptureAbort {
        utterance_id: cap_id,
        reason: Some("test".to_string()),
    })
    .await;

    let pending = ws
        .command_ok(Command::SessionSwitch {
            session_id: "s2".to_string(),
            persona_id: None,
            surface_id: Some("mic".to_string()),
        })
        .await;
    assert_eq!(pending["pending"], true);
    assert_eq!(pending["from_session_id"], "s1");
    assert_eq!(pending["to_session_id"], "s2");
    assert_eq!(pending["surface_id"], "mic");
    assert!(pending["turn_id"].is_string());
    let requested = ws
        .wait_event(|e| e.event_type == "session.switch_requested" && e.data["source"] == "ui")
        .await;
    assert_eq!(requested.data["to_session_id"], "s2");
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["session_id"], "s1");
    assert_eq!(snap["pending_switch"], "s2");
    assert_eq!(snap["bindings"][0]["bound_session_id"], "s1");
    assert_eq!(snap["metadata"]["pending_switch"]["to_session_id"], "s2");
    {
        let meta = read_session_metadata_readonly(&srv.paths, "alice", "s1");
        assert_eq!(meta["pending_switch"]["to_session_id"], "s2");
        assert_eq!(
            read_surface_bound_readonly(&srv.paths, "alice", "mic").as_deref(),
            Some("s1")
        );
    }
    // Surface is Switching: capture refused, conflicting switch rejected.
    let (code, _) = ws
        .command_err(Command::CaptureBegin {
            surface_id: "mic".to_string(),
            sample_rate: 16000,
            channels: 1,
        })
        .await;
    assert_eq!(code, "surface_switching");
    let (code, _) = ws
        .command_err(Command::SessionSwitch {
            session_id: "s2".to_string(),
            persona_id: None,
            surface_id: Some("mic".to_string()),
        })
        .await;
    assert_eq!(code, "switch_pending");

    ws.wait_event(|e| e.event_type == "turn.completed").await;
    let applied = ws
        .wait_event(|e| e.event_type == "session.switch_applied" && e.data["to_session_id"] == "s2")
        .await;
    assert_eq!(applied.data["source"], "ui");
    assert_eq!(applied.data["surface_id"], "mic");
    // Observer attached to target session sees the surface switch event.
    let obs_switched = observer
        .wait_event(|e| e.event_type == "surface.switched" && e.data["to_session_id"] == "s2")
        .await;
    assert_eq!(obs_switched.data["from_session_id"], "s1");
    // Connection lock moved to s2 after delivering the switch event.
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["session_id"], "s2");
    assert!(snap["pending_switch"].is_null());
    assert_eq!(snap["bindings"][0]["bound_session_id"], "s2");
    {
        let store = open_persona(&srv.paths, "alice").unwrap();
        let surface = store.get_surface("mic").unwrap();
        assert_eq!(surface.bound_session_id.as_deref(), Some("s2"));
        let record = store.get_session("s1").unwrap();
        assert!(!record.metadata.contains_key("pending_switch"));
    }
    drop(observer);

    // Part B: explicit cancel before switch applies the pending switch.
    let fake2 = FakeLoom::start();
    fake2.push_chat(FakeChatResponse::sse_hold_open(
        vec![FakeWrite::data_json(&chunk(json!({"role": "assistant"}), None))],
        20,
    ));
    let srv2 = start_gateway(&fake2, GatewayOptions::default()).await;
    let mut ws2 = TestWs::connect(srv2.addr).await;
    let _ = setup_session(&mut ws2, "alice", "s1").await;
    ws2.command_ok(Command::SessionCreate {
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
    ws2.command_ok(Command::TurnText {
        text: "cancel then switch".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws2.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "generating")
        .await;
    let pending2 = ws2
        .command_ok(Command::SessionSwitch {
            session_id: "s2".to_string(),
            persona_id: None,
            surface_id: Some("mic".to_string()),
        })
        .await;
    assert_eq!(pending2["pending"], true);
    ws2.command_ok(Command::TurnCancel {
        reason: Some("cancel first".to_string()),
        cancel_queued_group: None,
    })
    .await;
    ws2.wait_event(|e| e.event_type == "turn.cancelled").await;
    ws2.wait_event(|e| e.event_type == "session.switch_applied" && e.data["to_session_id"] == "s2")
        .await;
    ws2.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "idle")
        .await;
    let snap2 = ws2.command_ok(Command::Snapshot).await;
    assert_eq!(snap2["session_id"], "s2");
    assert_eq!(snap2["bindings"][0]["bound_session_id"], "s2");
    assert_eq!(snap2["context_rev"], 0);
    assert_eq!(read_history(&srv2, "alice", "s1"), "");
}

#[tokio::test]
async fn m5_cancel_during_tool_job_rejects_stale_job_events() {
    let fake = FakeLoom::start();
    fake.set_transcribe("hello from clip", json!({"service_ms": 4.0}));
    fake.set_transcribe_delay(220);
    fake.push_chat(tool_plan(
        None,
        &[("call-q", "utterance.quality_transcribe", "{}")],
    ));
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    let wav = encode_wav_pcm16(16000, 1, &[1u8, 0, 2, 0, 3, 0, 4, 0]).unwrap();
    ws.command_ok(Command::CaptureUpload {
        surface_id: "mic".to_string(),
        audio_base64: base64::engine::general_purpose::STANDARD.encode(&wav),
        media_type: Some("audio/wav".to_string()),
        sample_rate: None,
        channels: None,
    })
    .await;
    ws.wait_event(|e| {
        e.event_type == "tool.started" && e.data["tool"] == "utterance.quality_transcribe"
    })
    .await;
    ws.wait_event(|e| {
        e.event_type == "turn.phase" && e.data["phase"] == "tool_running"
    })
    .await;
    let cancel = ws
        .command_ok(Command::TurnCancel {
            reason: Some("stop tool".to_string()),
            cancel_queued_group: None,
        })
        .await;
    assert_eq!(cancel["accepted"], true);
    let cancelled = ws.wait_event(|e| e.event_type == "turn.cancelled").await;
    assert_eq!(cancelled.data["status"], "cancelled");
    let asr_cancelled = ws
        .wait_event(|e| e.event_type == "asr.cancelled")
        .await;
    assert_eq!(asr_cancelled.data["reason"], "turn_cancelled");
    // Wait beyond the fake transcription delay: no late completion/quality
    // revision or response/commit appears (stale events rejected).
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(ws.seen_event(|e| e.event_type == "response.final").is_none());
    assert!(ws
        .seen_event(|e| e.event_type == "context.committed")
        .is_none());
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 0);
    assert!(snap["active_turn"].is_null());
    assert_eq!(read_history(&srv, "alice", "s1"), "");
    let utterance_id = snap["recent_utterances"][0]["utterance"]["utterance_id"]
        .as_str()
        .unwrap()
        .to_string();
    let list = ws
        .command_ok(Command::TranscriptList { utterance_id })
        .await;
    assert_eq!(list["revisions"].as_array().unwrap().len(), 1);
    assert_eq!(list["revisions"][0]["kind"], "quick_asr");
    let jobs = ws.command_ok(Command::AsrJobs { session_id: None }).await;
    let quality = jobs
        .as_array()
        .unwrap()
        .iter()
        .find(|j| j["kind"] == "quality")
        .unwrap();
    assert_eq!(quality["status"], "cancelled");
}

#[tokio::test]
async fn m5_fork_at_rev_bootstrap_and_multi_persona_switching() {
    let fake = FakeLoom::start();
    fake.push_chat(content_plan(&["One."]));
    fake.push_chat(ack_plan());
    fake.push_chat(content_plan(&["Two."]));
    fake.push_chat(ack_plan());
    fake.push_chat(content_plan(&["Fork reply."]));
    fake.push_chat(ack_plan());
    fake.push_chat(content_plan(&["Boot reply."]));
    fake.push_chat(ack_plan());
    fake.push_chat(content_plan(&["Bob reply."]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;

    for (text, reply) in [("first", "One."), ("second", "Two.")] {
        ws.command_ok(Command::TurnText {
            text: text.to_string(),
            surface_id: Some("mic".to_string()),
            coalesce_group: None,
            cancel_group: None,
        })
        .await;
        let final_ev = ws
            .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == reply)
            .await;
        let tid = final_ev.data["turn_id"].as_str().unwrap().to_string();
        ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == tid)
            .await;
    }
    let s1_snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(s1_snap["context_rev"], 2);
    let s1_checkpoint = s1_snap["loom_checkpoint"].as_str().unwrap().to_string();
    let s1_history = read_history(&srv, "alice", "s1");
    assert_eq!(s1_history.lines().count(), 2);

    // Fork at rev 1 with instruction overrides.
    let forked = ws
        .command_ok(Command::SessionFork {
            persona_id: "alice".to_string(),
            source_session_id: "s1".to_string(),
            new_session_id: "s1-fork".to_string(),
            display_name: Some("Fork".to_string()),
            context_rev: Some(1),
            system_text: Some("Fork system.".to_string()),
            turn_suffix_text: Some("Fork suffix.".to_string()),
            metadata: None,
        })
        .await;
    assert_eq!(forked["seed_kind"], "fork");
    assert_eq!(forked["parent_session_id"], "s1");
    assert_eq!(forked["fork_context_rev"], 1);
    assert_eq!(forked["context_rev"], 1);
    let fork_history = read_history(&srv, "alice", "s1-fork");
    assert_eq!(fork_history.lines().count(), 1);
    assert!(fork_history.contains("first"));
    assert!(!fork_history.contains("second"));
    assert_eq!(
        fork_history,
        std::fs::read_to_string(srv.paths.session_snapshot_path("alice", "s1", 1)).unwrap()
    );
    assert_eq!(
        std::fs::read_to_string(srv.paths.session_system_path("alice", "s1-fork")).unwrap(),
        "Fork system."
    );
    assert_eq!(
        std::fs::read_to_string(srv.paths.session_turn_suffix_path("alice", "s1-fork")).unwrap(),
        "Fork suffix."
    );
    let fork_log = read_session_log(&srv, "alice", "s1-fork");
    assert!(fork_log.contains("session.forked"));

    // Fork at rev 0 is empty and independent.
    let empty = ws
        .command_ok(Command::SessionFork {
            persona_id: "alice".to_string(),
            source_session_id: "s1".to_string(),
            new_session_id: "s1-empty".to_string(),
            display_name: Some("Empty fork".to_string()),
            context_rev: Some(0),
            system_text: None,
            turn_suffix_text: None,
            metadata: None,
        })
        .await;
    assert_eq!(empty["context_rev"], 0);
    assert_eq!(read_history(&srv, "alice", "s1-empty"), "");

    // Context-blob and summary bootstrap seeds.
    let boot = ws
        .command_ok(Command::SessionBootstrap {
            persona_id: "alice".to_string(),
            new_session_id: "s1-boot".to_string(),
            display_name: Some("Boot".to_string()),
            kind: None,
            seed_kind: Some("context_blob".to_string()),
            summary_text: "Remember green tea.".to_string(),
            system_text: Some("Boot system.".to_string()),
            turn_suffix_text: Some("Boot suffix.".to_string()),
            metadata: None,
        })
        .await;
    assert_eq!(boot["seed_kind"], "context_blob");
    assert_eq!(boot["context_rev"], 1);
    let boot_history = read_history(&srv, "alice", "s1-boot");
    let record: Value = serde_json::from_str(boot_history.lines().next().unwrap()).unwrap();
    assert_eq!(record["type"], "compaction");
    assert_eq!(record["summary_text"], "Remember green tea.");
    let summary_seed = ws
        .command_ok(Command::SessionBootstrap {
            persona_id: "alice".to_string(),
            new_session_id: "s1-sum".to_string(),
            display_name: Some("Summary".to_string()),
            kind: None,
            seed_kind: Some("summary".to_string()),
            summary_text: "Summary seed.".to_string(),
            system_text: None,
            turn_suffix_text: None,
            metadata: None,
        })
        .await;
    assert_eq!(summary_seed["seed_kind"], "summary");
    assert_eq!(summary_seed["context_rev"], 1);

    // Switch surface/lock to fork (idle immediate) and turn with overrides.
    let switched = ws
        .command_ok(Command::SessionSwitch {
            session_id: "s1-fork".to_string(),
            persona_id: None,
            surface_id: Some("mic".to_string()),
        })
        .await;
    assert_eq!(switched["session_id"], "s1-fork");
    assert_eq!(switched["bindings"][0]["bound_session_id"], "s1-fork");
    assert!(switched["last_events"].as_array().unwrap().iter().any(|e| {
        e["type"] == "surface.switched" && e["data"]["to_session_id"] == "s1-fork"
    }));
    ws.command_ok(Command::TurnText {
        text: "fork question".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let fork_final = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "Fork reply.")
        .await;
    let fork_tid = fork_final.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == fork_tid)
        .await;
    let fork_history = read_history(&srv, "alice", "s1-fork");
    assert_eq!(fork_history.lines().count(), 2);
    assert!(fork_history.contains("first"));
    assert!(fork_history.contains("fork question"));
    assert!(!fork_history.contains("second"));
    // Source session history is unchanged; checkpoint identity differs.
    assert_eq!(read_history(&srv, "alice", "s1"), s1_history);
    let fork_snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(fork_snap["context_rev"], 2);
    assert_ne!(fork_snap["loom_checkpoint"].as_str().unwrap(), s1_checkpoint);
    let chats: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .collect();
    let fork_request = chats
        .iter()
        .find(|r| {
            let body = r.json_body();
            body["messages"]
                .as_array()
                .map(|m| m.iter().any(|msg| msg["content"] == "Fork system."))
                .unwrap_or(false)
        })
        .expect("fork turn request uses override system text");
    let fork_messages = fork_request.json_body()["messages"].as_array().unwrap().clone();
    let fork_roles: Vec<&str> = fork_messages
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(fork_roles[0], "system");
    assert_eq!(fork_messages[0]["content"], "Fork system.");
    assert!(fork_messages
        .iter()
        .any(|m| m["content"] == "Fork suffix."));
    assert!(!fork_request.json_body().to_string().contains("Keep replies short."));

    // Bootstrap session turn: summary seed rendered as separate developer
    // context and new turn appends after it.
    ws.command_ok(Command::SessionSwitch {
        session_id: "s1-boot".to_string(),
        persona_id: None,
        surface_id: Some("mic".to_string()),
    })
    .await;
    ws.command_ok(Command::TurnText {
        text: "boot question".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let boot_final = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "Boot reply.")
        .await;
    let boot_tid = boot_final.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == boot_tid)
        .await;
    let boot_history = read_history(&srv, "alice", "s1-boot");
    let lines: Vec<Value> = boot_history
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["type"], "compaction");
    assert_eq!(lines[1]["type"], "turn");
    assert_eq!(lines[1]["user_text"], "boot question");
    let chats: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .collect();
    let boot_request = chats
        .iter()
        .find(|r| {
            r.json_body()["messages"]
                .as_array()
                .map(|m| m.iter().any(|msg| msg["content"] == "Boot system."))
                .unwrap_or(false)
        })
        .expect("bootstrap turn request uses override system text");
    let boot_messages = boot_request.json_body()["messages"].as_array().unwrap().clone();
    assert!(boot_messages
        .iter()
        .any(|m| m["role"] == "developer" && m["content"] == "Remember green tea."));
    assert!(boot_messages
        .iter()
        .any(|m| m["content"] == "Boot suffix."));

    // Multi-persona: create bob/s1, attach (public protocol) and turn in
    // isolation; switching back to alice keeps independent histories.
    ws.command_ok(Command::PersonaCreate {
        persona_id: "bob".to_string(),
        display_name: Some("Bob".to_string()),
        defaults: None,
    })
    .await;
    ws.command_ok(Command::SessionCreate {
        persona_id: "bob".to_string(),
        session_id: "s1".to_string(),
        display_name: Some("Bob S1".to_string()),
        kind: None,
        owned_chat_session_id: None,
        system_text: Some("You are Bob.".to_string()),
        turn_suffix_text: None,
        metadata: None,
    })
    .await;
    let bob_view = ws.reattach("bob", "s1").await;
    assert_eq!(bob_view.persona_id, "bob");
    ws.command_ok(Command::SurfaceBind {
        surface_id: "mic".to_string(),
        modality: Some("utturn".to_string()),
        owner_agent: Some("turn-test".to_string()),
        session_id: Some("s1".to_string()),
    })
    .await;
    ws.command_ok(Command::TurnText {
        text: "bob hello".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let bob_final = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "Bob reply.")
        .await;
    let bob_tid = bob_final.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == bob_tid)
        .await;
    let bob_history = read_history(&srv, "bob", "s1");
    assert_eq!(bob_history.lines().count(), 1);
    assert!(bob_history.contains("bob hello"));
    assert!(!bob_history.contains("boot question"));
    // Persona-scoped Loom session keys prevent cross-persona collisions for
    // identical session ids (bob/s1 vs alice/s1).
    let all_chats: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .collect();
    let bob_chat = all_chats
        .iter()
        .find(|r| {
            r.json_body()["messages"]
                .as_array()
                .map(|m| m.iter().any(|msg| msg["content"] == "You are Bob."))
                .unwrap_or(false)
        })
        .expect("bob chat request");
    assert_eq!(bob_chat.header("x-loom-session"), Some("gabby-bob--s1"));
    let alice_chat = all_chats
        .iter()
        .find(|r| {
            r.json_body()["messages"]
                .as_array()
                .map(|m| m.iter().any(|msg| msg["content"] == "You are Gabby."))
                .unwrap_or(false)
        })
        .expect("alice chat request");
    assert_eq!(alice_chat.header("x-loom-session"), Some("gabby-alice--s1"));
    let alice_view = ws.reattach("alice", "s1-boot").await;
    assert_eq!(alice_view.persona_id, "alice");
    assert_eq!(alice_view.context_rev, 2);
    assert_eq!(read_history(&srv, "alice", "s1-boot"), boot_history);
    assert_eq!(read_history(&srv, "alice", "s1"), s1_history);
}


#[tokio::test]
async fn m5_barge_in_during_playback_interrupts_speech_and_records() {
    let fake = FakeLoom::start();
    fake.set_speech_pcm(vec![7u8, 0, 8, 0, 9, 0]);
    fake.set_speech_delay(300);
    fake.push_chat(content_plan(&["Playing speech."]));
    fake.push_chat(ack_plan());
    fake.push_chat(ack_plan()); // extension ack for barge-in record
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "say something".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    let turn_id = final_ev.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn_id)
        .await;
    ws.wait_event(|e| e.event_type == "playback.started" && e.data["kind"] == "response")
        .await;
    let barge = ws
        .command_ok(Command::BargeIn {
            text: Some("stop, listen to me".to_string()),
            utterance_id: None,
            audio_base64: None,
            media_type: None,
            surface_id: Some("mic".to_string()),
            sample_rate: None,
            channels: None,
            reason: Some("barge during speech".to_string()),
            cancel_queued_group: None,
            cancel_group: None,
        })
        .await;
    assert_eq!(barge["playback_interrupted"], 1);
    assert_eq!(barge["commit_race"], "idle");
    assert_eq!(barge["cancel_requested"], false);
    ws.wait_event(|e| {
        e.event_type == "playback.interrupted" && e.data["kind"] == "response"
    })
    .await;
    let barge_id = barge["barge_in_id"].as_str().unwrap().to_string();
    let recorded = ws
        .wait_event(|e| e.event_type == "barge_in.recorded" && e.data["barge_in_id"] == barge_id)
        .await;
    assert_eq!(recorded.data["context_rev"], 2);
    let history_text = read_history(&srv, "alice", "s1");
    let lines: Vec<Value> = history_text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["type"], "turn");
    assert_eq!(lines[1]["type"], "barge_in");
    assert_eq!(lines[1]["user_text"], "stop, listen to me");
}


#[tokio::test]
async fn m6_cooperative_compaction_after_soft_threshold_overlaps_playback_and_queue_waits() {
    let fake = FakeLoom::start();
    fake.set_speech_pcm(vec![1u8, 0, 2, 0]);
    fake.set_speech_delay(500);
    // Counts: turn1 preparing 850 (soft 800 < 850 < hard 900), post-commit
    // 850 -> schedule cooperative; compaction post blob 120; turn2 500/500.
    for count in [850u64, 850, 120, 500, 500] {
        fake.push_input_tokens(count);
    }
    fake.push_chat(content_plan(&["Hi."]));
    fake.push_chat(ack_plan());
    let summary = "The user said hello; remember green tea.";
    fake.push_chat(compaction_plan(summary, 220));
    fake.push_chat(ack_plan()); // candidate compacted context ack
    fake.push_chat(content_plan(&["After compact."]));
    fake.push_chat(ack_plan());
    let config = compaction_config(&fake.base_url());
    let srv = start_gateway_with_config(&fake, GatewayOptions::default(), config).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "first".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final_ev = ws.wait_event(|e| e.event_type == "response.final").await;
    let turn1 = final_ev.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn1)
        .await;
    let scheduled = ws
        .wait_event(|e| e.event_type == "context.compaction.scheduled")
        .await;
    assert_eq!(scheduled.data["kind"], "cooperative");
    assert_eq!(scheduled.data["trigger"], "soft_threshold");
    let started = ws.wait_event(|e| e.event_type == "context.compaction.started").await;
    assert_eq!(started.data["pre_tokens"], 850);
    ws.wait_event(|e| e.event_type == "context.budget" && e.data["period"] == "after_commit")
        .await;
    ws.wait_event(|e| e.event_type == "playback.started" && e.data["kind"] == "response")
        .await;

    // Snapshot and status show active compaction; admin trigger rejects while
    // compacting; barge-in/cancel cannot preempt it.
    let mid = ws.command_ok(Command::Snapshot).await;
    assert_eq!(mid["compaction"]["active"], true);
    assert_eq!(mid["compaction"]["kind"], "cooperative");
    let (code, _) = ws
        .command_err(Command::ContextCompact { mode: Some("cooperative".into()) })
        .await;
    assert_eq!(code, "compacting");
    let (code, _) = ws
        .command_err(Command::TurnCancel {
            reason: Some("cannot cancel compaction".into()),
            cancel_queued_group: None,
        })
        .await;
    assert_eq!(code, "not_cancellable");

    // New utterances arriving while Compacting are durably queued and wait;
    // a queued group can be cancelled without affecting compaction.
    ws.command_ok(Command::TurnText {
        text: "during compaction".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let doomed = ws
        .command_ok(Command::TurnText {
            text: "cancel this queued".to_string(),
            surface_id: Some("mic".to_string()),
            coalesce_group: None,
            cancel_group: Some("kill".to_string()),
        })
        .await;
    let doomed_entry = doomed["queue_entry"]["entry_id"].as_str().unwrap().to_string();
    let cancelled = ws
        .command_ok(Command::QueueCancelGroup {
            cancel_group: "kill".to_string(),
            reason: Some("cancel queued only".to_string()),
            session_id: None,
        })
        .await;
    assert_eq!(cancelled.as_array().unwrap().len(), 1);
    assert_eq!(cancelled[0]["entry_id"], doomed_entry);
    let mid = ws.command_ok(Command::Snapshot).await;
    assert_eq!(mid["compaction"]["active"], true);
    let states: Vec<(&str, &str)> = mid["queue"]
        .as_array()
        .unwrap()
        .iter()
        .map(|q| (q["state"].as_str().unwrap(), q["utterance_id"].as_str().unwrap()))
        .collect();
    assert!(states.iter().any(|(state, _)| *state == "queued"));
    assert!(states.iter().any(|(state, _)| *state == "cancelled"));

    let committed = ws.wait_event(|e| e.event_type == "context.compaction.committed").await;
    assert_eq!(committed.data["context_rev"], 2);
    assert_eq!(committed.data["kind"], "cooperative");
    assert_eq!(committed.data["trigger"], "soft_threshold");
    assert_eq!(committed.data["pre_tokens"], 850);
    assert_eq!(committed.data["post_tokens"], 120);
    assert_eq!(committed.data["summary_chars"], summary.chars().count());
    assert_eq!(committed.data["summary_blob_bytes"], summary.len());
    assert_eq!(committed.data["cache_rebuilt"], false);
    assert!(committed.data["cache_error"].is_null());
    assert_eq!(
        committed.data["archive_path"],
        "sessions/s1/history-archive/1.jsonl"
    );
    assert_eq!(
        committed.data["snapshot_path"],
        "sessions/s1/history-snapshots/2.jsonl"
    );
    assert_eq!(committed.data["stats"]["cooperative_started"], 1);
    assert_eq!(committed.data["stats"]["committed"], 1);
    assert_eq!(committed.data["stats"]["emergency_compactions"], 0);
    // Compaction committed while response speech playback is still running.
    assert!(ws
        .seen_event(|e| e.event_type == "playback.finished" && e.data["kind"] == "response")
        .is_none());
    ws.wait_event(|e| e.event_type == "playback.finished" && e.data["kind"] == "response")
        .await;
    ws.wait_event(|e| e.event_type == "checkpoint.pinned" && e.data["compaction"] == true)
        .await;

    // Canonical rev2 snapshot is a single compaction blob; old turn
    // archived; instructions untouched. (The queued turn may already be
    // consuming the blob live after compaction completes.)
    let snapshot2 = std::fs::read_to_string(srv.paths.session_snapshot_path("alice", "s1", 2)).unwrap();
    assert_eq!(snapshot2.lines().count(), 1);
    let blob: Value = serde_json::from_str(snapshot2.lines().next().unwrap()).unwrap();
    assert_eq!(blob["type"], "compaction");
    assert_eq!(blob["summary_text"], summary);
    assert_eq!(blob["metadata"]["trigger"], "soft_threshold");
    assert_eq!(blob["metadata"]["pre_tokens"], 850);
    let archive = std::fs::read_to_string(srv.paths.session_archive_path("alice", "s1", 1)).unwrap();
    assert_eq!(archive.lines().count(), 1);
    assert!(archive.contains("first"));
    assert!(archive.contains("Hi."));
    assert!(srv.paths.session_snapshot_path("alice", "s1", 1).exists());
    assert_eq!(
        std::fs::read_to_string(srv.paths.session_system_path("alice", "s1")).unwrap(),
        "You are Gabby."
    );
    assert_eq!(
        std::fs::read_to_string(srv.paths.session_turn_suffix_path("alice", "s1")).unwrap(),
        "Keep replies short."
    );

    // The queued utterance now processes after compaction (cancelled one does
    // not), using the compacted context + unchanged turn suffix.
    let final2 = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "After compact.")
        .await;
    let turn2 = final2.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn2)
        .await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 3);
    assert!(snap["active_turn"].is_null());
    assert!(snap["compaction"]["active"] == false || snap["compaction"].is_object());
    let history2 = read_history(&srv, "alice", "s1");
    let lines: Vec<Value> = history2
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["type"], "compaction");
    assert_eq!(lines[1]["type"], "turn");
    assert_eq!(lines[1]["user_text"], "during compaction");
    assert_eq!(lines[1]["assistant"]["text"], "After compact.");
    assert!(!history2.contains("cancel this queued"));
    assert!(!history2.contains(COMPACTION_INSTRUCTION));
    assert!(!history2.contains(EXTENSION_INSTRUCTION));
    let log_text = read_session_log(&srv, "alice", "s1");
    for forbidden in [
        COMPACTION_INSTRUCTION,
        "Context compaction turn",
        "\"tool_calls\"",
        "call-compact",
        "context-ack",
    ] {
        assert!(!log_text.contains(forbidden), "session log leaked {forbidden:?}");
    }
    assert!(log_text.contains("context.compaction.scheduled"));
    assert!(log_text.contains("context.compaction.started"));
    assert!(log_text.contains("context.compaction.committed"));

    // Requests: compaction turn carried only compaction.commit + ephemeral
    // compaction instruction; next turn saw the blob as developer context.
    let chats: Vec<Value> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .map(|r| r.json_body())
        .collect();
    let compaction_request = chats
        .iter()
        .find(|body| {
            body.get("tools")
                .and_then(Value::as_array)
                .map(|tools| {
                    tools.len() == 1
                        && tools[0]["function"]["name"] == "compaction.commit"
                })
                .unwrap_or(false)
        })
        .expect("compaction model request");
    let compaction_messages = compaction_request["messages"].as_array().unwrap();
    assert!(compaction_messages
        .iter()
        .any(|m| m["content"] == COMPACTION_INSTRUCTION));
    assert!(!compaction_request.to_string().contains("Control channel (v1)"));
    let after_request = chats
        .iter()
        .find(|body| {
            body["messages"].as_array().map(|msgs| {
                msgs.iter().any(|m| m["content"] == "during compaction")
            }).unwrap_or(false)
        })
        .expect("next turn request after compaction");
    let after_messages = after_request["messages"].as_array().unwrap();
    let roles: Vec<&str> = after_messages
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles[0], "system");
    assert_eq!(after_messages[0]["content"], "You are Gabby.");
    assert_eq!(after_messages[1]["role"], "developer");
    assert_eq!(after_messages[1]["content"], summary);
    assert!(after_messages
        .iter()
        .any(|m| m["content"] == "Keep replies short."));
    assert_eq!(after_messages.last().unwrap()["content"], "during compaction");
    assert!(!after_request.to_string().contains(COMPACTION_INSTRUCTION));

    let stats = ws.command_ok(Command::ContextStats).await;
    assert_eq!(stats["thresholds"]["output_headroom_tokens"], 0);
    assert_eq!(stats["compaction_stats"]["cooperative_started"], 1);
    assert_eq!(stats["compaction_stats"]["committed"], 1);
    assert_eq!(stats["compaction_stats"]["emergency_compactions"], 0);
    assert_eq!(stats["compaction_stats"]["last"]["status"], "committed");
    assert_eq!(stats["last_compaction"]["pre_tokens"], 850);
    assert_eq!(stats["last_compaction"]["post_tokens"], 120);
}

#[tokio::test]
async fn m6_hard_budget_forces_compaction_before_admitting_turn() {
    let fake = FakeLoom::start();
    // turn1: 100/100; turn2 preparing 950 -> forced compaction; blob post 120;
    // retry preparing 200; turn2 post 200.
    for count in [100u64, 100, 950, 120, 200, 200] {
        fake.push_input_tokens(count);
    }
    fake.push_chat(content_plan(&["First."]));
    fake.push_chat(ack_plan());
    fake.push_chat(compaction_plan("Compact summary for forced retry.", 0));
    fake.push_chat(ack_plan());
    fake.push_chat(content_plan(&["Second after compaction."]));
    fake.push_chat(ack_plan());
    let config = compaction_config(&fake.base_url());
    let srv = start_gateway_with_config(&fake, GatewayOptions::default(), config).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "first".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final1 = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "First.")
        .await;
    let turn1 = final1.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn1)
        .await;

    ws.command_ok(Command::TurnText {
        text: "second question".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let budget = ws
        .wait_event(|e| {
            e.event_type == "context.budget"
                && e.data["period"] == "before_turn"
                && e.data["hard_exceeded"] == true
        })
        .await;
    assert_eq!(budget.data["action"], "compact_forced");
    assert_eq!(budget.data["input_tokens"], 950);
    assert_eq!(budget.data["hard_reason"], "hard_threshold");
    let scheduled = ws
        .wait_event(|e| e.event_type == "context.compaction.scheduled" && e.data["kind"] == "forced")
        .await;
    assert_eq!(scheduled.data["trigger"], "hard_budget");
    let committed = ws.wait_event(|e| e.event_type == "context.compaction.committed").await;
    assert_eq!(committed.data["context_rev"], 2);
    assert_eq!(committed.data["kind"], "forced");
    assert_eq!(committed.data["trigger"], "hard_budget");
    assert_eq!(committed.data["pre_tokens"], 950);
    assert_eq!(committed.data["post_tokens"], 120);
    assert_eq!(committed.data["stats"]["forced_started"], 1);
    assert_eq!(committed.data["stats"]["emergency_compactions"], 1);
    // The pending turn was not admitted until compaction finished; it retries
    // against the compacted canonical blob and commits rev3.
    let final2 = ws
        .wait_event(|e| {
            e.event_type == "response.final"
                && e.data["outcome"]["text"] == "Second after compaction."
        })
        .await;
    let turn2 = final2.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn2)
        .await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 3);
    assert!(snap["active_turn"].is_null());
    let history_text = read_history(&srv, "alice", "s1");
    let lines: Vec<Value> = history_text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["type"], "compaction");
    assert_eq!(lines[0]["summary_text"], "Compact summary for forced retry.");
    assert_eq!(lines[1]["type"], "turn");
    assert_eq!(lines[1]["user_text"], "second question");
    assert_eq!(lines[1]["assistant"]["text"], "Second after compaction.");
    let archive = std::fs::read_to_string(srv.paths.session_archive_path("alice", "s1", 1)).unwrap();
    assert!(archive.contains("First."));
    assert_eq!(
        std::fs::read_to_string(srv.paths.session_system_path("alice", "s1")).unwrap(),
        "You are Gabby."
    );
    // Second turn request included the compacted blob context.
    let chats: Vec<Value> = fake
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/chat/completions")
        .map(|r| r.json_body())
        .collect();
    let turn2_request = chats
        .iter()
        .find(|body| {
            body["messages"]
                .as_array()
                .map(|msgs| msgs.iter().any(|m| m["content"] == "second question"))
                .unwrap_or(false)
        })
        .expect("retried turn request");
    let msgs = turn2_request["messages"].as_array().unwrap();
    assert!(msgs
        .iter()
        .any(|m| m["role"] == "developer" && m["content"] == "Compact summary for forced retry."));
    assert!(msgs
        .iter()
        .any(|m| m["role"] == "developer" && m["content"] == "Keep replies short."));
    // Order: budget hard_exceeded -> compaction scheduled/committed -> final.
    let order = |pred: &dyn Fn(&SessionEvent) -> bool| -> usize {
        ws.events.iter().position(|e| pred(e)).unwrap()
    };
    let idx_hard = order(&|e| {
        e.event_type == "context.budget"
            && e.data["period"] == "before_turn"
            && e.data["action"] == "compact_forced"
    });
    let idx_started = order(&|e| e.event_type == "context.compaction.started");
    let idx_committed = order(&|e| e.event_type == "context.compaction.committed");
    let idx_final2 = order(&|e| {
        e.event_type == "response.final"
            && e.data["outcome"]["text"] == "Second after compaction."
    });
    assert!(idx_hard < idx_started && idx_started < idx_committed && idx_committed < idx_final2);
    let stats = ws.command_ok(Command::ContextStats).await;
    assert_eq!(stats["compaction_stats"]["forced_started"], 1);
    assert_eq!(stats["compaction_stats"]["emergency_compactions"], 1);
    assert_eq!(stats["compaction_stats"]["cooperative_started"], 0);
}

#[tokio::test]
async fn m6_compaction_failure_keeps_old_context_and_processes_queued_after() {
    let fake = FakeLoom::start();
    // turn1 soft trigger 850/850; compaction model returns prose without
    // tool call after delay -> explicit failure; queued turn2 then runs.
    for count in [850u64, 850, 500, 500] {
        fake.push_input_tokens(count);
    }
    fake.push_chat(content_plan(&["Hi."]));
    fake.push_chat(ack_plan());
    fake.push_chat(delayed_plan("I refuse to call the tool.", 180));
    fake.push_chat(content_plan(&["Still works."]));
    fake.push_chat(ack_plan());
    let config = compaction_config(&fake.base_url());
    let srv = start_gateway_with_config(&fake, GatewayOptions::default(), config).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "first".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final1 = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "Hi.")
        .await;
    let turn1 = final1.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn1)
        .await;
    ws.wait_event(|e| e.event_type == "context.compaction.started").await;
    ws.command_ok(Command::TurnText {
        text: "after failed compaction".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let failed = ws.wait_event(|e| e.event_type == "context.compaction.failed").await;
    assert_eq!(failed.data["kind"], "cooperative");
    assert!(failed.data["reason"].as_str().unwrap().contains("exactly one compaction.commit"));
    assert_eq!(failed.data["stats"]["failed"], 1);
    let error = ws
        .wait_event(|e| e.event_type == "error" && e.data["source"] == "compaction")
        .await;
    assert_eq!(error.data["code"], "compaction_failed");
    // Old history is still effective (only turn1) before the queued turn runs.
    let history_after_failure = read_history(&srv, "alice", "s1");
    assert_eq!(history_after_failure.lines().count(), 1);
    assert!(history_after_failure.contains("\"turn\""));
    assert!(history_after_failure.contains("first"));
    assert!(history_after_failure.contains("Hi."));
    assert!(!srv.paths.session_archive_path("alice", "s1", 1).exists());
    // Queued turn processes after failed compaction and succeeds.
    let final2 = ws
        .wait_event(|e| {
            e.event_type == "response.final" && e.data["outcome"]["text"] == "Still works."
        })
        .await;
    let turn2 = final2.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn2)
        .await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 2);
    assert!(snap["active_turn"].is_null());
    let history = read_history(&srv, "alice", "s1");
    assert_eq!(history.lines().count(), 2);
    assert!(history.contains("after failed compaction"));
    assert!(!history.contains("compaction.commit"));
    let stats = ws.command_ok(Command::ContextStats).await;
    assert_eq!(stats["compaction_stats"]["failed"], 1);
    assert_eq!(stats["compaction_stats"]["committed"], 0);
    assert_eq!(stats["compaction_stats"]["last"]["status"], "failed");
}

#[tokio::test]
async fn m6_compaction_is_not_cancellable_and_barge_in_queues_until_after_commit() {
    let fake = FakeLoom::start();
    // turn1 850/850 soft -> compaction delayed 220ms; blob post 120; barge-in
    // record token count 140.
    for count in [850u64, 850, 120, 140] {
        fake.push_input_tokens(count);
    }
    fake.push_chat(content_plan(&["Hi."]));
    fake.push_chat(ack_plan());
    fake.push_chat(compaction_plan("Compacted before barge-in.", 220));
    fake.push_chat(ack_plan()); // candidate compacted ack
    fake.push_chat(ack_plan()); // barge-in extension ack
    let config = compaction_config(&fake.base_url());
    let srv = start_gateway_with_config(&fake, GatewayOptions::default(), config).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "first".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final1 = ws
        .wait_event(|e| e.event_type == "response.final" && e.data["outcome"]["text"] == "Hi.")
        .await;
    let turn1 = final1.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn1)
        .await;
    ws.wait_event(|e| e.event_type == "context.compaction.started").await;

    // Cancel rejected; interrupt partial; barge-in queued after compaction.
    let (code, _) = ws
        .command_err(Command::TurnCancel {
            reason: Some("stop compaction".into()),
            cancel_queued_group: None,
        })
        .await;
    assert_eq!(code, "not_cancellable");
    let interrupt = ws
        .command_ok(Command::Interrupt {
            reason: Some("interrupt".into()),
            cancel_queued_group: None,
        })
        .await;
    assert_eq!(interrupt["accepted"], false);
    assert_eq!(interrupt["partial"], true);
    assert!(interrupt["reason"]
        .as_str()
        .unwrap()
        .contains("not_cancellable:compacting"));
    let barge = ws
        .command_ok(Command::BargeIn {
            text: Some("queued barge-in".to_string()),
            utterance_id: None,
            audio_base64: None,
            media_type: None,
            surface_id: Some("mic".to_string()),
            sample_rate: None,
            channels: None,
            reason: Some("barge during compaction".to_string()),
            cancel_queued_group: None,
            cancel_group: None,
        })
        .await;
    assert_eq!(barge["queued_after_commit"], true);
    assert_eq!(barge["commit_race"], "after_commit");
    assert_eq!(barge["cancel_requested"], false);
    let barge_id = barge["barge_in_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "barge_in.requested").await;
    let committed = ws.wait_event(|e| e.event_type == "context.compaction.committed").await;
    assert_eq!(committed.data["context_rev"], 2);
    assert_eq!(committed.data["stats"]["failed"], 0);
    let recorded = ws
        .wait_event(|e| e.event_type == "barge_in.recorded" && e.data["barge_in_id"] == barge_id)
        .await;
    assert_eq!(recorded.data["context_rev"], 3);
    assert_eq!(recorded.data["user_text"], "queued barge-in");
    assert!(ws
        .seen_event(|e| e.event_type == "context.compaction.failed")
        .is_none());
    assert!(ws.seen_event(|e| e.event_type == "turn.cancelled").is_none());
    let history_text = read_history(&srv, "alice", "s1");
    let lines: Vec<Value> = history_text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["type"], "compaction");
    assert_eq!(lines[1]["type"], "barge_in");
    assert_eq!(lines[1]["user_text"], "queued barge-in");
    ws.wait_event(|e| {
        e.event_type == "turn.phase" && e.data["phase"] == "idle" && e.data["turn_id"] == barge_id
    })
    .await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 3);
    assert!(snap["active_turn"].is_null());
    assert!(snap["pending_barge_in"].is_null());
}

#[tokio::test]
async fn m6_admin_compaction_pin_failure_rebuilds_cache_and_recovers_on_next_turn() {
    let fake = FakeLoom::start();
    for count in [42u64, 42, 10, 42, 42] {
        fake.push_input_tokens(count);
    }
    fake.push_chat(content_plan(&["Before admin compaction."]));
    fake.push_chat(ack_plan());
    fake.push_chat(compaction_plan("Admin compacted summary.", 0));
    fake.push_chat(ack_plan()); // candidate compacted ack
    fake.push_chat(ack_plan()); // rebuild ack after pin failure
    fake.push_chat(content_plan(&["After rebuild recovery."]));
    fake.push_chat(ack_plan());
    let srv = start_gateway(&fake, GatewayOptions::default()).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "hello".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final1 = ws
        .wait_event(|e| {
            e.event_type == "response.final"
                && e.data["outcome"]["text"] == "Before admin compaction."
        })
        .await;
    let turn1 = final1.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn1)
        .await;
    // Persistent checkpoint pin failure through compaction and rebuild.
    fake.set_checkpoint_error(
        404,
        json!({"error": {"message": "checkpoint store gone", "code": "NOT_FOUND", "type": "loom_request_error"}}),
    );

    // Admin trigger while a turn is active is rejected; idle accepts.
    let started = ws
        .command_ok(Command::ContextCompact { mode: Some("forced".into()) })
        .await;
    assert_eq!(started["started"], true);
    assert_eq!(started["kind"], "forced");
    assert_eq!(started["trigger"], "admin");
    let (code, _) = ws
        .command_err(Command::ContextCompact { mode: Some("forced".into()) })
        .await;
    assert_eq!(code, "compacting");
    let committed = ws.wait_event(|e| e.event_type == "context.compaction.committed").await;
    assert_eq!(committed.data["context_rev"], 2);
    assert_eq!(committed.data["trigger"], "admin");
    assert_eq!(committed.data["post_tokens"], 10);
    assert_eq!(committed.data["cache_rebuilt"], false);
    assert!(committed.data["cache_error"].is_string());
    assert_eq!(committed.data["stats"]["forced_started"], 1);
    assert_eq!(committed.data["stats"]["emergency_compactions"], 0); // admin, not hard budget
    ws.wait_event(|e| e.event_type == "context.rebuilding").await;
    let rebuild_failed = ws.wait_event(|e| e.event_type == "context.rebuild_failed").await;
    assert_eq!(rebuild_failed.data["context_rev"], 2);
    ws.wait_event(|e| e.event_type == "error" && e.data["source"] == "compaction_cache")
        .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "idle")
        .await;
    // Canonical history is the committed blob (valid, no half-compacted state)
    // while the cache is explicitly RebuildingContext.
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 1);
    let blob: Value = serde_json::from_str(history_text.lines().next().unwrap()).unwrap();
    assert_eq!(blob["type"], "compaction");
    assert_eq!(blob["summary_text"], "Admin compacted summary.");
    let stats = ws.command_ok(Command::ContextStats).await;
    assert!(stats["cache"]["status"]["rebuilding_context"].is_object());
    assert_eq!(stats["compaction_stats"]["last"]["status"], "committed");
    assert_eq!(stats["last_compaction"]["trigger"], "admin");

    // Restore checkpoints: the next turn rebuilds from canonical blob during
    // extension and pins; cache returns Ready.
    fake.clear_checkpoint_error();
    ws.command_ok(Command::TurnText {
        text: "after rebuild".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    let final2 = ws
        .wait_event(|e| {
            e.event_type == "response.final"
                && e.data["outcome"]["text"] == "After rebuild recovery."
        })
        .await;
    let turn2 = final2.data["turn_id"].as_str().unwrap().to_string();
    ws.wait_event(|e| e.event_type == "turn.completed" && e.data["turn_id"] == turn2)
        .await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 3);
    assert!(snap["active_turn"].is_null());
    let stats = ws.command_ok(Command::ContextStats).await;
    assert_eq!(stats["cache"]["status"], "ready");
    let history2 = read_history(&srv, "alice", "s1");
    let lines: Vec<Value> = history2
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["type"], "compaction");
    assert_eq!(lines[1]["type"], "turn");
    assert_eq!(lines[1]["user_text"], "after rebuild");
    assert_eq!(lines[1]["assistant"]["text"], "After rebuild recovery.");
}


#[tokio::test]
async fn m6_admin_compaction_rejects_active_turn_and_compacts_empty_history() {
    let fake = FakeLoom::start();
    // Hold-open active turn for the active-turn rejection check.
    fake.push_chat(FakeChatResponse::sse_hold_open(
        vec![FakeWrite::data_json(&chunk(json!({"role": "assistant"}), None))],
        20,
    ));
    fake.push_chat(compaction_plan("Fresh session summary.", 0));
    fake.push_chat(ack_plan());
    let config = compaction_config(&fake.base_url());
    let srv = start_gateway_with_config(&fake, GatewayOptions::default(), config).await;
    let mut ws = TestWs::connect(srv.addr).await;
    let _ = setup_session(&mut ws, "alice", "s1").await;
    ws.command_ok(Command::TurnText {
        text: "active".to_string(),
        surface_id: Some("mic".to_string()),
        coalesce_group: None,
        cancel_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "generating")
        .await;
    let (code, _) = ws
        .command_err(Command::ContextCompact { mode: Some("forced".into()) })
        .await;
    assert_eq!(code, "turn_active");
    let (code, _) = ws
        .command_err(Command::ContextCompact { mode: Some("bogus".into()) })
        .await;
    assert_eq!(code, "invalid_request");
    ws.command_ok(Command::TurnCancel {
        reason: Some("clear active turn".to_string()),
        cancel_queued_group: None,
    })
    .await;
    ws.wait_event(|e| e.event_type == "turn.cancelled").await;
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "idle")
        .await;
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 0);
    assert!(snap["active_turn"].is_null());
    // Admin cooperative trigger on an empty session compacts to a blob at rev1.
    let started = ws
        .command_ok(Command::ContextCompact { mode: Some("cooperative".into()) })
        .await;
    assert_eq!(started["started"], true);
    assert_eq!(started["kind"], "cooperative");
    let committed = ws.wait_event(|e| e.event_type == "context.compaction.committed").await;
    assert_eq!(committed.data["context_rev"], 1);
    assert_eq!(committed.data["trigger"], "admin");
    assert_eq!(committed.data["kind"], "cooperative");
    assert!(committed.data["archive_path"].is_null());
    ws.wait_event(|e| e.event_type == "turn.phase" && e.data["phase"] == "idle")
        .await;
    let history_text = read_history(&srv, "alice", "s1");
    assert_eq!(history_text.lines().count(), 1);
    let blob: Value = serde_json::from_str(history_text.lines().next().unwrap()).unwrap();
    assert_eq!(blob["type"], "compaction");
    assert_eq!(blob["summary_text"], "Fresh session summary.");
    assert_eq!(blob["metadata"]["archived_from_rev"], 0);
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["context_rev"], 1);
    assert!(snap["active_turn"].is_null());
}
