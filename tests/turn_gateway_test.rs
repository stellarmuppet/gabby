// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use gabby::config::{GabbyConfig, GabbyPaths, JsonlLogger, ModelAlias};
use gabby::daemons::{encode_wav_pcm16, serve_http, Gateway, GatewayOptions, EXTENSION_INSTRUCTION};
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
    let store = open_persona(&srv.paths, persona).unwrap();
    let path = store.resolve_path(&format!("sessions/{session}/history.jsonl"));
    std::fs::read_to_string(path).unwrap()
}

fn read_session_log(srv: &TestServer, persona: &str, session: &str) -> String {
    let store = open_persona(&srv.paths, persona).unwrap();
    let path = store.resolve_path(&format!("sessions/{session}/log.jsonl"));
    std::fs::read_to_string(path).unwrap()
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
        assert_eq!(req.header("x-loom-session"), Some("gabby-s1"));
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
    assert_eq!(ext_roles, vec!["system", "user", "assistant", "developer"]);
    assert_eq!(ext_messages[1]["content"], "hi");
    assert_eq!(ext_messages[2]["content"], "Hello there");
    assert_eq!(ext_messages[3]["content"], EXTENSION_INSTRUCTION);

    let token_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.path == "/v1/chat/completions/input_tokens")
        .collect();
    assert_eq!(token_requests.len(), 1);
    assert_eq!(token_requests[0].header("x-loom-session"), None);
    assert_eq!(token_requests[0].header("x-loom-checkpoint"), None);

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
    let cancel = ws.command_ok(Command::TurnCancel { reason: Some("test".to_string()) }).await;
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
    let (code, _) = ws.command_err(Command::TurnCancel { reason: None }).await;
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
    assert_eq!(roles, vec!["system", "user", "assistant", "developer"]);
    assert_eq!(messages[1]["content"], "extend me");
    assert_eq!(messages[2]["content"], "Committed answer.");
    assert_eq!(messages[3]["content"], EXTENSION_INSTRUCTION);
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
    let (code, message) = ws.command_err(Command::TurnCancel { reason: Some("too late".into()) }).await;
    assert_eq!(code, "not_cancellable", "message: {message}");
    let snap = ws.command_ok(Command::Snapshot).await;
    assert_eq!(snap["active_turn"]["phase"], "extending_context");
    assert_eq!(snap["context_rev"], 1);
    assert!(ws
        .seen_event(|e| e.event_type == "turn.cancelled")
        .is_none());
}
