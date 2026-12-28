// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Deterministic fake Loom fixture server for tests (plain std TCP HTTP/1.1
//! server, no GPU/network). Supports chat SSE streaming (including split
//! writes/hold-open cancellation), tool calls, errors, input_tokens,
//! checkpoints (pin/suspend/delete/restart loss), transcription multipart,
//! speech SSE/PCM streams, and `/v1/status`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use base64::Engine;
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl RecordedRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    pub fn json_body(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }

    pub fn body_text(&self) -> String {
        String::from_utf8_lossy(&self.body).to_string()
    }
}

#[derive(Debug, Clone)]
pub struct FakeWrite {
    pub bytes: Vec<u8>,
    pub delay_ms: u64,
}

impl FakeWrite {
    pub fn raw(bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            bytes: bytes.into(),
            delay_ms: 0,
        }
    }

    pub fn delayed(bytes: impl Into<Vec<u8>>, delay_ms: u64) -> Self {
        Self {
            bytes: bytes.into(),
            delay_ms,
        }
    }

    pub fn data_json(value: &Value) -> Self {
        Self::raw(format!(
            "data: {}\n\n",
            serde_json::to_string(value).expect("fixture json")
        ))
    }

    pub fn event_json(event: &str, value: &Value) -> Self {
        Self::raw(format!(
            "event: {}\ndata: {}\n\n",
            event,
            serde_json::to_string(value).expect("fixture json")
        ))
    }

    pub fn done() -> Self {
        Self::raw("data: [DONE]\n\n")
    }
}

fn chat_chunk(id: &str, model: &str, delta: Value, finish_reason: Option<&str>) -> Value {
    let mut choice = json!({
        "index": 0,
        "delta": delta,
        "finish_reason": finish_reason,
        "logprobs": null,
    });
    if finish_reason.is_none() {
        choice["finish_reason"] = Value::Null;
    }
    json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [choice],
        "usage": null,
    })
}

/// Build standard SSE writes for one chat completion (role, content chunks,
/// finish, usage/timings, DONE).
pub fn default_chat_writes(model: &str, content_parts: &[&str]) -> Vec<FakeWrite> {
    let mut writes = Vec::new();
    writes.push(FakeWrite::data_json(&chat_chunk(
        "fake-chat-1",
        model,
        json!({"role": "assistant"}),
        None,
    )));
    for part in content_parts {
        writes.push(FakeWrite::data_json(&chat_chunk(
            "fake-chat-1",
            model,
            json!({"content": part}),
            None,
        )));
    }
    writes.push(FakeWrite::data_json(&chat_chunk(
        "fake-chat-1",
        model,
        json!({}),
        Some("stop"),
    )));
    writes.push(FakeWrite::data_json(&json!({
        "id": "fake-chat-1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [],
        "usage": {
            "prompt_tokens": 12,
            "completion_tokens": 3,
            "total_tokens": 15,
            "prompt_tokens_details": {"cached_tokens": 4}
        },
        "timings": {
            "cache_n": 4,
            "prompt_n": 8,
            "prompt_ms": 1.5,
            "prompt_per_second": 5333.3,
            "predicted_n": 3,
            "predicted_ms": 2.0,
            "predicted_per_second": 1000.0,
            "queue_ms": 0.1
        }
    })));
    writes.push(FakeWrite::done());
    writes
}

#[derive(Debug, Clone)]
pub enum FakeChatResponse {
    Sse {
        writes: Vec<FakeWrite>,
        hold_open: bool,
        hold_interval_ms: u64,
    },
    JsonError {
        status: u16,
        body: Value,
    },
}

impl FakeChatResponse {
    pub fn sse(writes: Vec<FakeWrite>) -> Self {
        FakeChatResponse::Sse {
            writes,
            hold_open: false,
            hold_interval_ms: 20,
        }
    }

    pub fn sse_hold_open(writes: Vec<FakeWrite>, hold_interval_ms: u64) -> Self {
        FakeChatResponse::Sse {
            writes,
            hold_open: true,
            hold_interval_ms,
        }
    }

    pub fn error(status: u16, body: Value) -> Self {
        FakeChatResponse::JsonError { status, body }
    }
}

impl Default for FakeChatResponse {
    fn default() -> Self {
        FakeChatResponse::sse(default_chat_writes("fake-chat-deployment", &["Hello from fake"]))
    }
}

#[derive(Debug, Clone)]
struct FakeCheckpoint {
    position: u64,
    pinned: bool,
    host_snapshot_bytes: u64,
}

#[derive(Debug, Clone)]
struct FakeSession {
    position: u64,
}

struct FakeState {
    requests: Vec<RecordedRequest>,
    chat_plans: VecDeque<FakeChatResponse>,
    input_tokens: u64,
    input_tokens_plan: VecDeque<u64>,
    input_tokens_error: Option<(u16, Value)>,
    transcribe_text: String,
    transcribe_timings: Value,
    transcribe_error: Option<(u16, Value)>,
    transcribe_delay_ms: u64,
    speech_pcm: Vec<u8>,
    speech_delay_ms: u64,
    speech_error: Option<(u16, Value)>,
    status_deployments: Vec<Value>,
    status_error: Option<(u16, Value)>,
    sessions: BTreeMap<String, FakeSession>,
    checkpoints: BTreeMap<String, FakeCheckpoint>,
    busy_sessions: BTreeSet<String>,
    suspend_supported: bool,
    checkpoint_error: Option<(u16, Value)>,
    cancel_observed: bool,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            requests: Vec::new(),
            chat_plans: VecDeque::new(),
            input_tokens: 42,
            input_tokens_plan: VecDeque::new(),
            input_tokens_error: None,
            transcribe_text: "Recognized speech.".to_string(),
            transcribe_timings: json!({
                "sample_rate": 16000,
                "channels": 1,
                "input_audio_ms": 1000.0,
                "service_ms": 12.5,
                "first_transcript_ms": 5.0,
                "service_realtime_factor": 0.0125
            }),
            transcribe_error: None,
            transcribe_delay_ms: 0,
            speech_pcm: vec![0u8, 0, 1, 0],
            speech_delay_ms: 0,
            speech_error: None,
            status_deployments: Vec::new(),
            status_error: None,
            sessions: BTreeMap::new(),
            checkpoints: BTreeMap::new(),
            busy_sessions: BTreeSet::new(),
            suspend_supported: true,
            checkpoint_error: None,
            cancel_observed: false,
        }
    }
}

pub struct FakeLoom {
    addr: SocketAddr,
    state: Arc<Mutex<FakeState>>,
    shutdown: Arc<AtomicBool>,
}

impl FakeLoom {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake loom");
        listener.set_nonblocking(true).expect("nonblocking listener");
        let addr = listener.local_addr().expect("local addr");
        let state = Arc::new(Mutex::new(FakeState::default()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_state = Arc::clone(&state);
        let thread_shutdown = Arc::clone(&shutdown);
        thread::spawn(move || {
            while !thread_shutdown.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let state = Arc::clone(&thread_state);
                        let shutdown = Arc::clone(&thread_shutdown);
                        thread::spawn(move || {
                            let _ = handle_connection(stream, state, shutdown);
                        });
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            state,
            shutdown,
        }
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state.lock().unwrap().requests.clone()
    }

    pub fn take_requests(&self) -> Vec<RecordedRequest> {
        std::mem::take(&mut self.state.lock().unwrap().requests)
    }

    pub fn push_chat(&self, response: FakeChatResponse) {
        self.state.lock().unwrap().chat_plans.push_back(response);
    }

    pub fn set_input_tokens(&self, count: u64) {
        self.state.lock().unwrap().input_tokens = count;
    }

    /// Queue one-shot input_tokens counts consumed in call order before
    /// falling back to `set_input_tokens`/default.
    pub fn push_input_tokens(&self, count: u64) {
        self.state.lock().unwrap().input_tokens_plan.push_back(count);
    }

    pub fn set_input_tokens_error(&self, status: u16, body: Value) {
        self.state.lock().unwrap().input_tokens_error = Some((status, body));
    }

    pub fn set_transcribe(&self, text: &str, timings: Value) {
        let mut state = self.state.lock().unwrap();
        state.transcribe_text = text.to_string();
        state.transcribe_timings = timings;
    }

    pub fn set_transcribe_error(&self, status: u16, body: Value) {
        self.state.lock().unwrap().transcribe_error = Some((status, body));
    }

    pub fn set_transcribe_delay(&self, delay_ms: u64) {
        self.state.lock().unwrap().transcribe_delay_ms = delay_ms;
    }

    pub fn set_speech_pcm(&self, pcm: Vec<u8>) {
        self.state.lock().unwrap().speech_pcm = pcm;
    }

    pub fn set_speech_error(&self, status: u16, body: Value) {
        self.state.lock().unwrap().speech_error = Some((status, body));
    }

    /// Delay SSE audio delta delivery after response headers (lets tests hold
    /// an active playback open to exercise interrupt/barge-in).
    pub fn set_speech_delay(&self, delay_ms: u64) {
        self.state.lock().unwrap().speech_delay_ms = delay_ms;
    }

    pub fn set_status_deployments(&self, deployments: Vec<Value>) {
        self.state.lock().unwrap().status_deployments = deployments;
    }

    pub fn set_status_error(&self, status: u16, body: Value) {
        self.state.lock().unwrap().status_error = Some((status, body));
    }

    pub fn set_session_busy(&self, session_key: &str, busy: bool) {
        let mut state = self.state.lock().unwrap();
        if busy {
            state.busy_sessions.insert(session_key.to_string());
        } else {
            state.busy_sessions.remove(session_key);
        }
    }

    pub fn set_suspend_supported(&self, supported: bool) {
        self.state.lock().unwrap().suspend_supported = supported;
    }

    pub fn set_checkpoint_error(&self, status: u16, body: Value) {
        self.state.lock().unwrap().checkpoint_error = Some((status, body));
    }

    pub fn clear_checkpoint_error(&self) {
        self.state.lock().unwrap().checkpoint_error = None;
    }

    pub fn simulate_restart(&self) {
        let mut state = self.state.lock().unwrap();
        state.sessions.clear();
        state.checkpoints.clear();
        state.busy_sessions.clear();
    }

    pub fn cancel_observed(&self) -> bool {
        self.state.lock().unwrap().cancel_observed
    }
}

impl Drop for FakeLoom {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }
}

struct ParsedRequest {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn read_request(stream: &mut TcpStream) -> std::io::Result<Option<ParsedRequest>> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = find_headers_end(&buffer) {
            break pos;
        }
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            if buffer.is_empty() {
                return Ok(None);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed before headers",
            ));
        }
        buffer.extend_from_slice(&chunk[..n]);
        if buffer.len() > 16 * 1024 * 1024 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "request headers too large",
            ));
        }
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let body_start = header_end + 4;
    let mut body = buffer[body_start..].to_vec();
    let chunked = headers
        .get("transfer-encoding")
        .map(|v| v.to_ascii_lowercase().contains("chunked"))
        .unwrap_or(false);
    if chunked {
        // Read chunked request body until 0-size chunk (complete framing).
        let mut out = Vec::new();
        loop {
            let rest = body.clone();
            let mut decoded_all = false;
            let mut consumed = 0usize;
            loop {
                let Some(line_end) = find_crlf(&rest[consumed..]) else {
                    break;
                };
                let size_line = String::from_utf8_lossy(&rest[consumed..consumed + line_end])
                    .trim()
                    .to_string();
                let size = usize::from_str_radix(size_line.split(';').next().unwrap_or(""), 16)
                    .unwrap_or(0);
                let start = consumed + line_end + 2;
                if size == 0 {
                    let end = start + 2;
                    if rest.len() >= end {
                        decoded_all = true;
                    }
                    break;
                }
                if rest.len() < start + size + 2 {
                    break;
                }
                out.extend_from_slice(&rest[start..start + size]);
                consumed = start + size + 2;
            }
            if decoded_all {
                break;
            }
            let n = stream.read(&mut chunk)?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..n]);
        }
        body = out;
    } else if let Some(length) = headers.get("content-length") {
        let length: usize = length.trim().parse().unwrap_or(0);
        while body.len() < length {
            let n = stream.read(&mut chunk)?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..n]);
        }
        body.truncate(length);
    }
    Ok(Some(ParsedRequest {
        method,
        path,
        headers,
        body,
    }))
}

fn find_headers_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|w| w == b"\r\n\r\n")
}

fn find_crlf(buffer: &[u8]) -> Option<usize> {
    buffer.windows(2).position(|w| w == b"\r\n")
}

fn write_json(stream: &mut TcpStream, status: u16, value: &Value) -> std::io::Result<()> {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    let reason = match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        404 => "Not Found",
        409 => "Conflict",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(&body)?;
    stream.flush()
}

fn write_sse_start(stream: &mut TcpStream) -> std::io::Result<()> {
    stream.write_all(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
    )?;
    stream.flush()
}

fn error_json(status: u16) -> Value {
    json!({
        "error": {
            "message": format!("fake loom HTTP {status}"),
            "code": match status { 404 => "NOT_FOUND", 409 => "ALREADY_EXISTS", 400 => "INVALID_ARGUMENT", 503 => "UNAVAILABLE", _ => "INTERNAL" },
            "type": "loom_request_error"
        }
    })
}

fn handle_connection(
    mut stream: TcpStream,
    state: Arc<Mutex<FakeState>>,
    shutdown: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let Some(request) = read_request(&mut stream)? else {
        return Ok(());
    };
    {
        let mut locked = state.lock().unwrap();
        locked.requests.push(RecordedRequest {
            method: request.method.clone(),
            path: request.path.clone(),
            headers: request.headers.clone(),
            body: request.body.clone(),
        });
    }
    let method = request.method.as_str();
    let path = request.path.as_str();
    if method == "POST" && path == "/v1/chat/completions" {
        return handle_chat(stream, &request, state, shutdown);
    }
    if method == "POST" && path == "/v1/chat/completions/input_tokens" {
        return handle_input_tokens(stream, &request, state);
    }
    if let Some(name) = path.strip_prefix("/v1/checkpoints/") {
        if let Some(stripped) = name.strip_suffix("/suspend") {
            if method == "POST" {
                return handle_checkpoint(stream, &request, state, stripped, "suspend");
            }
        } else if method == "POST" {
            return handle_checkpoint(stream, &request, state, name, "pin");
        } else if method == "DELETE" {
            return handle_checkpoint(stream, &request, state, name, "delete");
        }
    }
    if method == "POST" && path == "/v1/audio/transcriptions" {
        return handle_transcription(stream, &request, state);
    }
    if method == "POST" && path == "/v1/audio/speech" {
        return handle_speech(stream, &request, state, shutdown);
    }
    if method == "GET" && path == "/v1/status" {
        let locked = state.lock().unwrap();
        if let Some((status, body)) = locked.status_error.clone() {
            drop(locked);
            return write_json(&mut stream, status, &body);
        }
        let deployments = locked.status_deployments.clone();
        drop(locked);
        return write_json(
            &mut stream,
            200,
            &json!({"object": "status", "data": deployments, "server": {}}),
        );
    }
    write_json(
        &mut stream,
        404,
        &json!({"error": {"message": format!("no fake route {method} {path}"), "code": "NOT_FOUND", "type": "loom_route_error"}}),
    )
}

fn handle_chat(
    mut stream: TcpStream,
    request: &ParsedRequest,
    state: Arc<Mutex<FakeState>>,
    shutdown: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let body_json = if request.body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&request.body).unwrap_or(Value::Null)
    };
    let deployment = body_json
        .get("model")
        .and_then(Value::as_str)
        .or_else(|| request.headers.get("x-loom-model").map(String::as_str))
        .unwrap_or("fake-chat-deployment")
        .to_string();
    let plan = {
        let mut locked = state.lock().unwrap();
        let session_key = request.headers.get("x-loom-session").cloned();
        let checkpoint_header = request.headers.get("x-loom-checkpoint").cloned();
        if let Some(cp_name) = &checkpoint_header {
            let key = format!("{deployment}:{cp_name}");
            match locked.checkpoints.get(&key).cloned() {
                Some(cp) => {
                    if let Some(session) = &session_key {
                        let pos = cp.position + 1;
                        locked
                            .sessions
                            .insert(session.clone(), FakeSession { position: pos });
                    }
                }
                None => {
                    drop(locked);
                    return write_json(
                        &mut stream,
                        404,
                        &json!({"error": {"message": format!("checkpoint {cp_name} not found"), "code": "NOT_FOUND", "type": "loom_request_error"}}),
                    );
                }
            }
        } else if let Some(session) = &session_key {
            let pos = locked
                .sessions
                .get(session)
                .map(|s| s.position + 1)
                .unwrap_or(10);
            locked
                .sessions
                .insert(session.clone(), FakeSession { position: pos });
        }
        locked
            .chat_plans
            .pop_front()
            .unwrap_or_else(|| FakeChatResponse::sse(default_chat_writes(&deployment, &["Hello from fake"])))
    };
    match plan {
        FakeChatResponse::JsonError { status, body } => write_json(&mut stream, status, &body),
        FakeChatResponse::Sse {
            writes,
            hold_open,
            hold_interval_ms,
        } => {
            write_sse_start(&mut stream)?;
            for write in writes {
                if write.delay_ms > 0 {
                    thread::sleep(Duration::from_millis(write.delay_ms));
                }
                if let Err(err) = stream.write_all(&write.bytes).and_then(|_| stream.flush()) {
                    if err.kind() == std::io::ErrorKind::BrokenPipe
                        || err.kind() == std::io::ErrorKind::ConnectionReset
                        || err.kind() == std::io::ErrorKind::ConnectionAborted
                    {
                        state.lock().unwrap().cancel_observed = true;
                    }
                    return Ok(());
                }
            }
            if hold_open {
                loop {
                    if shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    thread::sleep(Duration::from_millis(hold_interval_ms.max(1)));
                    if let Err(_err) = stream.write_all(b": ping\n\n").and_then(|_| stream.flush()) {
                        state.lock().unwrap().cancel_observed = true;
                        break;
                    }
                }
            }
            Ok(())
        }
    }
}

fn handle_input_tokens(
    mut stream: TcpStream,
    request: &ParsedRequest,
    state: Arc<Mutex<FakeState>>,
) -> std::io::Result<()> {
    let mut locked = state.lock().unwrap();
    if let Some((status, body)) = &locked.input_tokens_error {
        let (status, body) = (*status, body.clone());
        drop(locked);
        return write_json(&mut stream, status, &body);
    }
    let count = if let Some(next) = locked.input_tokens_plan.pop_front() {
        next
    } else {
        locked.input_tokens
    };
    drop(locked);
    if request.headers.contains_key("x-loom-session")
        || request.headers.contains_key("x-loom-checkpoint")
    {
        return write_json(
            &mut stream,
            400,
            &json!({"error": {"message": "input_tokens rejects X-Loom-Session and X-Loom-Checkpoint", "code": "INVALID_ARGUMENT", "type": "loom_request_error"}}),
        );
    }
    write_json(
        &mut stream,
        200,
        &json!({"object": "response.input_tokens", "input_tokens": count}),
    )
}

fn handle_checkpoint(
    mut stream: TcpStream,
    request: &ParsedRequest,
    state: Arc<Mutex<FakeState>>,
    name: &str,
    action: &str,
) -> std::io::Result<()> {
    let deployment = request
        .headers
        .get("x-loom-model")
        .cloned()
        .unwrap_or_else(|| "fake-chat-deployment".to_string());
    let mut locked = state.lock().unwrap();
    if let Some((status, body)) = locked.checkpoint_error.clone() {
        drop(locked);
        return write_json(&mut stream, status, &body);
    }
    let key = format!("{deployment}:{name}");
    match action {
        "pin" => {
            let Some(session) = request.headers.get("x-loom-session").cloned() else {
                drop(locked);
                return write_json(
                    &mut stream,
                    400,
                    &json!({"error": {"message": "pin requires X-Loom-Session", "code": "INVALID_ARGUMENT", "type": "loom_request_error"}}),
                );
            };
            if locked.busy_sessions.contains(&session) {
                drop(locked);
                return write_json(
                    &mut stream,
                    409,
                    &json!({"error": {"message": "session busy", "code": "FAILED_PRECONDITION", "type": "loom_request_error"}}),
                );
            }
            if locked.checkpoints.contains_key(&key) {
                drop(locked);
                return write_json(
                    &mut stream,
                    409,
                    &json!({"error": {"message": "duplicate checkpoint", "code": "ALREADY_EXISTS", "type": "loom_request_error"}}),
                );
            }
            let Some(session_state) = locked.sessions.get(&session).cloned() else {
                drop(locked);
                return write_json(
                    &mut stream,
                    404,
                    &json!({"error": {"message": format!("session {session} not found"), "code": "NOT_FOUND", "type": "loom_request_error"}}),
                );
            };
            let position = session_state.position;
            locked.checkpoints.insert(
                key,
                FakeCheckpoint {
                    position,
                    pinned: true,
                    host_snapshot_bytes: 0,
                },
            );
            drop(locked);
            write_json(
                &mut stream,
                201,
                &json!({"checkpoint": name, "position": position, "pinned": true, "host_snapshot_bytes": 0}),
            )
        }
        "delete" => {
            let Some(cp) = locked.checkpoints.remove(&key) else {
                drop(locked);
                return write_json(
                    &mut stream,
                    404,
                    &json!({"error": {"message": format!("checkpoint {name} not found"), "code": "NOT_FOUND", "type": "loom_request_error"}}),
                );
            };
            drop(locked);
            write_json(
                &mut stream,
                200,
                &json!({"checkpoint": name, "position": cp.position, "pinned": false, "host_snapshot_bytes": 0}),
            )
        }
        "suspend" => {
            if !locked.suspend_supported {
                drop(locked);
                return write_json(
                    &mut stream,
                    400,
                    &json!({"error": {"message": "fixed backing rejects suspend", "code": "FAILED_PRECONDITION", "type": "loom_request_error"}}),
                );
            }
            let Some(cp) = locked.checkpoints.get_mut(&key) else {
                drop(locked);
                return write_json(
                    &mut stream,
                    404,
                    &json!({"error": {"message": format!("checkpoint {name} not found"), "code": "NOT_FOUND", "type": "loom_request_error"}}),
                );
            };
            cp.host_snapshot_bytes = 4096;
            let out = json!({"checkpoint": name, "position": cp.position, "pinned": cp.pinned, "host_snapshot_bytes": cp.host_snapshot_bytes});
            drop(locked);
            write_json(&mut stream, 200, &out)
        }
        _ => unreachable!(),
    }
}

fn handle_transcription(
    mut stream: TcpStream,
    request: &ParsedRequest,
    state: Arc<Mutex<FakeState>>,
) -> std::io::Result<()> {
    let locked = state.lock().unwrap();
    if let Some((status, body)) = locked.transcribe_error.clone() {
        drop(locked);
        return write_json(&mut stream, status, &body);
    }
    let text = locked.transcribe_text.clone();
    let timings = locked.transcribe_timings.clone();
    let delay_ms = locked.transcribe_delay_ms;
    drop(locked);
    if delay_ms > 0 {
        thread::sleep(Duration::from_millis(delay_ms));
    }
    let content_type = request
        .headers
        .get("content-type")
        .map(String::as_str)
        .unwrap_or("");
    if !content_type.to_ascii_lowercase().starts_with("multipart/form-data") {
        return write_json(
            &mut stream,
            415,
            &json!({"error": {"message": "expected multipart/form-data", "code": "INVALID_ARGUMENT", "type": "loom_request_error"}}),
        );
    }
    let body = serde_json::to_vec(&json!({"text": text, "timings": timings})).unwrap();
    let metrics = serde_json::to_string(&timings).unwrap();
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nLoom-Request-Metrics: {metrics}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(&body)?;
    stream.flush()
}

fn handle_speech(
    mut stream: TcpStream,
    request: &ParsedRequest,
    state: Arc<Mutex<FakeState>>,
    _shutdown: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
    let locked = state.lock().unwrap();
    if let Some((status, err_body)) = locked.speech_error.clone() {
        drop(locked);
        return write_json(&mut stream, status, &err_body);
    }
    let pcm = locked.speech_pcm.clone();
    let delay_ms = locked.speech_delay_ms;
    drop(locked);
    let sse = body.get("stream_format").and_then(Value::as_str) == Some("sse");
    if sse {
        write_sse_start(&mut stream)?;
        if delay_ms > 0 {
            thread::sleep(Duration::from_millis(delay_ms));
        }
        let frames = (pcm.len() / 2) as u64;
        let encoded = base64::engine::general_purpose::STANDARD.encode(&pcm);
        let delta = json!({
            "position": 0,
            "frames": frames,
            "sample_rate": 24000,
            "channels": 1,
            "audio": encoded,
        });
        let write = FakeWrite::event_json("speech.audio.delta", &delta);
        stream.write_all(&write.bytes)?;
        stream.flush()?;
        let done = FakeWrite::event_json("speech.audio.done", &json!({"frames": frames}));
        stream.write_all(&done.bytes)?;
        stream.flush()
    } else {
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: audio/pcm;rate=24000;channels=1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            pcm.len()
        );
        stream.write_all(head.as_bytes())?;
        stream.write_all(&pcm)?;
        stream.flush()
    }
}

/// Helper for tests: error JSON body matching Loom's error envelope.
pub fn fake_error_body(_status: u16, code: &str, message: &str) -> Value {
    json!({"error": {"message": message, "code": code, "type": "loom_request_error"}})
}

pub fn fake_http_error(status: u16) -> Value {
    error_json(status)
}
