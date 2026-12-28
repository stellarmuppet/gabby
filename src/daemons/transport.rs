// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Public protocol transport: HTTP static/health/protocol/SSE + WebSocket
//! upgrade on TCP, and newline-delimited JSON on the Unix domain socket.
//! The debug web UI uses only these public routes (`/v1/ws` public protocol).

use std::convert::Infallible;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::WebSocketStream;

use crate::daemons::gateway::{Gateway, GatewayError, GatewayEvent};
use crate::loom::CancelToken;
use crate::protocol::wire::{
    Attachment, ClientMessage, ProtocolError, ServerMessage, PROTOCOL_VERSION,
};

type HttpBody = UnsyncBoxBody<Bytes, Infallible>;

const INDEX_HTML: &str = include_str!("../../web/index.html");
const APP_JS: &str = include_str!("../../web/app.js");
const CSP: &str = "default-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data: blob:; media-src 'self' blob: data:; script-src 'self'; style-src 'self' 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'";

fn full_body(bytes: impl Into<Bytes>) -> HttpBody {
    Full::new(bytes.into()).boxed_unsync()
}

fn json_response(status: StatusCode, value: &Value) -> Response<HttpBody> {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header("Content-Type", "application/json; charset=utf-8")
        .header("Cache-Control", "no-store")
        .header("X-Content-Type-Options", "nosniff")
        .body(full_body(body))
        .unwrap_or_else(|_| Response::new(full_body("{}")))
}

fn text_response(status: StatusCode, content_type: &str, body: impl Into<Bytes>) -> Response<HttpBody> {
    Response::builder()
        .status(status)
        .header("Content-Type", content_type)
        .header("Cache-Control", "no-store")
        .header("X-Content-Type-Options", "nosniff")
        .body(full_body(body))
        .unwrap_or_else(|_| Response::new(full_body("")))
}

fn html_response(body: &str) -> Response<HttpBody> {
    Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/html; charset=utf-8")
        .header("Cache-Control", "no-store")
        .header("Content-Security-Policy", CSP)
        .header("X-Content-Type-Options", "nosniff")
        .body(full_body(body.to_string()))
        .unwrap_or_else(|_| Response::new(full_body("")))
}

fn parse_query(query: &str) -> std::collections::BTreeMap<String, String> {
    let mut out = std::collections::BTreeMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.insert(percent_decode(k), percent_decode(v));
    }
    out
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(byte) = u8::from_str_radix(&input[i + 1..i + 3], 16) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

struct ConnectionHandler {
    gateway: Arc<Gateway>,
    attachment: Mutex<Option<Attachment>>,
    conn_id: String,
}

impl ConnectionHandler {
    fn new(gateway: Arc<Gateway>) -> Self {
        Self {
            gateway,
            attachment: Mutex::new(None),
            conn_id: format!("conn-{}", uuid::Uuid::new_v4()),
        }
    }

    fn handle_text(&self, text: &str) -> Vec<ServerMessage> {
        match serde_json::from_str::<ClientMessage>(text) {
            Ok(message) => {
                let mut attachment = match self.attachment.lock() {
                    Ok(guard) => guard,
                    Err(_) => {
                        return vec![ServerMessage::error(
                            None,
                            "internal",
                            "connection state poisoned",
                        )];
                    }
                };
                self.gateway
                    .process_client_message(message, &mut attachment, &self.conn_id)
            }
            Err(err) => vec![ServerMessage::error(
                None,
                "bad_request",
                format!("invalid protocol message: {err}"),
            )],
        }
    }

    fn filter_event(&self, incoming: &GatewayEvent) -> Option<ServerMessage> {
        let mut switch_applied = false;
        let response = {
            let mut guard = self.attachment.lock().ok()?;
            let attachment = guard.as_mut()?;
            if attachment.persona_id != incoming.persona_id {
                return None;
            }
            if attachment.session_id != incoming.event.session_id {
                return None;
            }
            if incoming.live_only {
                Some(ServerMessage::event(incoming.event.clone()))
            } else {
                if incoming.event.rev <= attachment.last_sent_rev {
                    return None;
                }
                attachment.last_sent_rev = incoming.event.rev;
                switch_applied = incoming.event.event_type == "session.switch_applied";
                Some(ServerMessage::event(incoming.event.clone()))
            }
        };
        if switch_applied {
            // Deferred UI session.switch completed: move this connection's
            // lock to the target session after delivering the switch event.
            if let Some((persona, session)) = self.gateway.take_connection_switch(&self.conn_id) {
                if let Ok(mut guard) = self.attachment.lock() {
                    *guard = Some(Attachment {
                        persona_id: persona,
                        session_id: session,
                        last_sent_rev: 0,
                    });
                }
            }
        }
        response
    }

    fn on_disconnect(&self) {
        self.gateway.disconnect_connection(&self.conn_id);
    }
}

fn is_websocket_upgrade(req: &Request<Incoming>) -> bool {
    let upgrade = req
        .headers()
        .get("upgrade")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false);
    let connection = req
        .headers()
        .get("connection")
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            v.split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        })
        .unwrap_or(false);
    upgrade && connection
}

async fn handle_http(gateway: Arc<Gateway>, mut req: Request<Incoming>) -> Response<HttpBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    if path == "/v1/ws" {
        if method != Method::GET {
            return json_response(
                StatusCode::METHOD_NOT_ALLOWED,
                &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "method_not_allowed", "message": "WebSocket requires GET"}}),
            );
        }
        if !is_websocket_upgrade(&req) {
            return json_response(
                StatusCode::UPGRADE_REQUIRED,
                &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "upgrade_required", "message": "/v1/ws requires WebSocket upgrade"}}),
            );
        }
        let Some(key) = req
            .headers()
            .get("sec-websocket-key")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
        else {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "bad_request", "message": "missing Sec-WebSocket-Key"}}),
            );
        };
        let accept = derive_accept_key(key.as_bytes());
        let on_upgrade = hyper::upgrade::on(&mut req);
        tokio::spawn(async move {
            match on_upgrade.await {
                Ok(upgraded) => {
                    let io = TokioIo::new(upgraded);
                    let ws = WebSocketStream::from_raw_socket(io, Role::Server, None).await;
                    serve_websocket(gateway, ws).await;
                }
                Err(_) => {}
            }
        });
        return Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Accept", accept)
            .body(full_body(""))
            .unwrap_or_else(|_| Response::new(full_body("")));
    }
    if path == "/" && (method == Method::GET || method == Method::HEAD) {
        return html_response(INDEX_HTML);
    }
    if path == "/app.js" && (method == Method::GET || method == Method::HEAD) {
        return text_response(
            StatusCode::OK,
            "application/javascript; charset=utf-8",
            APP_JS.to_string(),
        );
    }
    if path == "/v1/health" && method == Method::GET {
        return json_response(
            StatusCode::OK,
            &json!({
                "status": "ok",
                "server": "gabby",
                "version": crate::VERSION,
                "protocol_version": PROTOCOL_VERSION,
            }),
        );
    }
    if path == "/v1/protocol" && method == Method::POST {
        let collected = match req.into_body().collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "bad_request", "message": format!("failed to read body: {err}")}}),
                );
            }
        };
        let message: ClientMessage = match serde_json::from_slice(&collected) {
            Ok(message) => message,
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "bad_request", "message": format!("invalid protocol message: {err}")}}),
                );
            }
        };
        let mut attachment = None;
        let responses =
            gateway.process_client_message(message, &mut attachment, "http-stateless");
        let response = responses
            .into_iter()
            .next()
            .unwrap_or_else(|| ServerMessage::error(None, "internal", "no response"));
        let value = serde_json::to_value(response).unwrap_or_else(|_| json!({}));
        return json_response(StatusCode::OK, &value);
    }
    if path == "/v1/events" && method == Method::GET {
        let params = parse_query(&query);
        let Some(persona_id) = params.get("persona_id").cloned() else {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "invalid_request", "message": "missing persona_id"}}),
            );
        };
        let Some(session_id) = params.get("session_id").cloned() else {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "invalid_request", "message": "missing session_id"}}),
            );
        };
        let since_rev = match params.get("since_rev") {
            None => None,
            Some(raw) => match raw.parse::<u64>() {
                Ok(v) => Some(v),
                Err(_) => {
                    return json_response(
                        StatusCode::BAD_REQUEST,
                        &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "invalid_request", "message": "since_rev must be a nonnegative integer"}}),
                    );
                }
            },
        };
        match gateway.open_sse_source(&persona_id, &session_id, since_rev) {
            Ok((replay, latest, mut rx)) => {
                let (tx, body_rx) = mpsc::channel::<Bytes>(64);
                tokio::spawn(async move {
                    let mut last_rev = latest;
                    for event in replay {
                        last_rev = last_rev.max(event.rev);
                        let payload = format!(
                            "data: {}\n\n",
                            serde_json::to_string(&event).unwrap_or_else(|_| "{}".to_string())
                        );
                        if tx.send(Bytes::from(payload)).await.is_err() {
                            return;
                        }
                    }
                    loop {
                        match rx.recv().await {
                            Ok(incoming) => {
                                if incoming.persona_id != persona_id {
                                    continue;
                                }
                                if incoming.event.session_id != session_id {
                                    continue;
                                }
                                if !incoming.live_only {
                                    if incoming.event.rev <= last_rev {
                                        continue;
                                    }
                                    last_rev = incoming.event.rev;
                                }
                                let payload = format!(
                                    "data: {}\n\n",
                                    serde_json::to_string(&incoming.event)
                                        .unwrap_or_else(|_| "{}".to_string())
                                );
                                if tx.send(Bytes::from(payload)).await.is_err() {
                                    return;
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => return,
                        }
                    }
                });
                let stream = futures_util::stream::unfold(body_rx, |mut rx| async move {
                    rx.recv()
                        .await
                        .map(|bytes| (Ok::<_, Infallible>(Frame::data(bytes)), rx))
                });
                let body = StreamBody::new(stream).boxed_unsync();
                return Response::builder()
                    .status(StatusCode::OK)
                    .header("Content-Type", "text/event-stream")
                    .header("Cache-Control", "no-cache")
                    .header("Connection", "keep-alive")
                    .header("X-Content-Type-Options", "nosniff")
                    .body(body)
                    .unwrap_or_else(|_| Response::new(full_body("")));
            }
            Err(ProtocolError { code, message }) => {
                return json_response(
                    StatusCode::NOT_FOUND,
                    &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": code, "message": message}}),
                );
            }
        }
    }
    json_response(
        StatusCode::NOT_FOUND,
        &json!({"type": "error", "v": PROTOCOL_VERSION, "error": {"code": "not_found", "message": format!("no route {method} {path}")}}),
    )
}

pub async fn serve_http(
    gateway: Arc<Gateway>,
    listener: TcpListener,
    shutdown: CancelToken,
) -> Result<(), GatewayError> {
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            accepted = listener.accept() => {
                let (stream, _peer) = accepted?;
                let gw = Arc::clone(&gateway);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |req| {
                        let gw = Arc::clone(&gw);
                        async move { Ok::<_, Infallible>(handle_http(gw, req).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .with_upgrades()
                        .await;
                });
            }
        }
    }
    Ok(())
}

pub async fn serve_websocket(gateway: Arc<Gateway>, ws: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>) {
    let handler = ConnectionHandler::new(gateway);
    let mut events_rx = handler.gateway.subscribe_events();
    let (mut sink, mut stream) = ws.split();
    loop {
        tokio::select! {
            biased;
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(WsMessage::Text(text))) => {
                        let responses = handler.handle_text(text.as_str());
                        for response in responses {
                            let json = serde_json::to_string(&response).unwrap_or_else(|_| "{}".to_string());
                            if sink.send(WsMessage::Text(json.into())).await.is_err() {
                                handler.on_disconnect();
                                return;
                            }
                        }
                    }
                    Some(Ok(WsMessage::Binary(bytes))) => {
                        if let Ok(text) = String::from_utf8(bytes.to_vec()) {
                            let responses = handler.handle_text(&text);
                            for response in responses {
                                let json = serde_json::to_string(&response).unwrap_or_else(|_| "{}".to_string());
                                if sink.send(WsMessage::Text(json.into())).await.is_err() {
                                    handler.on_disconnect();
                                    return;
                                }
                            }
                        }
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        let _ = sink.send(WsMessage::Pong(payload)).await;
                    }
                    Some(Ok(WsMessage::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
            event = events_rx.recv() => {
                match event {
                    Ok(incoming) => {
                        if let Some(response) = handler.filter_event(&incoming) {
                            let json = serde_json::to_string(&response).unwrap_or_else(|_| "{}".to_string());
                            if sink.send(WsMessage::Text(json.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
    handler.on_disconnect();
}

pub async fn serve_json_unix_connection(gateway: Arc<Gateway>, stream: UnixStream) {
    let handler = ConnectionHandler::new(gateway);
    let mut events_rx = handler.gateway.subscribe_events();
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    loop {
        tokio::select! {
            biased;
            read = reader.read_line(&mut line) => {
                match read {
                    Ok(0) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if !trimmed.is_empty() {
                            let responses = handler.handle_text(trimmed);
                            for response in responses {
                                let mut json = serde_json::to_string(&response).unwrap_or_else(|_| "{}".to_string());
                                json.push('\n');
                                if write_half.write_all(json.as_bytes()).await.is_err() {
                                    handler.on_disconnect();
                                    return;
                                }
                            }
                            if write_half.flush().await.is_err() {
                                handler.on_disconnect();
                                return;
                            }
                        }
                        line.clear();
                    }
                    Err(_) => break,
                }
            }
            event = events_rx.recv() => {
                match event {
                    Ok(incoming) => {
                        if let Some(response) = handler.filter_event(&incoming) {
                            let mut json = serde_json::to_string(&response).unwrap_or_else(|_| "{}".to_string());
                            json.push('\n');
                            if write_half.write_all(json.as_bytes()).await.is_err() {
                                break;
                            }
                            let _ = write_half.flush().await;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
    handler.on_disconnect();
}

pub async fn serve_unix(
    gateway: Arc<Gateway>,
    listener: UnixListener,
    shutdown: CancelToken,
) -> Result<(), GatewayError> {
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let gw = Arc::clone(&gateway);
                tokio::spawn(async move {
                    serve_json_unix_connection(gw, stream).await;
                });
            }
        }
    }
    Ok(())
}

pub fn bind_unix_listener(path: &Path) -> Result<UnixListener, GatewayError> {
    if let Some(parent) = path.parent() {
        crate::config::home::ensure_private_dir(parent)
            .map_err(|e| GatewayError::Config(e.to_string()))?;
    }
    if path.exists() {
        let metadata = std::fs::symlink_metadata(path)?;
        if metadata.file_type().is_socket() {
            std::fs::remove_file(path)?;
        } else {
            return Err(GatewayError::Config(format!(
                "refusing to replace non-socket path {}",
                path.display()
            )));
        }
    }
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

// Suppress unused import warning for Duration if not used in this module.
#[allow(dead_code)]
const _DEFAULT: Duration = Duration::from_secs(1);
