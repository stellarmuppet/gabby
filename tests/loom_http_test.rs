// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::time::Duration;

use gabby::config::{GabbyConfig, ModelAlias};
use gabby::control::{ControlDecodeError, ControlSignal, VoiceDirective};
use gabby::loom::{
    AudioFile, CancelToken, ChatCountRequest, ChatMessage, ChatRequest, ChatRole, ChatSampling,
    ChatStreamEvent, CheckpointRequest, FakeChatResponse, FakeLoom, FakeWrite, LoomBackend,
    LoomError, LoomHttpClient, ModelRegistry, SpeechFormat, SpeechRequest, SpeechStreamEvent,
    SseParser, ToolSpec, TranscribeRequest, session_key, validate_checkpoint_name,
};
use serde_json::{json, Value};

fn test_config(base_url: &str) -> GabbyConfig {
    let mut config = GabbyConfig::default();
    config.loom.endpoint = base_url.to_string();
    let aliases = [
        ("chat", "test-chat-deployment", "test-chat-preset"),
        ("quick-asr", "test-quick-deployment", "test-quick-preset"),
        ("quality-asr", "test-quality-deployment", "test-quality-preset"),
        ("tts", "test-tts-deployment", "test-tts-preset"),
    ];
    for (alias, deployment, preset) in aliases {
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

fn client_for(fake: &FakeLoom) -> LoomHttpClient {
    LoomHttpClient::from_config(&test_config(&fake.base_url())).unwrap()
}

fn chat_chunk(id: &str, model: &str, delta: Value, finish_reason: Option<&str>) -> Value {
    json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [{
            "index": 0,
            "delta": delta,
            "finish_reason": finish_reason,
            "logprobs": null,
        }],
        "usage": null,
    })
}

fn usage_chunk(model: &str, cached: u64, prompt_n: u64) -> Value {
    json!({
        "id": "fake-1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [],
        "usage": {
            "prompt_tokens": 12,
            "completion_tokens": 3,
            "total_tokens": 15,
            "prompt_tokens_details": {"cached_tokens": cached}
        },
        "timings": {
            "cache_n": cached,
            "prompt_n": prompt_n,
            "prompt_ms": 1.5,
            "prompt_per_second": 5333.3,
            "predicted_n": 3,
            "predicted_ms": 2.0,
            "predicted_per_second": 1000.0,
            "queue_ms": 0.1,
            "draft_n": 5,
            "draft_n_accepted": 3
        }
    })
}

async fn collect_chat(
    client: &LoomHttpClient,
    request: ChatRequest,
) -> Result<Vec<ChatStreamEvent>, LoomError> {
    let mut rx = client.chat_stream(request, CancelToken::new()).await?;
    let mut events = Vec::new();
    while let Some(item) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("stream timeout")
    {
        match item {
            Ok(event) => events.push(event),
            Err(err) => return Err(err),
        }
    }
    Ok(events)
}

#[tokio::test]
async fn chat_stream_decodes_content_control_reasoning_usage_and_headers() {
    let fake = FakeLoom::start();
    let model = "test-chat-deployment";
    fake.push_chat(FakeChatResponse::sse(vec![
        FakeWrite::data_json(&chat_chunk("fake-1", model, json!({"role": "assistant"}), None)),
        FakeWrite::data_json(&chat_chunk(
            "fake-1",
            model,
            json!({"reasoning_content": "planning step"}),
            None,
        )),
        FakeWrite::data_json(&chat_chunk(
            "fake-1",
            model,
            json!({"content": "Hello <vo"}),
            None,
        )),
        FakeWrite::data_json(&chat_chunk(
            "fake-1",
            model,
            json!({"content": "ice id=\"v\" speed=\"1.2\"/> world &lt;tag&gt;"}),
            None,
        )),
        FakeWrite::data_json(&chat_chunk(
            "fake-1",
            model,
            json!({"content": " <earcon id=\"chime\"/>"}),
            None,
        )),
        FakeWrite::data_json(&chat_chunk("fake-1", model, json!({}), Some("stop"))),
        FakeWrite::data_json(&usage_chunk(model, 4, 8)),
        FakeWrite::done(),
    ]));
    let client = client_for(&fake);
    let mut request = ChatRequest::new(
        "chat",
        vec![
            ChatMessage::system("sys"),
            ChatMessage::user("hi"),
        ],
    );
    request.tools = vec![ToolSpec {
        name: "utterance.quality_transcribe".to_string(),
        description: "quality asr".to_string(),
        parameters: json!({"type": "object", "properties": {}}),
    }];
    request.sampling = ChatSampling {
        max_tokens: Some(128),
        temperature: Some(0.0),
        enable_thinking: Some(true),
        reasoning_effort: Some("low".to_string()),
        preserve_thinking: Some(false),
        ..Default::default()
    };
    let events = collect_chat(&client, request).await.unwrap();
    assert_eq!(
        events,
        vec![
            ChatStreamEvent::ResponseStarted {
                id: Some("fake-1".to_string()),
                model: Some(model.to_string())
            },
            ChatStreamEvent::ReasoningDelta {
                text: "planning step".to_string()
            },
            ChatStreamEvent::FreeTextDelta {
                text: "Hello ".to_string()
            },
            ChatStreamEvent::Control(ControlSignal::Voice(VoiceDirective {
                id: Some("v".to_string()),
                instructions: None,
                speed: Some(1.2),
                seed: None,
            })),
            ChatStreamEvent::FreeTextDelta {
                text: " world <tag>".to_string()
            },
            ChatStreamEvent::FreeTextDelta {
                text: " ".to_string()
            },
            ChatStreamEvent::Control(ControlSignal::Earcon {
                id: "chime".to_string()
            }),
            ChatStreamEvent::Finished {
                finish_reason: "stop".to_string()
            },
            ChatStreamEvent::Usage {
                usage: gabby::loom::TokenUsage {
                    prompt_tokens: 12,
                    completion_tokens: 3,
                    total_tokens: 15,
                    cached_tokens: 4
                },
                timings: gabby::loom::RequestTimings {
                    cache_n: Some(4),
                    prompt_n: Some(8),
                    prompt_ms: Some(1.5),
                    prompt_per_second: Some(5333.3),
                    predicted_n: Some(3),
                    predicted_ms: Some(2.0),
                    predicted_per_second: Some(1000.0),
                    queue_ms: Some(0.1),
                    draft_n: Some(5),
                    draft_n_accepted: Some(3),
                    extra: BTreeMap::new(),
                }
            },
        ]
    );
    // Control markup never leaks as text on the port stream.
    for event in &events {
        if let ChatStreamEvent::FreeTextDelta { text } = event {
            assert!(!text.contains("<voice"));
            assert!(!text.contains("<earcon"));
        }
    }

    let requests = fake.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path, "/v1/chat/completions");
    assert_eq!(req.header("x-loom-model"), Some(model));
    assert_eq!(req.header("x-loom-session"), None);
    assert_eq!(req.header("x-loom-checkpoint"), None);
    let body = req.json_body();
    assert_eq!(body["model"], model);
    assert_eq!(body["stream"], true);
    assert_eq!(body["stream_options"]["include_usage"], true);
    assert_eq!(body["max_tokens"], 128);
    assert_eq!(body["temperature"], 0.0);
    assert_eq!(body["enable_thinking"], true);
    assert_eq!(body["reasoning_effort"], "low");
    assert_eq!(body["preserve_thinking"], false);
    assert_eq!(body["tools"][0]["type"], "function");
    assert_eq!(body["tools"][0]["function"]["name"], "utterance.quality_transcribe");
    assert_eq!(body["messages"][0]["role"], "system");
    assert_eq!(body["messages"][1]["role"], "user");
    assert_eq!(body["messages"][1]["content"], "hi");
}

#[tokio::test]
async fn chat_stream_parses_tool_calls_and_session_header() {
    let fake = FakeLoom::start();
    let model = "test-chat-deployment";
    fake.push_chat(FakeChatResponse::sse(vec![
        FakeWrite::data_json(&chat_chunk("fake-t", model, json!({"role": "assistant"}), None)),
        FakeWrite::data_json(&chat_chunk(
            "fake-t",
            model,
            json!({
                "tool_calls": [{
                    "index": 0,
                    "id": "call_1",
                    "type": "function",
                    "function": {
                        "name": "utterance.quality_transcribe",
                        "arguments": "{\"utterance_id\":\"u1\"}"
                    }
                }]
            }),
            None,
        )),
        FakeWrite::data_json(&chat_chunk(
            "fake-t",
            model,
            json!({}),
            Some("tool_calls"),
        )),
        FakeWrite::data_json(&usage_chunk(model, 0, 20)),
        FakeWrite::done(),
    ]));
    let client = client_for(&fake);
    let mut request = ChatRequest::new("chat", vec![ChatMessage::user("transcribe")]);
    request.session_key = Some(session_key("s1"));
    let events = collect_chat(&client, request).await.unwrap();
    let tool_event = events
        .iter()
        .find_map(|e| match e {
            ChatStreamEvent::ToolCalls { calls } => Some(calls.clone()),
            _ => None,
        })
        .expect("tool calls event");
    assert_eq!(tool_event.len(), 1);
    assert_eq!(tool_event[0].index, Some(0));
    assert_eq!(tool_event[0].id.as_deref(), Some("call_1"));
    assert_eq!(tool_event[0].call_type, "function");
    assert_eq!(tool_event[0].function.name, "utterance.quality_transcribe");
    assert_eq!(
        tool_event[0].function.arguments,
        "{\"utterance_id\":\"u1\"}"
    );
    assert!(events.contains(&ChatStreamEvent::Finished {
        finish_reason: "tool_calls".to_string()
    }));
    // Tool calls never arrive as FreeText.
    for event in &events {
        if let ChatStreamEvent::FreeTextDelta { text } = event {
            assert!(!text.contains("tool_calls"));
        }
    }
    let requests = fake.requests();
    assert_eq!(requests[0].header("x-loom-session"), Some("gabby-s1"));
    // Session created on fixture can be pinned.
    let pin = client
        .pin_checkpoint(CheckpointRequest {
            alias: "chat".to_string(),
            name: "gabby-s1-r1".to_string(),
            session_key: Some("gabby-s1".to_string()),
        })
        .await
        .unwrap();
    assert_eq!(pin.checkpoint, "gabby-s1-r1");
    assert_eq!(pin.position, Some(10));
    assert!(pin.pinned);
}

#[tokio::test]
async fn chat_cancel_emits_cancelled_and_closes_connection() {
    let fake = FakeLoom::start();
    let model = "test-chat-deployment";
    fake.push_chat(FakeChatResponse::sse_hold_open(
        vec![FakeWrite::data_json(&chat_chunk(
            "fake-c",
            model,
            json!({"role": "assistant"}),
            None,
        ))],
        5,
    ));
    let client = client_for(&fake);
    let cancel = CancelToken::new();
    let mut rx = client
        .chat_stream(
            ChatRequest::new("chat", vec![ChatMessage::user("hi")]),
            cancel.clone(),
        )
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(first, ChatStreamEvent::ResponseStarted { .. }));
    cancel.cancel();
    let cancelled = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(cancelled, ChatStreamEvent::Cancelled);
    // Channel closes after Cancelled.
    let end = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap();
    assert!(end.is_none());

    // Fixture observes the client disconnect.
    let mut observed = false;
    for _ in 0..100 {
        if fake.cancel_observed() {
            observed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(observed, "server did not observe cancelled client stream");

    // Cancelling before the call returns Err(Cancelled).
    let pre_cancelled = CancelToken::new();
    pre_cancelled.cancel();
    let err = client
        .chat_stream(
            ChatRequest::new("chat", vec![ChatMessage::user("again")]),
            pre_cancelled,
        )
        .await
        .unwrap_err();
    assert_eq!(err, LoomError::Cancelled);
}

#[tokio::test]
async fn chat_errors_map_to_typed_variants_and_fail_closed() {
    let fake = FakeLoom::start();
    let client = client_for(&fake);
    let request = || ChatRequest::new("chat", vec![ChatMessage::user("hi")]);

    fake.push_chat(FakeChatResponse::error(
        404,
        json!({"error": {"message": "model missing", "code": "model_not_found", "type": "loom_route_error"}}),
    ));
    assert!(matches!(
        client.chat_stream(request(), CancelToken::new()).await,
        Err(LoomError::NotFound { .. })
    ));

    fake.push_chat(FakeChatResponse::error(
        400,
        json!({"error": {"message": "bad field", "code": "INVALID_ARGUMENT", "type": "loom_request_error"}}),
    ));
    assert!(matches!(
        client.chat_stream(request(), CancelToken::new()).await,
        Err(LoomError::InvalidRequest { .. })
    ));

    fake.push_chat(FakeChatResponse::error(
        409,
        json!({"error": {"message": "duplicate", "code": "ALREADY_EXISTS", "type": "loom_request_error"}}),
    ));
    assert!(matches!(
        client.chat_stream(request(), CancelToken::new()).await,
        Err(LoomError::Conflict { .. })
    ));

    fake.push_chat(FakeChatResponse::error(
        409,
        json!({"error": {"message": "busy", "code": "FAILED_PRECONDITION", "type": "loom_request_error"}}),
    ));
    assert!(matches!(
        client.chat_stream(request(), CancelToken::new()).await,
        Err(LoomError::Busy { .. })
    ));

    fake.push_chat(FakeChatResponse::error(
        503,
        json!({"error": {"message": "overloaded", "code": "RESOURCE_EXHAUSTED", "type": "loom_model_error"}}),
    ));
    assert!(matches!(
        client.chat_stream(request(), CancelToken::new()).await,
        Err(LoomError::Unavailable { .. })
    ));

    // SSE error event after 200 headers.
    fake.push_chat(FakeChatResponse::sse(vec![
        FakeWrite::data_json(&chat_chunk(
            "fake-e",
            "test-chat-deployment",
            json!({"role": "assistant"}),
            None,
        )),
        FakeWrite::data_json(&json!({
            "error": {"message": "translation failed", "code": "OUT_OF_RANGE", "type": "loom_output_error"}
        })),
    ]));
    let err = collect_chat(&client, request()).await.unwrap_err();
    assert!(matches!(
        err,
        LoomError::RemoteError { ref error_type, .. } if error_type == "loom_output_error"
    ));

    // Stream truncated without [DONE].
    fake.push_chat(FakeChatResponse::sse(vec![FakeWrite::data_json(
        &chat_chunk(
            "fake-t",
            "test-chat-deployment",
            json!({"content": "partial"}),
            None,
        ),
    )]));
    let err = collect_chat(&client, request()).await.unwrap_err();
    assert!(matches!(err, LoomError::Protocol { .. }));

    // Control boundary error fails closed; no raw control tag event leaks.
    fake.push_chat(FakeChatResponse::sse(vec![
        FakeWrite::data_json(&chat_chunk(
            "fake-b",
            "test-chat-deployment",
            json!({"content": "before <bogus/>"}),
            None,
        )),
        FakeWrite::done(),
    ]));
    let mut rx = client
        .chat_stream(request(), CancelToken::new())
        .await
        .unwrap();
    let mut saw_control_error = false;
    let mut saw_free_text = String::new();
    while let Some(item) = rx.recv().await {
        match item {
            Ok(ChatStreamEvent::FreeTextDelta { text }) => saw_free_text.push_str(&text),
            Ok(ChatStreamEvent::Control(_)) => panic!("unexpected control"),
            Ok(other) => panic!("unexpected event {:?}", other),
            Err(LoomError::Control(ControlDecodeError::UnknownControl { name })) => {
                assert_eq!(name, "bogus");
                saw_control_error = true;
                break;
            }
            Err(other) => panic!("unexpected error {other:?}"),
        }
    }
    assert!(saw_control_error);
    assert_eq!(saw_free_text, "");
    assert!(!saw_free_text.contains("bogus"));
}

#[tokio::test]
async fn input_tokens_count_uses_typed_request_without_session_headers() {
    let fake = FakeLoom::start();
    fake.set_input_tokens(321);
    let client = client_for(&fake);
    let mut chat = ChatRequest::new(
        "chat",
        vec![ChatMessage::system("sys"), ChatMessage::user("hello there")],
    );
    chat.session_key = Some("gabby-s1".to_string());
    chat.checkpoint = Some("cp".to_string());
    let count_request = ChatCountRequest::from(&chat);
    let count = client.count_chat_input(count_request).await.unwrap();
    assert_eq!(count, 321);
    let requests = fake.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.path, "/v1/chat/completions/input_tokens");
    assert_eq!(req.header("x-loom-model"), Some("test-chat-deployment"));
    assert_eq!(req.header("x-loom-session"), None);
    assert_eq!(req.header("x-loom-checkpoint"), None);
    let body = req.json_body();
    assert_eq!(body["model"], "test-chat-deployment");
    assert_eq!(body["messages"][1]["content"], "hello there");
    assert_eq!(body.get("stream"), None);

    fake.set_input_tokens_error(
        503,
        json!({"error": {"message": "count queue full", "code": "RESOURCE_EXHAUSTED", "type": "loom_request_error"}}),
    );
    assert!(matches!(
        client
            .count_chat_input(ChatCountRequest::from(&chat))
            .await,
        Err(LoomError::Unavailable { .. })
    ));
}

#[tokio::test]
async fn transcription_uses_multipart_and_alias_resolution() {
    let fake = FakeLoom::start();
    fake.set_transcribe(
        "Hello there.",
        json!({"service_ms": 12.5, "first_transcript_ms": 5.0, "decode_ms": 1.0}),
    );
    let client = client_for(&fake);
    let result = client
        .transcribe(TranscribeRequest {
            alias: "quick-asr".to_string(),
            audio: AudioFile {
                filename: "u1.wav".to_string(),
                media_type: "audio/wav".to_string(),
                bytes: b"RIFFfake-wav-bytes".to_vec(),
            },
            language: Some("en".to_string()),
            prompt: None,
            temperature: Some(0.0),
        })
        .await
        .unwrap();
    assert_eq!(result.alias, "quick-asr");
    assert_eq!(result.deployment, "test-quick-deployment");
    assert_eq!(result.preset, "test-quick-preset");
    assert_eq!(result.text, "Hello there.");
    assert_eq!(result.timings.service_ms, Some(12.5));
    assert_eq!(result.timings.first_transcript_ms, Some(5.0));
    assert_eq!(result.timings.decode_ms, Some(1.0));
    assert!(result.metrics_header.is_some());

    let requests = fake.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.path, "/v1/audio/transcriptions");
    assert_eq!(req.header("x-loom-model"), Some("test-quick-deployment"));
    let content_type = req.header("content-type").unwrap();
    assert!(content_type.starts_with("multipart/form-data"));
    let body_text = req.body_text();
    assert!(body_text.contains("name=\"model\""));
    assert!(body_text.contains("test-quick-deployment"));
    assert!(body_text.contains("u1.wav"));
    assert!(body_text.contains("RIFFfake-wav-bytes"));
    assert!(body_text.contains("language"));

    // Quality ASR alias resolves to its own deployment.
    let quality = client
        .transcribe(TranscribeRequest {
            alias: "quality-asr".to_string(),
            audio: AudioFile {
                filename: "u2.wav".to_string(),
                media_type: "audio/wav".to_string(),
                bytes: b"RIFFsecond".to_vec(),
            },
            language: None,
            prompt: None,
            temperature: None,
        })
        .await
        .unwrap();
    assert_eq!(quality.deployment, "test-quality-deployment");
    assert_eq!(quality.preset, "test-quality-preset");
    assert_eq!(
        fake.requests()[1].header("x-loom-model"),
        Some("test-quality-deployment")
    );

    fake.set_transcribe_error(
        503,
        json!({"error": {"message": "asr busy", "code": "UNAVAILABLE", "type": "loom_request_error"}}),
    );
    assert!(matches!(
        client
            .transcribe(TranscribeRequest {
                alias: "quick-asr".to_string(),
                audio: AudioFile {
                    filename: "u3.wav".to_string(),
                    media_type: "audio/wav".to_string(),
                    bytes: vec![1, 2, 3],
                },
                language: None,
                prompt: None,
                temperature: None,
            })
            .await,
        Err(LoomError::Unavailable { .. })
    ));
}

#[tokio::test]
async fn speech_streams_sse_and_pcm_with_typed_events() {
    let fake = FakeLoom::start();
    fake.set_speech_pcm(vec![0, 0, 1, 0, 2, 0]);
    let client = client_for(&fake);

    let mut rx = client
        .synthesize(
            SpeechRequest {
                alias: "tts".to_string(),
                input: "Hello.".to_string(),
                voice: "alloy".to_string(),
                instructions: Some("warm".to_string()),
                speed: Some(1.0),
                seed: Some(7),
                format: SpeechFormat::Sse,
            },
            CancelToken::new(),
        )
        .await
        .unwrap();
    let mut events = Vec::new();
    while let Some(item) = rx.recv().await {
        events.push(item.unwrap());
    }
    assert_eq!(events.len(), 2);
    match &events[0] {
        SpeechStreamEvent::AudioDelta {
            pcm,
            position,
            frames,
            sample_rate,
            channels,
        } => {
            assert_eq!(pcm, &vec![0u8, 0, 1, 0, 2, 0]);
            assert_eq!(*position, Some(0));
            assert_eq!(*frames, Some(3));
            assert_eq!(*sample_rate, 24000);
            assert_eq!(*channels, 1);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(
        events[1],
        SpeechStreamEvent::Done {
            frames: 3,
            metrics: None
        }
    );
    let requests = fake.requests();
    let body = requests[0].json_body();
    assert_eq!(requests[0].path, "/v1/audio/speech");
    assert_eq!(requests[0].header("x-loom-model"), Some("test-tts-deployment"));
    assert_eq!(body["model"], "test-tts-deployment");
    assert_eq!(body["input"], "Hello.");
    assert_eq!(body["voice"], "alloy");
    assert_eq!(body["instructions"], "warm");
    assert_eq!(body["speed"], 1.0);
    assert_eq!(body["seed"], 7);
    assert_eq!(body["response_format"], "pcm");
    assert_eq!(body["stream_format"], "sse");

    // Binary PCM response stream.
    let mut rx = client
        .synthesize(
            SpeechRequest {
                alias: "tts".to_string(),
                input: "Hi.".to_string(),
                voice: "alloy".to_string(),
                instructions: None,
                speed: None,
                seed: None,
                format: SpeechFormat::Pcm,
            },
            CancelToken::new(),
        )
        .await
        .unwrap();
    let mut events = Vec::new();
    while let Some(item) = rx.recv().await {
        events.push(item.unwrap());
    }
    assert!(matches!(
        &events[0],
        SpeechStreamEvent::AudioDelta { pcm, sample_rate: 24000, channels: 1, .. }
            if pcm == &vec![0u8, 0, 1, 0, 2, 0]
    ));
    assert_eq!(
        events.last().unwrap(),
        &SpeechStreamEvent::Done {
            frames: 3,
            metrics: None
        }
    );
    assert!(fake.requests()[1]
        .json_body()
        .get("stream_format")
        .is_none());

    fake.set_speech_error(
        503,
        json!({"error": {"message": "tts busy", "code": "UNAVAILABLE", "type": "loom_request_error"}}),
    );
    assert!(matches!(
        client
            .synthesize(
                SpeechRequest {
                    alias: "tts".to_string(),
                    input: "x".to_string(),
                    voice: "alloy".to_string(),
                    instructions: None,
                    speed: None,
                    seed: None,
                    format: SpeechFormat::Sse,
                },
                CancelToken::new(),
            )
            .await,
        Err(LoomError::Unavailable { .. })
    ));

    // Validation errors before any request.
    assert!(matches!(
        client
            .synthesize(
                SpeechRequest {
                    alias: "tts".to_string(),
                    input: "".to_string(),
                    voice: "alloy".to_string(),
                    instructions: None,
                    speed: None,
                    seed: None,
                    format: SpeechFormat::Sse,
                },
                CancelToken::new(),
            )
            .await,
        Err(LoomError::InvalidRequest { .. })
    ));
    assert!(matches!(
        client
            .synthesize(
                SpeechRequest {
                    alias: "tts".to_string(),
                    input: "hi".to_string(),
                    voice: "alloy".to_string(),
                    instructions: None,
                    speed: Some(9.0),
                    seed: None,
                    format: SpeechFormat::Sse,
                },
                CancelToken::new(),
            )
            .await,
        Err(LoomError::InvalidRequest { .. })
    ));
}

#[tokio::test]
async fn checkpoint_pin_suspend_delete_fork_rewind_and_restart_loss() {
    let fake = FakeLoom::start();
    let client = client_for(&fake);
    let model = "test-chat-deployment";
    let chat_request = |session: &str, checkpoint: Option<&str>| {
        let mut req = ChatRequest::new("chat", vec![ChatMessage::user("hi")]);
        req.session_key = Some(session.to_string());
        req.checkpoint = checkpoint.map(str::to_string);
        req
    };
    // Create source session.
    fake.push_chat(FakeChatResponse::sse(default_writes(model)));
    collect_chat(&client, chat_request("gabby-src", None))
        .await
        .unwrap();
    let pin = client
        .pin_checkpoint(CheckpointRequest {
            alias: "chat".to_string(),
            name: "cp1".to_string(),
            session_key: Some("gabby-src".to_string()),
        })
        .await
        .unwrap();
    assert_eq!(pin.checkpoint, "cp1");
    assert_eq!(pin.position, Some(10));
    assert!(pin.pinned);
    let requests = fake.requests();
    let pin_req = requests.last().unwrap();
    assert_eq!(pin_req.method, "POST");
    assert_eq!(pin_req.path, "/v1/checkpoints/cp1");
    assert_eq!(pin_req.header("x-loom-model"), Some(model));
    assert_eq!(pin_req.header("x-loom-session"), Some("gabby-src"));
    assert!(pin_req.body.is_empty());

    // Duplicate pin -> Conflict; busy session -> Busy.
    assert!(matches!(
        client
            .pin_checkpoint(CheckpointRequest {
                alias: "chat".to_string(),
                name: "cp1".to_string(),
                session_key: Some("gabby-src".to_string()),
            })
            .await,
        Err(LoomError::Conflict { .. })
    ));
    fake.push_chat(FakeChatResponse::sse(default_writes(model)));
    collect_chat(&client, chat_request("gabby-busy", None))
        .await
        .unwrap();
    fake.set_session_busy("gabby-busy", true);
    assert!(matches!(
        client
            .pin_checkpoint(CheckpointRequest {
                alias: "chat".to_string(),
                name: "cp-busy".to_string(),
                session_key: Some("gabby-busy".to_string()),
            })
            .await,
        Err(LoomError::Busy { .. })
    ));
    fake.set_session_busy("gabby-busy", false);

    // Suspend/delete.
    let suspended = client
        .suspend_checkpoint(CheckpointRequest {
            alias: "chat".to_string(),
            name: "cp1".to_string(),
            session_key: None,
        })
        .await
        .unwrap();
    assert_eq!(suspended.host_snapshot_bytes, Some(4096));
    fake.set_suspend_supported(false);
    assert!(matches!(
        client
            .suspend_checkpoint(CheckpointRequest {
                alias: "chat".to_string(),
                name: "cp1".to_string(),
                session_key: None,
            })
            .await,
        Err(LoomError::InvalidRequest { .. })
    ));
    fake.set_suspend_supported(true);

    // Fork (new destination session + source checkpoint) and rewind (same session).
    fake.push_chat(FakeChatResponse::sse(default_writes(model)));
    collect_chat(&client, chat_request("gabby-fork", Some("cp1")))
        .await
        .unwrap();
    fake.push_chat(FakeChatResponse::sse(default_writes(model)));
    collect_chat(&client, chat_request("gabby-src", Some("cp1")))
        .await
        .unwrap();
    let requests = fake.requests();
    let fork_req = &requests[requests.len() - 2];
    let rewind_req = &requests[requests.len() - 1];
    assert_eq!(fork_req.path, "/v1/chat/completions");
    assert_eq!(fork_req.header("x-loom-checkpoint"), Some("cp1"));
    assert_eq!(fork_req.header("x-loom-session"), Some("gabby-fork"));
    assert_eq!(rewind_req.path, "/v1/chat/completions");
    assert_eq!(rewind_req.header("x-loom-checkpoint"), Some("cp1"));
    assert_eq!(rewind_req.header("x-loom-session"), Some("gabby-src"));

    // Missing checkpoint -> NotFound.
    assert!(matches!(
        client
            .chat_stream(chat_request("gabby-x", Some("missing-cp")), CancelToken::new())
            .await,
        Err(LoomError::NotFound { .. })
    ));

    let deleted = client
        .delete_checkpoint(CheckpointRequest {
            alias: "chat".to_string(),
            name: "cp1".to_string(),
            session_key: None,
        })
        .await
        .unwrap();
    assert!(!deleted.pinned);
    assert_eq!(deleted.position, Some(10));
    assert!(matches!(
        client
            .delete_checkpoint(CheckpointRequest {
                alias: "chat".to_string(),
                name: "cp1".to_string(),
                session_key: None,
            })
            .await,
        Err(LoomError::NotFound { .. })
    ));

    // Restart loss: sessions and checkpoints gone -> missing checkpoint/session errors.
    fake.push_chat(FakeChatResponse::sse(default_writes(model)));
    collect_chat(&client, chat_request("gabby-pre", None))
        .await
        .unwrap();
    client
        .pin_checkpoint(CheckpointRequest {
            alias: "chat".to_string(),
            name: "cp-pre".to_string(),
            session_key: Some("gabby-pre".to_string()),
        })
        .await
        .unwrap();
    fake.simulate_restart();
    assert!(matches!(
        client
            .chat_stream(chat_request("gabby-pre", Some("cp-pre")), CancelToken::new())
            .await,
        Err(LoomError::NotFound { .. })
    ));
    assert!(matches!(
        client
            .pin_checkpoint(CheckpointRequest {
                alias: "chat".to_string(),
                name: "cp-after".to_string(),
                session_key: Some("gabby-pre".to_string()),
            })
            .await,
        Err(LoomError::NotFound { .. })
    ));

    // Invalid names / missing session key fail before any request.
    let before = fake.requests().len();
    for bad in ["", "has space", "slash/name", &"x".repeat(65)] {
        assert!(matches!(
            client
                .pin_checkpoint(CheckpointRequest {
                    alias: "chat".to_string(),
                    name: bad.to_string(),
                    session_key: Some("gabby-src".to_string()),
                })
                .await,
            Err(LoomError::InvalidRequest { .. })
        ));
    }
    assert!(matches!(
        client
            .pin_checkpoint(CheckpointRequest {
                alias: "chat".to_string(),
                name: "cp-ok".to_string(),
                session_key: None,
            })
            .await,
        Err(LoomError::InvalidRequest { .. })
    ));
    assert_eq!(fake.requests().len(), before);
}

fn default_writes(model: &str) -> Vec<FakeWrite> {
    gabby::loom::default_chat_writes(model, &["ok"])
}

#[tokio::test]
async fn health_reports_alias_readiness_from_status() {
    let fake = FakeLoom::start();
    fake.set_status_deployments(vec![
        json!({"id": "test-chat-deployment", "loom": {"registration": "ready", "kind": "text", "device": "gpu1", "pool": "test-primary-pool"}}),
        json!({"id": "test-quick-deployment", "loom": {"registration": "ready", "kind": "recognition", "device": "gpu0", "pool": "media"}}),
        json!({"id": "test-quality-deployment", "loom": {"registration": "ready", "kind": "recognition", "device": "gpu0", "pool": "media"}}),
        json!({"id": "test-tts-deployment", "loom": {"registration": "ready", "kind": "speech", "device": "gpu0", "pool": "media"}}),
    ]);
    let client = client_for(&fake);
    let health = client.health().await.unwrap();
    assert!(health.all_aliases_ready);
    assert_eq!(health.aliases.len(), 4);
    let chat = &health.aliases["chat"];
    assert_eq!(chat.deployment, "test-chat-deployment");
    assert_eq!(chat.preset, "test-chat-preset");
    assert_eq!(chat.endpoint, fake.base_url());
    assert!(chat.ready);
    assert_eq!(chat.registration.as_deref(), Some("ready"));
    let deployments = &health.endpoints[&fake.base_url()];
    assert_eq!(deployments.len(), 4);
    assert_eq!(deployments[0].id, "test-chat-deployment");
    assert_eq!(deployments[0].device.as_deref(), Some("gpu1"));
    assert_eq!(deployments[0].pool.as_deref(), Some("test-primary-pool"));
    assert_eq!(fake.requests()[0].method, "GET");
    assert_eq!(fake.requests()[0].path, "/v1/status");

    // One deployment not ready -> alias not ready, overall false.
    fake.set_status_deployments(vec![
        json!({"id": "test-chat-deployment", "loom": {"registration": "ready"}}),
        json!({"id": "test-quick-deployment", "loom": {"registration": "loading"}}),
        json!({"id": "test-quality-deployment", "loom": {"registration": "ready"}}),
        json!({"id": "test-tts-deployment", "loom": {"registration": "ready"}}),
    ]);
    let health = client.health().await.unwrap();
    assert!(!health.all_aliases_ready);
    assert!(!health.aliases["quick-asr"].ready);
    assert_eq!(
        health.aliases["quick-asr"].registration.as_deref(),
        Some("loading")
    );
    assert!(health.aliases["chat"].ready);

    fake.set_status_error(
        503,
        json!({"error": {"message": "down", "code": "UNAVAILABLE", "type": "loom_route_error"}}),
    );
    assert!(matches!(client.health().await, Err(LoomError::Unavailable { .. })));
}

#[test]
fn sse_parser_handles_partial_lines_crlf_comments_and_multiline_data() {
    let mut parser = SseParser::new();
    let mut events = Vec::new();
    events.extend(
        parser
            .feed(b": comment\r\nevent: speech.audio.delta\r\ndata: {\"a\":")
            .unwrap(),
    );
    assert!(events.is_empty());
    events.extend(parser.feed(b"1}\r\n\r\ndata: line1\ndata: line2\n\n").unwrap());
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].event.as_deref(), Some("speech.audio.delta"));
    assert_eq!(events[0].data, "{\"a\":1}");
    assert_eq!(events[1].event, None);
    assert_eq!(events[1].data, "line1\nline2");
    let more = parser.feed(b"data: tail").unwrap();
    assert!(more.is_empty());
    let tail = parser.finish().unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].data, "tail");
    // Invalid UTF-8 line is a protocol error.
    let mut parser = SseParser::new();
    assert!(matches!(
        parser.feed(b"data: \xff\n\n"),
        Err(LoomError::Protocol { .. })
    ));
}

#[test]
fn model_registry_alias_resolution_and_validation() {
    let config = test_config("http://127.0.0.1:18080/");
    let registry = ModelRegistry::from_config(&config).unwrap();
    let chat = registry.resolve("chat").unwrap();
    assert_eq!(chat.alias, "chat");
    assert_eq!(chat.deployment, "test-chat-deployment");
    assert_eq!(chat.preset, "test-chat-preset");
    assert_eq!(chat.endpoint, "http://127.0.0.1:18080");
    assert_eq!(chat.chat_url(), "http://127.0.0.1:18080/v1/chat/completions");
    assert_eq!(
        registry.resolve("quick-asr").unwrap().deployment,
        "test-quick-deployment"
    );
    assert_eq!(
        registry.resolve("quality-asr").unwrap().deployment,
        "test-quality-deployment"
    );
    assert_eq!(registry.resolve("tts").unwrap().deployment, "test-tts-deployment");
    assert!(matches!(
        registry.resolve("missing"),
        Err(LoomError::UnknownAlias(a)) if a == "missing"
    ));
    assert_eq!(registry.default_endpoint(), "http://127.0.0.1:18080");
    assert_eq!(session_key("s1"), "gabby-s1");

    // Alias endpoint override.
    let mut config2 = config.clone();
    config2.aliases.get_mut("tts").unwrap().endpoint =
        Some("http://127.0.0.1:19090/".to_string());
    let registry2 = ModelRegistry::from_config(&config2).unwrap();
    assert_eq!(
        registry2.resolve("tts").unwrap().endpoint,
        "http://127.0.0.1:19090"
    );
    assert_eq!(
        registry2.resolve("chat").unwrap().endpoint,
        "http://127.0.0.1:18080"
    );

    // Invalid config surfaces Config error.
    let mut bad = config.clone();
    bad.server.http_listen = "bad".to_string();
    assert!(matches!(
        ModelRegistry::from_config(&bad),
        Err(LoomError::Config(_))
    ));

    validate_checkpoint_name("gabby-abc_r1.0").unwrap();
    assert!(validate_checkpoint_name("").is_err());
    assert!(validate_checkpoint_name("a b").is_err());
    assert!(validate_checkpoint_name(&"x".repeat(65)).is_err());

    // ChatMessage constructors preserve roles/fields.
    let assistant = ChatMessage::assistant_with_tool_calls(
        None,
        vec![gabby::loom::LoomToolCall::new(
            Some("c1".to_string()),
            "tool",
            "{}",
        )],
    );
    assert_eq!(assistant.role, ChatRole::Assistant);
    assert!(assistant.content.is_none());
    assert_eq!(assistant.tool_calls.unwrap()[0].function.name, "tool");
    let tool = ChatMessage::tool("c1", "result");
    assert_eq!(tool.role, ChatRole::Tool);
    assert_eq!(tool.tool_call_id.as_deref(), Some("c1"));
    let dev = ChatMessage::developer("d");
    assert_eq!(dev.role, ChatRole::Developer);
}
