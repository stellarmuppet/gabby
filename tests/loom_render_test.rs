// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use gabby::control::{ControlSchema, VoiceDirective};
use gabby::loom::{
    CanonicalHistoryRenderer, ChatRole, ChatSampling, EphemeralTurnContext, FollowUpHint,
    RenderError, ResponseModality, ResponseStyle, ToolSpec, TurnSignal, render_turn_signal,
};
use gabby::protocol::records::{AssistantHistory, HistoryRecord, RecordError};
use serde_json::json;

fn sample_history() -> Vec<HistoryRecord> {
    let mut meta = serde_json::Map::new();
    meta.insert("k".to_string(), json!("v"));
    vec![
        HistoryRecord::turn(
            "t1",
            "What's the weather?",
            Some("u1".to_string()),
            AssistantHistory::Speak {
                text: "Sunny and 20 degrees.".to_string(),
                close_audio: false,
            },
            Default::default(),
        ),
        HistoryRecord::turn(
            "t2",
            "Just a glance",
            None,
            AssistantHistory::Silence { close_audio: true },
            Default::default(),
        ),
        HistoryRecord::barge_in("Wait, actually...", Some("u2".to_string()), Default::default()),
        HistoryRecord::compaction("Summary: user asked about weather.", meta),
    ]
}

#[test]
fn canonical_history_renderer_preserves_boundaries_and_never_mixes_channels() {
    let mut signal = TurnSignal::default();
    signal.response_style = Some(ResponseStyle::Concise);
    signal.max_sentences = Some(2);
    signal.follow_up = Some(FollowUpHint::AskFollowUp);
    signal.close_mic = true;
    signal.response_modality = ResponseModality::SpokenAndDisplayed;
    signal.allowed_tools = Some(vec!["utterance.quality_transcribe".to_string()]);
    signal.voice = Some(VoiceDirective {
        id: Some("v1".to_string()),
        instructions: Some("calm".to_string()),
        speed: Some(1.1),
        seed: Some(7),
    });
    let ephemeral = EphemeralTurnContext {
        turn_suffix: "Reply in one or two sentences.".to_string(),
        turn_signal: Some(signal.clone()),
        include_line_discipline: true,
    };
    let messages = CanonicalHistoryRenderer::render_messages(
        "You are Gabby.",
        &sample_history(),
        &ephemeral,
        Some("And remind me tomorrow."),
    )
    .unwrap();

    // Exact channel order and roles.
    let roles: Vec<ChatRole> = messages.iter().map(|m| m.role).collect();
    assert_eq!(
        roles,
        vec![
            ChatRole::System,
            ChatRole::User,
            ChatRole::Assistant,
            ChatRole::User,
            ChatRole::Assistant,
            ChatRole::Developer, // barge-in marker
            ChatRole::User,      // barge-in transcript
            ChatRole::Developer, // compaction summary
            ChatRole::Developer, // turn suffix
            ChatRole::Developer, // line discipline
            ChatRole::Developer, // turn signal JSON
            ChatRole::User,      // current utterance
        ]
    );
    assert_eq!(messages[0].content.as_deref(), Some("You are Gabby."));
    assert_eq!(messages[1].content.as_deref(), Some("What's the weather?"));
    assert_eq!(messages[2].content.as_deref(), Some("Sunny and 20 degrees."));
    assert_eq!(messages[3].content.as_deref(), Some("Just a glance"));
    // Silence is a typed outcome rendered as empty assistant content, never
    // injected control markup in free text.
    assert_eq!(messages[4].content.as_deref(), Some(""));
    assert!(!messages[4].content.as_deref().unwrap().contains('<'));
    assert_eq!(
        messages[5].content.as_deref(),
        Some("The user interrupted the previous assistant turn.")
    );
    assert_eq!(messages[6].content.as_deref(), Some("Wait, actually..."));
    assert_eq!(
        messages[7].content.as_deref(),
        Some("Summary: user asked about weather.")
    );
    assert_eq!(
        messages[8].content.as_deref(),
        Some("Reply in one or two sentences.")
    );
    let line_discipline = messages[9].content.as_deref().unwrap();
    assert!(line_discipline.contains("<silent-response/>"));
    assert!(line_discipline.contains("<context-ack/>"));
    let signal_text = messages[10].content.as_deref().unwrap();
    assert!(signal_text.starts_with("Turn signal (JSON): "));
    let parsed: serde_json::Value =
        serde_json::from_str(signal_text.trim_start_matches("Turn signal (JSON): ")).unwrap();
    assert_eq!(parsed, serde_json::to_value(&signal).unwrap());
    // Turn signal segment contains no transcript/response text.
    assert!(!signal_text.contains("weather"));
    assert!(!signal_text.contains("Sunny"));
    assert!(!signal_text.contains("remind"));
    assert_eq!(messages[11].content.as_deref(), Some("And remind me tomorrow."));

    // No message merged transcript free text with instructions.
    assert!(!messages[5].content.as_deref().unwrap().contains("Wait"));
    assert!(!messages[8].content.as_deref().unwrap().contains("weather"));
    // Speaker transcripts never contain control tags.
    for msg in &messages {
        if msg.role == ChatRole::User || msg.role == ChatRole::Assistant {
            let content = msg.content.as_deref().unwrap_or("");
            assert!(!content.contains("<silent-response/>"));
            assert!(!content.contains("<context-ack/>"));
            assert!(!content.contains("<voice"));
        }
    }
}

#[test]
fn renderer_handles_empty_inputs_and_disabled_line_discipline() {
    let ephemeral = EphemeralTurnContext {
        turn_suffix: String::new(),
        turn_signal: None,
        include_line_discipline: false,
    };
    let messages =
        CanonicalHistoryRenderer::render_messages("", &[], &ephemeral, None).unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].role, ChatRole::System);
    assert_eq!(messages[0].content.as_deref(), Some(""));

    let messages = CanonicalHistoryRenderer::render_messages(
        "",
        &[],
        &ephemeral,
        Some("hi"),
    )
    .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].role, ChatRole::User);
    assert_eq!(messages[0].content.as_deref(), Some("hi"));
}

#[test]
fn renderer_rejects_invalid_history_records() {
    let bad = HistoryRecord::Compaction {
        v: 2,
        created_at: "2026-01-01T00:00:00Z".to_string(),
        summary_text: "x".to_string(),
        metadata: Default::default(),
    };
    let ephemeral = EphemeralTurnContext {
        include_line_discipline: false,
        ..Default::default()
    };
    match CanonicalHistoryRenderer::render_messages("sys", &[bad], &ephemeral, None) {
        Err(RenderError::Record(RecordError::UnsupportedVersion { found: 2, expected: 1 })) => {}
        other => panic!("expected UnsupportedVersion, got {other:?}"),
    }
    let bad_turn = HistoryRecord::turn(
        "  ",
        "x",
        None,
        AssistantHistory::Silence { close_audio: false },
        Default::default(),
    );
    assert!(matches!(
        CanonicalHistoryRenderer::render_messages("sys", &[bad_turn], &ephemeral, None),
        Err(RenderError::Record(_))
    ));
}

#[test]
fn render_request_sets_metadata_without_session_headers() {
    let mut sampling = ChatSampling::default();
    sampling.max_tokens = Some(256);
    sampling.enable_thinking = Some(true);
    sampling.reasoning_effort = Some("low".to_string());
    let tools = vec![ToolSpec {
        name: "utterance.quality_transcribe".to_string(),
        description: "Run quality ASR".to_string(),
        parameters: json!({"type": "object", "properties": {}}),
    }];
    let ephemeral = EphemeralTurnContext {
        include_line_discipline: false,
        ..Default::default()
    };
    let req = CanonicalHistoryRenderer::render_request(
        "chat",
        "sys",
        &[],
        &ephemeral,
        Some("hello"),
        tools.clone(),
        sampling.clone(),
    )
    .unwrap();
    assert_eq!(req.alias, "chat");
    assert_eq!(req.tools, tools);
    assert_eq!(req.sampling, sampling);
    assert_eq!(req.session_key, None);
    assert_eq!(req.checkpoint, None);
    assert_eq!(req.messages.len(), 2);
    assert_eq!(req.messages[1].content.as_deref(), Some("hello"));
}

#[test]
fn turn_signal_rendering_and_schema_helpers() {
    let signal = TurnSignal::default();
    let rendered = render_turn_signal(&signal).unwrap();
    assert!(rendered.starts_with("Turn signal (JSON): "));
    let value: serde_json::Value =
        serde_json::from_str(rendered.trim_start_matches("Turn signal (JSON): ")).unwrap();
    assert_eq!(value["response_modality"], "spoken");
    assert_eq!(value.get("close_mic"), None);

    let ephemeral = EphemeralTurnContext {
        turn_signal: Some(signal),
        ..Default::default()
    };
    let map = ephemeral.signal_map();
    assert_eq!(map["response_modality"], json!("spoken"));

    // The line discipline references the same schema elements.
    let schema = ControlSchema::v1();
    assert!(schema.parse_tag_body("voice/").is_err());
    assert!(schema.parse_tag_body("earcon/").is_err());
    assert!(schema.parse_tag_body("feedback/").is_err());
    assert!(schema.parse_tag_body("silent-response/").is_ok());
    assert!(schema.parse_tag_body("close-audio/").is_ok());
    assert!(schema.parse_tag_body("context-ack/").is_ok());
}
