// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use gabby::control::{
    BoundaryEvent, BoundarySegment, CONTROL_SCHEMA_VERSION, ControlChannelDecoder,
    ControlDecodeError, ControlSchema, ControlSignal, FeedbackChannelSelection, VoiceDirective,
    decode_all, decode_all_with_schema, decode_chunk, events_to_segments, line_discipline_text,
    schema_version,
};
use serde_json::json;

fn texts(segments: &[BoundarySegment]) -> Vec<&str> {
    segments
        .iter()
        .filter_map(|s| match s {
            BoundarySegment::FreeText(t) => Some(t.as_str()),
            BoundarySegment::Control(_) => None,
        })
        .collect()
}

fn controls(segments: &[BoundarySegment]) -> Vec<ControlSignal> {
    segments
        .iter()
        .filter_map(|s| match s {
            BoundarySegment::Control(c) => Some(c.clone()),
            BoundarySegment::FreeText(_) => None,
        })
        .collect()
}

fn decode_chunks(chunks: &[&str]) -> Result<Vec<BoundarySegment>, ControlDecodeError> {
    let mut decoder = ControlChannelDecoder::new();
    let mut events = Vec::new();
    for chunk in chunks {
        events.extend(decoder.feed(chunk)?);
    }
    events.extend(decoder.finish()?);
    Ok(events_to_segments(events))
}

#[test]
fn plain_text_is_opaque_free_text() {
    assert_eq!(
        decode_all("hello world").unwrap(),
        vec![BoundarySegment::FreeText("hello world".to_string())]
    );
    assert_eq!(decode_all("").unwrap(), vec![]);
    assert_eq!(
        decode_all("  \n\t ").unwrap(),
        vec![BoundarySegment::FreeText("  \n\t ".to_string())]
    );
    assert_eq!(
        decode_all("").unwrap(),
        decode_chunks(&["", "", ""]).unwrap()
    );
}

#[test]
fn all_v1_control_signals_decode() {
    let input = concat!(
        "Hi <silent-response/> <close-audio/> ",
        "<voice id=\"alloy\" instructions=\"warm &amp; &lt;calm&gt;\" speed=\"1.25\" seed=\"42\"/> ",
        "<earcon id=\"soft-chime\"/> ",
        "<feedback id=\"thinking\" channels=\"both\"/> ",
        "<feedback id='checking-heard'/> ",
        "<context-ack/> bye"
    );
    let segments = decode_all(input).unwrap();
    assert_eq!(
        texts(&segments),
        vec!["Hi ", " ", " ", " ", " ", " ", " ", " bye"]
    );
    assert_eq!(
        controls(&segments),
        vec![
            ControlSignal::SilentResponse,
            ControlSignal::CloseAudio,
            ControlSignal::Voice(VoiceDirective {
                id: Some("alloy".to_string()),
                instructions: Some("warm & <calm>".to_string()),
                speed: Some(1.25),
                seed: Some(42),
            }),
            ControlSignal::Earcon {
                id: "soft-chime".to_string()
            },
            ControlSignal::Feedback {
                id: "thinking".to_string(),
                channels: Some(FeedbackChannelSelection::Both),
            },
            ControlSignal::Feedback {
                id: "checking-heard".to_string(),
                channels: None,
            },
            ControlSignal::ContextAck,
        ]
    );
    // No raw control markup ever appears in free text.
    for text in texts(&segments) {
        assert!(!text.contains("<silent-response/>"));
        assert!(!text.contains("<voice"));
        assert!(!text.contains("<earcon"));
        assert!(!text.contains("<feedback"));
        assert!(!text.contains("<context-ack/>"));
    }
}

#[test]
fn silent_response_alone_is_a_single_control_segment() {
    assert_eq!(
        decode_all("  <silent-response/>  ").unwrap(),
        vec![
            BoundarySegment::FreeText("  ".to_string()),
            BoundarySegment::Control(ControlSignal::SilentResponse),
            BoundarySegment::FreeText("  ".to_string()),
        ]
    );
    assert_eq!(
        decode_all("<silent-response />").unwrap(),
        vec![BoundarySegment::Control(ControlSignal::SilentResponse)]
    );
}

#[test]
fn streaming_decode_matches_full_decode_for_every_split_boundary() {
    let input = concat!(
        "before <silent-response/> mid ",
        "<voice id='v1' speed=\"1.5\" instructions=\"a &amp; b &lt;c&gt;\"/> ",
        "after &lt;tag&gt; &quot;q&quot; &#65; end"
    );
    let expected = decode_all(input).unwrap();
    let mut boundaries: Vec<usize> = input.char_indices().map(|(i, _)| i).collect();
    boundaries.push(input.len());
    for &b in &boundaries {
        let (a, b) = input.split_at(b);
        assert_eq!(
            decode_chunks(&[a, b]).unwrap(),
            expected,
            "split at byte {b}"
        );
    }
    // Every single character in its own chunk exercises pending tags/entities.
    let chars: Vec<String> = input.chars().map(|c| c.to_string()).collect();
    let refs: Vec<&str> = chars.iter().map(String::as_str).collect();
    assert_eq!(decode_chunks(&refs).unwrap(), expected);
    // Three-way splits at all byte boundaries (small input).
    let small = "x <voice id=\"v\" seed=\"7\"/> y &amp; z";
    let expected_small = decode_all(small).unwrap();
    let bounds: Vec<usize> = small.char_indices().map(|(i, _)| i).chain([small.len()]).collect();
    for &i in &bounds {
        for &j in &bounds {
            if j < i {
                continue;
            }
            let (first, rest) = small.split_at(i);
            let (second, third) = rest.split_at(j - i);
            assert_eq!(
                decode_chunks(&[first, second, third]).unwrap(),
                expected_small,
                "split {i},{j}"
            );
        }
    }
}

#[test]
fn escape_entities_decode_in_text_only_as_free_text() {
    let segments = decode_all(
        "&lt;silent-response/&gt; &amp; &quot;q&quot; &apos;a&apos; &#65; &#x42;",
    )
    .unwrap();
    assert_eq!(
        segments,
        vec![BoundarySegment::FreeText(
            "<silent-response/> & \"q\" 'a' A B".to_string()
        )]
    );
    // Bare ampersands are literal text.
    assert_eq!(
        decode_all("AT&T R&D okay").unwrap(),
        vec![BoundarySegment::FreeText("AT&T R&D okay".to_string())]
    );
    // Unterminated entity is literal at finish.
    assert_eq!(
        decode_all("a &amp b").unwrap(),
        vec![BoundarySegment::FreeText("a &amp b".to_string())]
    );
    assert_eq!(
        decode_chunks(&["a &am", "p"]).unwrap(),
        vec![BoundarySegment::FreeText("a &amp".to_string())]
    );
    assert_eq!(
        decode_chunks(&["a &am", "p;"]).unwrap(),
        vec![BoundarySegment::FreeText("a &".to_string())]
    );
    // Unknown complete entity fails closed.
    assert!(matches!(
        decode_all("hello &bogus;"),
        Err(ControlDecodeError::MalformedEntity(_))
    ));
    assert!(matches!(
        decode_all("&;"),
        Err(ControlDecodeError::MalformedEntity(_))
    ));
    assert!(matches!(
        decode_all("&#x110000;"),
        Err(ControlDecodeError::MalformedEntity(_))
    ));
    assert!(matches!(
        decode_all("&#999999999999999999999;"),
        Err(ControlDecodeError::MalformedEntity(_))
    ));
    // Entity split across chunks.
    assert_eq!(
        decode_chunks(&["&lt;", "x", "&gt;"]).unwrap(),
        vec![BoundarySegment::FreeText("<x>".to_string())]
    );
}

#[test]
fn malformed_and_unknown_controls_fail_closed() {
    let cases: Vec<(&str, fn(&ControlDecodeError) -> bool, &str)> = vec![
        (
            "raw <",
            |e| matches!(e, ControlDecodeError::UnterminatedTag),
            "unterminated",
        ),
        (
            "a <silent-response> b",
            |e| matches!(e, ControlDecodeError::Malformed(_)),
            "missing self-close",
        ),
        (
            "</silent-response>",
            |e| matches!(e, ControlDecodeError::Malformed(_)),
            "closing tag",
        ),
        (
            "<silent-response/> tail <",
            |e| matches!(e, ControlDecodeError::UnterminatedTag),
            "trailing unterminated",
        ),
        (
            "<sparkle/>",
            |e| matches!(e, ControlDecodeError::UnknownControl { .. }),
            "unknown element",
        ),
        (
            "<voice foo=\"x\"/>",
            |e| matches!(e, ControlDecodeError::UnknownAttribute { .. }),
            "unknown attr",
        ),
        (
            "<silent-response x=\"1\"/>",
            |e| matches!(e, ControlDecodeError::UnknownAttribute { .. }),
            "attrs on empty element",
        ),
        (
            "<voice/>",
            |e| matches!(e, ControlDecodeError::Malformed(_)),
            "empty voice",
        ),
        (
            "<voice id=\"a\" id=\"b\"/>",
            |e| matches!(e, ControlDecodeError::DuplicateAttribute { .. }),
            "duplicate attr",
        ),
        (
            "<earcon/>",
            |e| matches!(e, ControlDecodeError::MissingAttribute { .. }),
            "earcon missing id",
        ),
        (
            "<earcon id=\"../evil\"/>",
            |e| matches!(e, ControlDecodeError::InvalidAttributeValue { .. }),
            "earcon bad id",
        ),
        (
            "<feedback channels=\"both\"/>",
            |e| matches!(e, ControlDecodeError::MissingAttribute { .. }),
            "feedback missing id",
        ),
        (
            "<feedback id=\"x\" channels=\"loud\"/>",
            |e| matches!(e, ControlDecodeError::InvalidAttributeValue { .. }),
            "feedback bad channels",
        ),
        (
            "<voice id=\"x\" speed=\"fast\"/>",
            |e| matches!(e, ControlDecodeError::InvalidAttributeValue { .. }),
            "voice bad speed",
        ),
        (
            "<voice id=\"x\" speed=\"5\"/>",
            |e| matches!(e, ControlDecodeError::InvalidAttributeValue { .. }),
            "voice speed range",
        ),
        (
            "<voice id=\"x\" speed=\"NaN\"/>",
            |e| matches!(e, ControlDecodeError::InvalidAttributeValue { .. }),
            "voice speed NaN",
        ),
        (
            "<voice id=\"x\" seed=\"-1\"/>",
            |e| matches!(e, ControlDecodeError::InvalidAttributeValue { .. }),
            "voice bad seed",
        ),
        (
            "<voice id=\"x\" seed=\"18446744073709551616\"/>",
            |e| matches!(e, ControlDecodeError::InvalidAttributeValue { .. }),
            "voice seed overflow",
        ),
        (
            "<voice id=\"\"/>",
            |e| matches!(e, ControlDecodeError::InvalidAttributeValue { .. }),
            "voice empty id",
        ),
        (
            "<voice id=\"x/>",
            |e| matches!(e, ControlDecodeError::UnterminatedQuote),
            "unterminated quote",
        ),
        (
            "<voice id=\"a<b\"/>",
            |e| matches!(e, ControlDecodeError::NestedTag),
            "raw < in attr",
        ),
        (
            "< silent-response/>",
            |e| matches!(e, ControlDecodeError::Malformed(_)),
            "leading whitespace",
        ),
        (
            "<silent-response/ >",
            |e| matches!(e, ControlDecodeError::Malformed(_)),
            "space after slash",
        ),
        (
            "<voice id=\"x\"<silent-response/>",
            |e| matches!(e, ControlDecodeError::NestedTag),
            "nested <",
        ),
        (
            "<!DOCTYPE/>",
            |e| matches!(e, ControlDecodeError::Malformed(_)),
            "declaration",
        ),
    ];
    for (input, predicate, label) in cases {
        let err = decode_all(input).expect_err(label);
        assert!(predicate(&err), "{label}: unexpected error {err:?}");
    }
    // Tag length limit.
    let long = format!("<voice id=\"{}\"/>", "x".repeat(5000));
    assert!(matches!(
        decode_all(&long),
        Err(ControlDecodeError::TagTooLong)
    ));
}

#[test]
fn decoder_holds_partial_tags_and_poison_fails_closed() {
    let mut decoder = ControlChannelDecoder::new();
    let first = decoder.feed("hello <sil").unwrap();
    assert_eq!(
        first,
        vec![BoundaryEvent::TextDelta("hello ".to_string())]
    );
    let second = decoder.feed("ent-response").unwrap();
    assert!(second.is_empty());
    assert!(matches!(
        decoder.finish(),
        Err(ControlDecodeError::UnterminatedTag)
    ));
    assert!(matches!(
        decoder.feed(" more"),
        Err(ControlDecodeError::Poisoned)
    ));
    assert!(matches!(
        decoder.finish(),
        Err(ControlDecodeError::Poisoned)
    ));

    let mut decoder = ControlChannelDecoder::new();
    assert!(matches!(
        decoder.feed("<sparkle/> tail"),
        Err(ControlDecodeError::UnknownControl { .. })
    ));
    assert!(matches!(
        decoder.feed("valid <silent-response/>"),
        Err(ControlDecodeError::Poisoned)
    ));
    assert!(matches!(decoder.finish(), Err(ControlDecodeError::Poisoned)));
}

#[test]
fn finish_and_feed_semantics() {
    let mut decoder = ControlChannelDecoder::new();
    let events = decoder.feed("a &am").unwrap();
    assert_eq!(events, vec![BoundaryEvent::TextDelta("a ".to_string())]);
    let events = decoder.finish().unwrap();
    assert_eq!(
        events,
        vec![BoundaryEvent::TextDelta("&am".to_string())]
    );
    assert!(matches!(
        decoder.feed("x"),
        Err(ControlDecodeError::Finished)
    ));
    assert!(matches!(decoder.finish(), Err(ControlDecodeError::Finished)));

    let events = decode_chunk("x <silent-response/> y").unwrap();
    assert_eq!(
        events,
        vec![
            BoundaryEvent::TextDelta("x ".to_string()),
            BoundaryEvent::Control(ControlSignal::SilentResponse),
            BoundaryEvent::TextDelta(" y".to_string()),
        ]
    );
}

#[test]
fn schema_versions_and_line_discipline_are_versioned() {
    assert_eq!(schema_version(), CONTROL_SCHEMA_VERSION);
    assert_eq!(ControlSchema::default().version, 1);
    assert_eq!(ControlSchema::v1().validate().unwrap(), ());

    let bad = ControlSchema { version: 99 };
    assert!(matches!(
        bad.validate(),
        Err(ControlDecodeError::UnsupportedSchemaVersion { found: 99, expected: 1 })
    ));
    assert!(matches!(
        decode_all_with_schema(&bad, "hello"),
        Err(ControlDecodeError::UnsupportedSchemaVersion { .. })
    ));
    let mut decoder = ControlChannelDecoder::with_schema(bad);
    assert!(matches!(
        decoder.feed("hello"),
        Err(ControlDecodeError::UnsupportedSchemaVersion { .. })
    ));
    assert!(matches!(decoder.finish(), Err(ControlDecodeError::Poisoned)));

    // Schema-driven parsing yields typed signals and JSON-serializable forms.
    let schema = ControlSchema::v1();
    let sig = schema
        .parse_tag_body("feedback id=\"thinking\" channels=\"spoken\"/")
        .unwrap();
    assert_eq!(
        sig,
        ControlSignal::Feedback {
            id: "thinking".to_string(),
            channels: Some(FeedbackChannelSelection::Spoken),
        }
    );
    assert_eq!(
        serde_json::to_value(&sig).unwrap(),
        json!({"signal": "feedback", "id": "thinking", "channels": "spoken"})
    );
    assert_eq!(sig.element_name(), "feedback");

    let text = line_discipline_text();
    for token in [
        "<silent-response/>",
        "<close-audio/>",
        "<voice",
        "<earcon",
        "<feedback",
        "<context-ack/>",
        "&lt;",
        "&gt;",
        "&amp;",
    ] {
        assert!(text.contains(token), "line discipline missing {token}");
    }
    assert!(text.contains("v1"));
}
