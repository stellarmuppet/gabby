// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use gabby::config::{
    CorrelationIds, JsonlLogger, LogError, LogLevel, LogRecord, LOG_SCHEMA_VERSION, now_rfc3339,
    read_records,
};
use tempfile::TempDir;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

fn mode_of(path: &std::path::Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn logger_creates_private_file_and_writes_structured_record() {
    let tmp = TempDir::new().unwrap();
    let log_path = tmp.path().join("logs/gabbyd.jsonl");
    let logger = JsonlLogger::open(&log_path).unwrap();
    assert_eq!(mode_of(&log_path), 0o600);
    assert_eq!(mode_of(&log_path.parent().unwrap()), 0o700);
    assert_eq!(logger.path(), log_path.as_path());

    let ids = CorrelationIds {
        persona_id: Some("p1".to_string()),
        session_id: Some("s1".to_string()),
        turn_id: Some("t1".to_string()),
        utterance_id: Some("u1".to_string()),
        request_id: Some("r1".to_string()),
    };
    let record = LogRecord::new(LogLevel::Info, "gabbyd", "daemon.check")
        .with_ids(ids.clone())
        .with_field("http_listen", "127.0.0.1:8090")
        .with_field("nested", serde_json::json!({"a": [1, 2, 3]}));
    logger.log(&record).unwrap();

    let records = read_records(&log_path).unwrap();
    assert_eq!(records.len(), 1);
    let got = &records[0];
    assert_eq!(got.v, LOG_SCHEMA_VERSION);
    assert_eq!(got.level, LogLevel::Info);
    assert_eq!(got.component, "gabbyd");
    assert_eq!(got.event, "daemon.check");
    assert_eq!(got.ids, ids);
    assert_eq!(got.fields["http_listen"], serde_json::json!("127.0.0.1:8090"));
    assert_eq!(
        got.fields["nested"],
        serde_json::json!({"a": [1, 2, 3]})
    );
    OffsetDateTime::parse(&got.ts, &Rfc3339).expect("timestamp must be RFC3339");

    let raw = std::fs::read_to_string(&log_path).unwrap();
    assert_eq!(raw.lines().count(), 1);
    let value: serde_json::Value = serde_json::from_str(raw.trim()).unwrap();
    assert_eq!(value["v"], 1);
    assert_eq!(value["level"], "info");
    assert_eq!(value["persona_id"], "p1");
    assert_eq!(value["session_id"], "s1");
    assert_eq!(value["request_id"], "r1");
    assert_eq!(value["fields"]["http_listen"], "127.0.0.1:8090");
}

#[test]
fn optional_ids_and_fields_are_cleanly_serialized() {
    let record = LogRecord::new(LogLevel::Warn, "gabbyd", "some.event");
    let value = serde_json::to_value(&record).unwrap();
    assert_eq!(value["v"], 1);
    assert_eq!(value["level"], "warn");
    assert!(value.get("persona_id").is_none());
    assert!(value.get("session_id").is_none());
    assert!(value.get("turn_id").is_none());
    assert!(value.get("utterance_id").is_none());
    assert!(value.get("request_id").is_none());
    assert_eq!(value["fields"], serde_json::json!({}));
    let roundtrip: LogRecord = serde_json::from_value(value).unwrap();
    assert_eq!(roundtrip, record);
}

#[test]
fn builder_helpers_set_ids_and_fields() {
    let record = LogRecord::new(LogLevel::Debug, "session", "turn.step")
        .with_persona("p")
        .with_session("s")
        .with_turn("t")
        .with_utterance("u")
        .with_request("r")
        .with_field("from", "idle")
        .with_field("to", "turn");
    assert_eq!(record.ids.persona_id.as_deref(), Some("p"));
    assert_eq!(record.ids.session_id.as_deref(), Some("s"));
    assert_eq!(record.ids.turn_id.as_deref(), Some("t"));
    assert_eq!(record.ids.utterance_id.as_deref(), Some("u"));
    assert_eq!(record.ids.request_id.as_deref(), Some("r"));
    assert_eq!(record.fields["from"], serde_json::json!("idle"));
    assert_eq!(record.fields["to"], serde_json::json!("turn"));
}

#[test]
fn reopen_appends_without_truncation() {
    let tmp = TempDir::new().unwrap();
    let log_path = tmp.path().join("gabbyd.jsonl");
    {
        let logger = JsonlLogger::open(&log_path).unwrap();
        logger
            .log(&LogRecord::new(LogLevel::Info, "gabbyd", "first"))
            .unwrap();
    }
    {
        let logger = JsonlLogger::open(&log_path).unwrap();
        logger
            .log(&LogRecord::new(LogLevel::Error, "gabbyd", "second"))
            .unwrap();
    }
    let records = read_records(&log_path).unwrap();
    let events: Vec<&str> = records.iter().map(|r| r.event.as_str()).collect();
    assert_eq!(events, vec!["first", "second"]);
    assert_eq!(records[1].level, LogLevel::Error);
}

#[test]
fn concurrent_logging_produces_complete_lines() {
    let tmp = TempDir::new().unwrap();
    let log_path = tmp.path().join("gabbyd.jsonl");
    let logger = Arc::new(JsonlLogger::open(&log_path).unwrap());
    let counter = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for thread in 0..8 {
        let logger = Arc::clone(&logger);
        let counter = Arc::clone(&counter);
        handles.push(std::thread::spawn(move || {
            for i in 0..50 {
                let n = counter.fetch_add(1, Ordering::SeqCst);
                let record = LogRecord::new(LogLevel::Info, "worker", "concurrent")
                    .with_request(format!("req-{thread}-{i}-{n}"))
                    .with_field("thread", thread)
                    .with_field("i", i);
                logger.log(&record).unwrap();
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    let records = read_records(&log_path).unwrap();
    assert_eq!(records.len(), 400);
    let mut ids: Vec<&str> = records
        .iter()
        .map(|r| r.ids.request_id.as_deref().unwrap())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 400);
    let raw = std::fs::read_to_string(&log_path).unwrap();
    assert_eq!(raw.lines().count(), 400);
    for line in raw.lines() {
        let _: serde_json::Value = serde_json::from_str(line).unwrap();
    }
}

#[test]
fn read_records_reports_bad_line_number() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("bad.jsonl");
    std::fs::write(
        &path,
        "{\"v\":1,\"ts\":\"2026-01-01T00:00:00Z\",\"level\":\"info\",\"component\":\"c\",\"event\":\"e\",\"fields\":{}}\nnot json\n",
    )
    .unwrap();
    match read_records(&path) {
        Err(LogError::Parse { line, .. }) => assert_eq!(line, 2),
        other => panic!("expected Parse error, got {other:?}"),
    }
    // Blank lines are tolerated (trailing newline / empty file).
    std::fs::write(&path, "\n").unwrap();
    assert!(read_records(&path).unwrap().is_empty());
}

#[test]
fn open_fails_on_directory_path() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("logs");
    std::fs::create_dir(&dir).unwrap();
    assert!(matches!(JsonlLogger::open(&dir), Err(LogError::Io { .. })));
}

#[test]
fn now_rfc3339_is_parseable() {
    OffsetDateTime::parse(&now_rfc3339(), &Rfc3339).unwrap();
}
