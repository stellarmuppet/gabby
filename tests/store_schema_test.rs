// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use gabby::config::GabbyPaths;
use gabby::store::{
    PersonaStore, SCHEMA_VERSION, SchemaStatus, StoreError, create_persona, files,
    inspect_persona, list_personas, open_persona, schema_status, upgrade_persona_db,
};
use rusqlite::Connection;
use tempfile::TempDir;

fn home() -> (TempDir, GabbyPaths) {
    let tmp = TempDir::new().unwrap();
    let paths = GabbyPaths::new(tmp.path().join("home"));
    paths.ensure_layout().unwrap();
    (tmp, paths)
}

fn mode_of(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn create_persona_initializes_schema_and_private_layout() {
    let (_tmp, paths) = home();
    let store = create_persona(&paths, "alice", Some("Alice"), serde_json::json!({"voice": "default"}))
        .unwrap();
    assert_eq!(store.persona_id(), "alice");
    assert_eq!(store.db_path(), paths.persona_db("alice"));
    assert_eq!(mode_of(&paths.persona_dir("alice")), 0o700);
    assert_eq!(mode_of(&paths.persona_audio_dir("alice")), 0o700);
    assert_eq!(mode_of(&store.db_path()), 0o600);

    let status = schema_status(&store.db_path()).unwrap();
    assert!(status.exists);
    assert_eq!(status.schema_version, Some(SCHEMA_VERSION));
    assert_eq!(status.required_version, SCHEMA_VERSION);
    assert!(status.up_to_date);
    assert_eq!(status.applied_migrations.len(), 1);
    assert_eq!(status.applied_migrations[0].version, 1);
    assert_eq!(status.applied_migrations[0].migration_id, "001_initial_schema");
    assert!(!status.applied_migrations[0].checksum.is_empty());

    let info = inspect_persona(&paths, "alice").unwrap();
    assert_eq!(info.persona_id, "alice");
    assert_eq!(info.display_name.as_deref(), Some("Alice"));
    assert_eq!(info.defaults, serde_json::json!({"voice": "default"}));
    assert_eq!(info.schema_version, Some(1));
    assert!(info.schema_ok);
    assert_eq!(info.session_count, 0);

    // Duplicate persona creation is explicit.
    match create_persona(&paths, "alice", None, serde_json::json!({})) {
        Err(StoreError::AlreadyExists(_)) => {}
        Ok(_) => panic!("expected AlreadyExists, got Ok"),
        Err(other) => panic!("expected AlreadyExists, got {other:?}"),
    }
    // Invalid persona id rejected.
    assert!(matches!(
        create_persona(&paths, "../escape", None, serde_json::json!({})),
        Err(StoreError::InvalidId { .. })
    ));
}

#[test]
fn multiple_personas_are_isolated() {
    let (_tmp, paths) = home();
    let alice = create_persona(&paths, "alice", None, serde_json::json!({})).unwrap();
    let bob = create_persona(&paths, "bob", Some("Bob"), serde_json::json!({})).unwrap();
    let alice_session = alice
        .create_session(gabby::store::CreateSessionRequest::new("s1", "Alice S1"))
        .unwrap();
    assert_eq!(alice_session.session_id, "s1");
    assert!(matches!(
        bob.get_session("s1"),
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(bob.list_sessions().unwrap().len(), 0);

    let personas = list_personas(&paths).unwrap();
    let ids: Vec<&str> = personas.iter().map(|p| p.persona_id.as_str()).collect();
    assert_eq!(ids, vec!["alice", "bob"]);
    assert_eq!(personas[0].session_count, 1);
    assert_eq!(personas[1].session_count, 0);
    assert_eq!(personas[1].display_name.as_deref(), Some("Bob"));
    assert_eq!(
        alice.db_path(),
        paths.home().join("personas/alice/persona.db")
    );
    assert_eq!(
        bob.db_path(),
        paths.home().join("personas/bob/persona.db")
    );
    // Separate sessions files.
    assert!(paths
        .session_history_path("alice", "s1")
        .exists());
    assert!(!paths
        .session_history_path("bob", "s1")
        .exists());
}

fn create_old_fixture(dir: &Path, conflicting_table: bool) {
    std::fs::create_dir_all(dir).unwrap();
    let db = dir.join("persona.db");
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), schema_version INTEGER NOT NULL, updated_at TEXT NOT NULL);
         CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, migration_id TEXT NOT NULL UNIQUE, checksum TEXT NOT NULL, applied_at TEXT NOT NULL, description TEXT NOT NULL);
         INSERT INTO schema_meta (id, schema_version, updated_at) VALUES (1, 0, '2026-01-01T00:00:00Z');",
    )
    .unwrap();
    if conflicting_table {
        conn.execute_batch("CREATE TABLE personas (x INTEGER);").unwrap();
    }
}

#[test]
fn older_schema_hard_fails_until_db_upgrade() {
    let (_tmp, paths) = home();
    let dir = paths.persona_dir("oldpersona");
    create_old_fixture(&dir, false);

    match PersonaStore::open_required(&dir) {
        Err(StoreError::SchemaTooOld {
            found, required, ..
        }) => {
            assert_eq!(found, 0);
            assert_eq!(required, SCHEMA_VERSION);
        }
        other => panic!("expected SchemaTooOld, got {:?}", other.err()),
    }
    // open_persona (daemon path) also refuses stale datastore.
    assert!(matches!(
        open_persona(&paths, "oldpersona"),
        Err(StoreError::SchemaTooOld { .. })
    ));
    // File must not be auto-migrated on open.
    let status = schema_status(&paths.persona_db("oldpersona")).unwrap();
    assert_eq!(status.schema_version, Some(0));
    assert!(!status.up_to_date);

    // Upgrade creates a backup and applies migration 1 transactionally.
    let report = upgrade_persona_db(&paths, "oldpersona").unwrap();
    assert_eq!(report.from_version, 0);
    assert_eq!(report.to_version, SCHEMA_VERSION);
    assert_eq!(report.applied, vec!["001_initial_schema".to_string()]);
    let backup = report.backup_path.expect("backup for existing non-empty db");
    assert!(backup.exists());
    assert_eq!(mode_of(&backup), 0o600);
    let backup_conn = Connection::open(&backup).unwrap();
    let backup_version: i64 = backup_conn
        .query_row("SELECT schema_version FROM schema_meta WHERE id = 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(backup_version, 0);

    let status = schema_status(&paths.persona_db("oldpersona")).unwrap();
    assert_eq!(status.schema_version, Some(SCHEMA_VERSION));
    assert!(status.up_to_date);

    // Store opens after upgrade.
    let store = open_persona(&paths, "oldpersona").unwrap();
    assert_eq!(store.persona_id(), "oldpersona");
    // Second upgrade is a no-op with no backup.
    let again = upgrade_persona_db(&paths, "oldpersona").unwrap();
    assert_eq!(again.from_version, SCHEMA_VERSION);
    assert!(again.applied.is_empty());
    assert!(again.backup_path.is_none());
}

#[test]
fn upgrade_failure_is_transactional_and_keeps_old_version() {
    let (_tmp, paths) = home();
    let dir = paths.persona_dir("brokenold");
    create_old_fixture(&dir, true);

    let err = upgrade_persona_db(&paths, "brokenold").unwrap_err();
    assert!(matches!(err, StoreError::Sqlite(_)), "got {err:?}");
    // Still at version 0; no partial migration record; backup was taken.
    let conn = Connection::open(paths.persona_db("brokenold")).unwrap();
    let meta_version: i64 = conn
        .query_row("SELECT schema_version FROM schema_meta WHERE id = 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(meta_version, 0);
    let migration_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
        .unwrap();
    assert_eq!(migration_rows, 0);
    drop(conn);
    let backups = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with("persona.db.bak"))
        .count();
    assert_eq!(backups, 1);

    // Removing the conflicting schema lets the retry succeed from version 0.
    let conn = Connection::open(paths.persona_db("brokenold")).unwrap();
    conn.execute_batch("DROP TABLE personas;").unwrap();
    drop(conn);
    let report = upgrade_persona_db(&paths, "brokenold").unwrap();
    assert_eq!(report.from_version, 0);
    assert_eq!(report.applied, vec!["001_initial_schema".to_string()]);
    assert!(open_persona(&paths, "brokenold").is_ok());
}

#[test]
fn newer_unknown_schema_is_rejected() {
    let (_tmp, paths) = home();
    create_persona(&paths, "future", None, serde_json::json!({})).unwrap();
    let db = paths.persona_db("future");
    {
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO schema_migrations (version, migration_id, checksum, applied_at, description)
             VALUES (99, '999_future', 'deadbeef', '2026-01-01T00:00:00Z', 'future schema')",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE schema_meta SET schema_version = 99 WHERE id = 1",
            [],
        )
        .unwrap();
    }
    match open_persona(&paths, "future") {
        Err(StoreError::SchemaTooNew {
            found, required, ..
        }) => {
            assert_eq!(found, 99);
            assert_eq!(required, SCHEMA_VERSION);
        }
        other => panic!("expected SchemaTooNew, got {:?}", other.err()),
    }
    match upgrade_persona_db(&paths, "future") {
        Err(StoreError::SchemaTooNew { found, .. }) => assert_eq!(found, 99),
        other => panic!("expected SchemaTooNew, got {other:?}"),
    }
    let status: SchemaStatus = schema_status(&db).unwrap();
    assert_eq!(status.schema_version, Some(99));
    assert!(!status.up_to_date);
}

#[test]
fn migration_checksum_mismatch_is_rejected() {
    let (_tmp, paths) = home();
    create_persona(&paths, "tampered", None, serde_json::json!({})).unwrap();
    let db = paths.persona_db("tampered");
    {
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE schema_migrations SET checksum = 'tampered' WHERE version = 1",
            [],
        )
        .unwrap();
    }
    match open_persona(&paths, "tampered") {
        Err(StoreError::SchemaChecksumMismatch { migration_id, .. }) => {
            assert_eq!(migration_id, "001_initial_schema");
        }
        other => panic!("expected SchemaChecksumMismatch, got {:?}", other.err()),
    }
    assert!(matches!(
        upgrade_persona_db(&paths, "tampered"),
        Err(StoreError::SchemaChecksumMismatch { .. })
    ));
}

#[test]
fn uninitialized_empty_database_refuses_open_and_can_upgrade() {
    let (_tmp, paths) = home();
    let dir = paths.persona_dir("empty");
    std::fs::create_dir_all(&dir).unwrap();
    // Zero-length file: treated as no schema (older than required).
    std::fs::write(dir.join("persona.db"), b"").unwrap();
    assert!(matches!(
        PersonaStore::open_required(&dir),
        Err(StoreError::SchemaTooOld { found: 0, .. })
    ));
    let report = upgrade_persona_db(&paths, "empty").unwrap();
    assert_eq!(report.from_version, 0);
    assert_eq!(report.to_version, 1);
    assert!(open_persona(&paths, "empty").is_ok());
}

#[test]
fn daemon_schema_verification_hard_fails_until_upgrade() {
    use gabby::store::{verify_home_schemas, verify_schema_for_consumer};
    let (_tmp, paths) = home();
    let dir = paths.persona_dir("stale");
    create_old_fixture(&dir, false);
    match verify_home_schemas(&paths) {
        Err(StoreError::SchemaTooOld { found, required, .. }) => {
            assert_eq!(found, 0);
            assert_eq!(required, SCHEMA_VERSION);
        }
        other => panic!("expected SchemaTooOld, got {other:?}"),
    }
    upgrade_persona_db(&paths, "stale").unwrap();
    assert_eq!(
        verify_home_schemas(&paths).unwrap(),
        vec![("stale".to_string(), SCHEMA_VERSION)]
    );
    // Unknown newer schema fails consumer verification as well.
    create_persona(&paths, "newer", None, serde_json::json!({})).unwrap();
    {
        let conn = Connection::open(paths.persona_db("newer")).unwrap();
        conn.execute(
            "INSERT INTO schema_migrations (version, migration_id, checksum, applied_at, description)
             VALUES (99, '999_future', 'deadbeef', '2026-01-01T00:00:00Z', 'future')",
            [],
        )
        .unwrap();
        conn.execute("UPDATE schema_meta SET schema_version = 99 WHERE id = 1", [])
            .unwrap();
    }
    assert!(matches!(
        verify_schema_for_consumer(&paths.persona_db("newer")),
        Err(StoreError::SchemaTooNew { found: 99, .. })
    ));
    assert!(matches!(
        verify_home_schemas(&paths),
        Err(StoreError::SchemaTooNew { found: 99, .. })
    ));
}

#[test]
fn history_and_log_schema_validation() {
    use gabby::protocol::records::{HistoryRecord, RecordError, SessionEvent};

    let turn = HistoryRecord::turn(
        "t1",
        "hello",
        None,
        gabby::protocol::records::AssistantHistory::Speak {
            text: "hi".to_string(),
            close_audio: false,
        },
        Default::default(),
    );
    let bytes = files::encode_history(&[turn.clone()]).unwrap();
    let text = String::from_utf8(bytes.clone()).unwrap();
    assert!(text.contains("\"v\":1"));
    assert!(text.contains("\"type\":\"turn\""));
    assert!(text.contains("\"kind\":\"speak\""));
    let parsed = files::parse_history_bytes(&bytes, "test").unwrap();
    assert_eq!(parsed, vec![turn]);

    let mut value = serde_json::to_value(HistoryRecord::barge_in(
        "hi",
        Some("u1".to_string()),
        Default::default(),
    ))
    .unwrap();
    assert_eq!(value["type"], "barge_in");
    value["v"] = serde_json::json!(2);
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("bad-version.jsonl");
    std::fs::write(&path, format!("{}\n", value)).unwrap();
    match files::read_history_file(&path) {
        Err(StoreError::Record(RecordError::UnsupportedVersion { found: 2, expected: 1 })) => {}
        other => panic!("expected UnsupportedVersion, got {other:?}"),
    }

    let event = SessionEvent::new("s1", 1, "session.created", serde_json::json!({"x": 1}));
    let event_bytes = files::encode_session_event(&event).unwrap();
    let event_text = String::from_utf8(event_bytes).unwrap();
    assert!(event_text.contains("\"type\":\"session.created\""));
    event.validate().unwrap();
    let mut bad = event.clone();
    bad.rev = 0;
    assert!(bad.validate().is_err());
    let mut bad_version = event;
    bad_version.v = 9;
    assert!(bad_version.validate().is_err());

    // Missing file history is a corruption/IO error, not silently empty.
    let missing = std::path::PathBuf::from("/nonexistent/gabby/history.jsonl");
    assert!(files::read_history_file(&missing).is_err());
}


