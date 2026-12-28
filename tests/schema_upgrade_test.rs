// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::path::{Path, PathBuf};
use std::process::Command;

use gabby::config::GabbyPaths;
use gabby::store::{
    CreateSessionRequest, TurnOrigin, TurnStatus, create_persona, open_persona,
    open_persona_readonly, schema_status,
};
use rusqlite::Connection;
use serde_json::Value;
use tempfile::TempDir;

fn bin_path(name: &str) -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    let mut candidates = Vec::new();
    // bazel-bin/tests/schema_upgrade_test -> bazel-bin/bin/<name>
    let mut dir = exe.parent();
    while let Some(d) = dir {
        candidates.push(d.join("bin").join(name));
        candidates.push(d.join("_main").join("bin").join(name));
        dir = d.parent();
    }
    if let Ok(srcdir) = std::env::var("TEST_SRCDIR") {
        for root in srcdir.split(':') {
            candidates.push(PathBuf::from(root).join("_main").join("bin").join(name));
            candidates.push(PathBuf::from(root).join("bin").join(name));
        }
    }
    if let Ok(rundir) = std::env::var("RUNFILES_DIR") {
        candidates.push(PathBuf::from(rundir).join("_main").join("bin").join(name));
    }
    for candidate in &candidates {
        if candidate.is_file() {
            return candidate.clone();
        }
    }
    panic!("built binary {name} not found in runfiles; candidates: {candidates:?}");
}

fn old_fixture(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    let conn = Connection::open(dir.join("persona.db")).unwrap();
    conn.execute_batch(
        "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), schema_version INTEGER NOT NULL, updated_at TEXT NOT NULL);
         CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, migration_id TEXT NOT NULL UNIQUE, checksum TEXT NOT NULL, applied_at TEXT NOT NULL, description TEXT NOT NULL);
         INSERT INTO schema_meta (id, schema_version, updated_at) VALUES (1, 0, '2026-01-01T00:00:00Z');",
    )
    .unwrap();
}

fn newer_fixture(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    let conn = Connection::open(dir.join("persona.db")).unwrap();
    conn.execute_batch(
        "CREATE TABLE schema_meta (id INTEGER PRIMARY KEY CHECK (id = 1), schema_version INTEGER NOT NULL, updated_at TEXT NOT NULL);
         CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, migration_id TEXT NOT NULL UNIQUE, checksum TEXT NOT NULL, applied_at TEXT NOT NULL, description TEXT NOT NULL);
         INSERT INTO schema_meta (id, schema_version, updated_at) VALUES (1, 99, '2026-01-01T00:00:00Z');
         INSERT INTO schema_migrations (version, migration_id, checksum, applied_at, description)
         VALUES (99, '999_future', 'deadbeef', '2026-01-01T00:00:00Z', 'future schema');",
    )
    .unwrap();
}

fn run_gabbyd(home: &Path, check: bool) -> std::process::Output {
    let mut cmd = Command::new(bin_path("gabbyd"));
    cmd.arg("--home").arg(home);
    if check {
        cmd.arg("--check");
    }
    cmd.arg("--json");
    cmd.output().expect("run gabbyd")
}

fn run_gabby(home: &Path, args: &[&str]) -> std::process::Output {
    let mut cmd = Command::new(bin_path("gabby"));
    cmd.arg("--home").arg(home).arg("--json");
    for arg in args {
        cmd.arg(arg);
    }
    cmd.output().expect("run gabby")
}

#[test]
fn gabbyd_check_hard_fails_stale_and_newer_schemas_and_upgrade_succeeds() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let paths = GabbyPaths::new(home.clone());
    paths.ensure_layout().unwrap();
    std::fs::write(paths.config_file(), include_str!("../config.example.toml")).unwrap();
    old_fixture(&paths.persona_dir("legacy"));
    newer_fixture(&paths.persona_dir("future"));

    // Daemon --check refuses both stale/uninitialized and unknown-newer.
    let out = run_gabbyd(&home, true);
    assert_eq!(out.status.code(), Some(2), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["ok"], false);
    let err_text = report["error"].as_str().unwrap();
    assert!(
        err_text.contains("older than required") || err_text.contains("newer"),
        "unexpected schema refusal: {err_text}"
    );
    let log_text = std::fs::read_to_string(paths.daemon_log()).unwrap();
    assert!(log_text.contains("daemon.schema_invalid"));
    // No silent auto-upgrade happened.
    assert_eq!(schema_status(&paths.persona_db("legacy")).unwrap().schema_version, Some(0));

    // Upgrade on stale fixture applies migration 1 transactionally with backup.
    let out = run_gabby(&home, &["db", "upgrade", "--persona", "legacy"]);
    assert!(out.status.success(), "stdout: {}\nstderr: {}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    let reports: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(reports[0]["from_version"], 0);
    assert_eq!(reports[0]["to_version"], 1);
    assert_eq!(reports[0]["applied"][0], "001_initial_schema");
    assert!(reports[0]["backup_path"].is_string());
    let status = schema_status(&paths.persona_db("legacy")).unwrap();
    assert_eq!(status.schema_version, Some(1));
    assert!(status.up_to_date);

    // Unknown-newer fixture: upgrade refuses and preserves v99.
    let out = run_gabby(&home, &["db", "upgrade", "--persona", "future"]);
    assert!(!out.status.success());
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("newer"), "stderr: {stderr}");
    assert_eq!(schema_status(&paths.persona_db("future")).unwrap().schema_version, Some(99));
    let conn = Connection::open(paths.persona_db("future")).unwrap();
    let migrations: i64 = conn
        .query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
        .unwrap();
    assert_eq!(migrations, 1);

    // Daemon --check still hard-fails because future/v99 remains.
    let out = run_gabbyd(&home, true);
    assert_eq!(out.status.code(), Some(2));
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(report["error"].as_str().unwrap().contains("newer"));

    // Removing/upgrading the future fixture lets --check pass with legacy upgraded.
    std::fs::remove_dir_all(paths.persona_dir("future")).unwrap();
    let out = run_gabbyd(&home, true);
    assert_eq!(out.status.code(), Some(0), "stdout: {}\nstderr: {}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["ok"], true);
    assert_eq!(report["datastores"][0], "legacy");
    // Re-running upgrade is an idempotent no-op with no backup.
    let out = run_gabby(&home, &["db", "upgrade", "--persona", "legacy"]);
    assert!(out.status.success());
    let reports: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(reports[0]["applied"].as_array().unwrap().len(), 0);
    assert!(reports[0]["backup_path"].is_null());
}

#[test]
fn readonly_inspection_does_not_recover_active_daemon_state() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let paths = GabbyPaths::new(home);
    paths.ensure_layout().unwrap();
    let store = create_persona(&paths, "alice", Some("Alice"), serde_json::json!({})).unwrap();
    store.create_session(CreateSessionRequest::new("s1", "S1")).unwrap();
    store
        .start_turn("s1", "turn-active", TurnOrigin::Utterance, None, Default::default())
        .unwrap();

    // Read-only inspection (CLI show/watch/queue) must not mutate running turn.
    let readonly = open_persona_readonly(&paths, "alice").unwrap();
    assert_eq!(
        readonly.get_turn_record("turn-active").unwrap().status,
        TurnStatus::Running
    );
    let out = run_gabby(&paths.home(), &["session", "show", "alice", "s1"]);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let out = run_gabby(&paths.home(), &["watch", "--persona", "alice", "--session", "s1", "--once"]);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let readonly = open_persona_readonly(&paths, "alice").unwrap();
    assert_eq!(
        readonly.get_turn_record("turn-active").unwrap().status,
        TurnStatus::Running
    );

    // Daemon-style open runs recovery for incomplete work explicitly.
    let store = open_persona(&paths, "alice").unwrap();
    assert_eq!(
        store.get_turn_record("turn-active").unwrap().status,
        TurnStatus::Interrupted
    );
    assert_eq!(store.recovery_report().interrupted_turns, vec!["turn-active".to_string()]);
}

#[test]
fn cli_status_log_queue_compaction_diagnostics_json() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let paths = GabbyPaths::new(home.clone());
    paths.ensure_layout().unwrap();
    std::fs::write(paths.config_file(), include_str!("../config.example.toml")).unwrap();
    let store = create_persona(&paths, "alice", Some("Alice"), serde_json::json!({})).unwrap();
    store.create_session(CreateSessionRequest::new("s1", "S1")).unwrap();
    store
        .append_session_event("s1", "turn.started", serde_json::json!({"turn_id": "t1"}))
        .unwrap();
    std::fs::write(paths.daemon_log(), "{\"time\":\"t\",\"level\":\"INFO\",\"event\":\"daemon.started\"}\n").unwrap();

    let out = run_gabby(&home, &["status"]);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["schema_ok"], true);
    assert_eq!(status["personas"].as_array().unwrap().len(), 1);
    assert_eq!(status["aliases"].as_object().unwrap().len(), 4);

    let out = run_gabby(&home, &["log", "--daemon", "--limit", "5"]);
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("daemon.started"));
    let out = run_gabby(&home, &["log", "--persona", "alice", "--session", "s1", "--limit", "5"]);
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("turn.started"));

    let out = run_gabby(&home, &["queue", "alice", "s1"]);
    assert!(out.status.success());
    let queue: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(queue["session_id"], "s1");
    assert!(queue["counts"].is_object());

    let out = run_gabby(&home, &["compaction", "alice", "s1"]);
    assert!(out.status.success());
    let compaction: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(compaction["session_id"], "s1");
    assert_eq!(compaction["counts"]["committed"], 0);
}
