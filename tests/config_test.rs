// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

use std::os::unix::fs::PermissionsExt;

use gabby::config::home::{ensure_private_dir, write_private_atomic};
use gabby::config::{
    ConfigError, ContextConfig, GabbyConfig, GabbyPaths, HomeError, ModelAlias,
    resolve_home_with, validate_persona_id, validate_session_id,
};
use tempfile::TempDir;

const EXAMPLE_CONFIG: &str = include_str!("../config.example.toml");

fn mode_of(path: &std::path::Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn home_resolution_precedence() {
    let explicit = resolve_home_with(
        Some(std::path::Path::new("/explicit/home")),
        Some("/env/gabby"),
        Some("/home/user"),
    )
    .unwrap();
    assert_eq!(explicit, std::path::PathBuf::from("/explicit/home"));

    let env_home = resolve_home_with(None, Some("/env/gabby"), Some("/home/user")).unwrap();
    assert_eq!(env_home, std::path::PathBuf::from("/env/gabby"));

    let fallback = resolve_home_with(None, None, Some("/home/user")).unwrap();
    assert_eq!(fallback, std::path::PathBuf::from("/home/user/.gabby"));

    let empty_env = resolve_home_with(None, Some(""), Some("/home/user")).unwrap();
    assert_eq!(empty_env, std::path::PathBuf::from("/home/user/.gabby"));

    match resolve_home_with(None, None, None) {
        Err(HomeError::HomeNotSet) => {}
        other => panic!("expected HomeNotSet, got {other:?}"),
    }
}

#[test]
fn ensure_layout_creates_private_dirs_and_is_idempotent() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("gabby-home");
    let paths = GabbyPaths::new(&home);
    paths.ensure_layout().unwrap();
    paths.ensure_layout().unwrap();

    for dir in [
        paths.home().to_path_buf(),
        paths.logs_dir(),
        paths.run_dir(),
        paths.personas_dir(),
    ] {
        assert!(dir.is_dir(), "{} should exist", dir.display());
        assert_eq!(mode_of(&dir), 0o700, "{} mode", dir.display());
    }
    assert_eq!(paths.daemon_log(), home.join("logs/gabbyd.jsonl"));
    assert_eq!(paths.socket_path(), home.join("run/gabbyd.sock"));
    assert_eq!(paths.pid_file(), home.join("run/gabbyd.pid"));

    paths.ensure_persona_dirs("alice").unwrap();
    assert_eq!(mode_of(&paths.persona_dir("alice")), 0o700);
    assert_eq!(mode_of(&paths.persona_artifacts_dir("alice")), 0o700);
    assert_eq!(mode_of(&paths.persona_audio_dir("alice")), 0o700);
    assert_eq!(mode_of(&paths.persona_sessions_dir("alice")), 0o700);
    assert_eq!(
        paths.persona_db("alice"),
        home.join("personas/alice/persona.db")
    );

    paths.ensure_session_dirs("alice", "s1").unwrap();
    assert_eq!(mode_of(&paths.session_dir("alice", "s1")), 0o700);
    assert_eq!(mode_of(&paths.session_snapshots_dir("alice", "s1")), 0o700);
    assert_eq!(mode_of(&paths.session_archive_dir("alice", "s1")), 0o700);
    assert_eq!(
        paths.session_snapshot_path("alice", "s1", 7),
        home.join("personas/alice/sessions/s1/history-snapshots/7.jsonl")
    );
    assert_eq!(
        paths.session_archive_path("alice", "s1", 7),
        home.join("personas/alice/sessions/s1/history-archive/7.jsonl")
    );
    assert_eq!(
        paths.session_system_path("alice", "s1"),
        home.join("personas/alice/sessions/s1/system.txt")
    );
    assert_eq!(
        paths.session_turn_suffix_path("alice", "s1"),
        home.join("personas/alice/sessions/s1/turn_suffix.txt")
    );
}

#[test]
fn id_validation_rejects_unsafe_ids() {
    for ok in ["alice", "a-b_c1", "A1"] {
        validate_persona_id(ok).unwrap();
        validate_session_id(ok).unwrap();
    }
    for bad in ["", "../x", "a/b", ".hidden", "-bad", "has space", "ümlaut"] {
        assert!(validate_persona_id(bad).is_err(), "{bad:?} should reject");
        assert!(validate_session_id(bad).is_err(), "{bad:?} should reject");
    }
    let long = "a".repeat(65);
    assert!(validate_persona_id(&long).is_err());
    let max = "a".repeat(64);
    validate_persona_id(&max).unwrap();
}

#[test]
fn layout_rejects_file_where_directory_expected() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("file-home");
    std::fs::write(&home, b"not a dir").unwrap();
    let paths = GabbyPaths::new(&home);
    assert!(matches!(paths.ensure_layout(), Err(HomeError::Io { .. })));

    let other = tmp.path().join("ok-home");
    let paths = GabbyPaths::new(&other);
    paths.ensure_layout().unwrap();
    std::fs::remove_dir(paths.run_dir()).unwrap();
    std::fs::write(paths.run_dir(), b"file").unwrap();
    assert!(matches!(paths.ensure_layout(), Err(HomeError::Io { .. })));
}

#[test]
fn ensure_private_dir_tightens_existing_permissions() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("loose");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    ensure_private_dir(&dir).unwrap();
    assert_eq!(mode_of(&dir), 0o700);
}

#[test]
fn atomic_private_write_creates_and_replaces() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("nested/state.txt");
    write_private_atomic(&path, b"first").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"first");
    assert_eq!(mode_of(&path), 0o600);
    assert_eq!(mode_of(path.parent().unwrap()), 0o700);
    write_private_atomic(&path, b"second").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"second");
    assert_eq!(mode_of(&path), 0o600);
    // No temp files left behind.
    let leftovers: Vec<_> = std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| name != "state.txt")
        .collect();
    assert!(leftovers.is_empty(), "leftovers: {leftovers:?}");
}

#[test]
fn defaults_match_design() {
    assert_eq!(gabby::config::DEFAULT_HOME_DIR_NAME, ".gabby");
    assert_eq!(gabby::config::DEFAULT_HTTP_LISTEN, "127.0.0.1:8090");
    assert_eq!(gabby::config::DEFAULT_SYSTEMD_UNIT, "gabbyd.service");
    assert_eq!(gabby::config::DEFAULT_LOOM_ENDPOINT, "http://127.0.0.1:8080");

    let config = GabbyConfig::default();
    assert_eq!(config.server.http_listen, "127.0.0.1:8090");
    assert_eq!(config.loom.endpoint, "http://127.0.0.1:8080");
    assert_eq!(config.context.max_tokens, 262_144);
    assert_eq!(config.context.soft_threshold_tokens(), 209_715);
    assert_eq!(config.context.hard_threshold_tokens(), 235_929);
    assert_eq!(config.context.output_headroom_tokens, 32_768);
    assert!(config.aliases.is_empty());
    config.validate().unwrap();
    assert!(matches!(
        config.validate_daemon(),
        Err(ConfigError::MissingAliases(_))
    ));
}

#[test]
fn example_config_loads_and_validates() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let paths = GabbyPaths::new(&home);
    paths.ensure_layout().unwrap();
    std::fs::write(paths.config_file(), EXAMPLE_CONFIG).unwrap();

    let loaded = GabbyConfig::load(None, &paths.config_file()).unwrap();
    assert!(loaded.file_found);
    assert_eq!(loaded.path.as_deref(), Some(paths.config_file().as_path()));
    let config = &loaded.config;
    config.validate_daemon().unwrap();

    for required in gabby::config::REQUIRED_ALIASES {
        let alias = config.alias(required).unwrap_or_else(|| panic!("missing {required}"));
        assert!(!alias.deployment.is_empty());
        assert!(!alias.preset.is_empty());
        assert_eq!(alias.endpoint(&config.loom.endpoint), config.loom.endpoint);
    }
    assert_eq!(config.context.soft_threshold_tokens(), 209_715);
    assert_eq!(config.context.hard_threshold_tokens(), 235_929);
}

#[test]
fn missing_config_uses_defaults_and_missing_explicit_errors() {
    let tmp = TempDir::new().unwrap();
    let paths = GabbyPaths::new(tmp.path().join("home"));
    let loaded = GabbyConfig::load(None, &paths.config_file()).unwrap();
    assert!(!loaded.file_found);
    assert_eq!(loaded.config, GabbyConfig::default());

    let missing = tmp.path().join("nope.toml");
    match GabbyConfig::load(Some(&missing), &paths.config_file()) {
        Err(ConfigError::NotFound(path)) => assert_eq!(path, missing),
        other => panic!("expected NotFound, got {other:?}"),
    }
}

#[test]
fn config_parse_errors_are_explicit() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("bad.toml");
    std::fs::write(&path, "not = [valid toml\n").unwrap();
    match GabbyConfig::load(Some(&path), &path) {
        Err(ConfigError::Parse { path: p, .. }) => assert_eq!(p, path),
        other => panic!("expected Parse, got {other:?}"),
    }

    std::fs::write(&path, "[server]\nunknown_knob = 1\n").unwrap();
    assert!(matches!(
        GabbyConfig::load(Some(&path), &path),
        Err(ConfigError::Parse { .. })
    ));
}

#[test]
fn validation_rejects_bad_values() {
    let mut config = GabbyConfig::default();
    config.server.http_listen = "not-a-socket".to_string();
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.loom.endpoint = "ftp://localhost:8080".to_string();
    assert!(config.validate().is_err());
    config.loom.endpoint = "http://127.0.0.1:8080 bad".to_string();
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.context = ContextConfig {
        max_tokens: 0,
        soft_ratio: 0.8,
        hard_ratio: 0.9,
        output_headroom_tokens: 32768,
    };
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.context.output_headroom_tokens = config.context.max_tokens + 1;
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.context.soft_ratio = 0.95;
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.context.hard_ratio = 1.1;
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.aliases.insert(
        "chat".to_string(),
        ModelAlias {
            deployment: " ".to_string(),
            preset: "p".to_string(),
            endpoint: None,
            attributes: Default::default(),
        },
    );
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.aliases.insert(
        "chat".to_string(),
        ModelAlias {
            deployment: "d".to_string(),
            preset: "".to_string(),
            endpoint: None,
            attributes: Default::default(),
        },
    );
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.aliases.insert(
        "BadAlias".to_string(),
        ModelAlias {
            deployment: "d".to_string(),
            preset: "p".to_string(),
            endpoint: None,
            attributes: Default::default(),
        },
    );
    assert!(config.validate().is_err());

    let mut config = GabbyConfig::default();
    config.aliases.insert(
        "chat".to_string(),
        ModelAlias {
            deployment: "d".to_string(),
            preset: "p".to_string(),
            endpoint: Some("nope".to_string()),
            attributes: Default::default(),
        },
    );
    assert!(config.validate().is_err());
}

#[test]
fn daemon_validation_requires_all_required_aliases() {
    let mut config = GabbyConfig::default();
    config.aliases.insert(
        "chat".to_string(),
        ModelAlias {
            deployment: "test-chat-deployment".to_string(),
            preset: "test-preset".to_string(),
            endpoint: None,
            attributes: Default::default(),
        },
    );
    match config.validate_daemon() {
        Err(ConfigError::MissingAliases(missing)) => {
            assert!(missing.contains("quick-asr"));
            assert!(missing.contains("quality-asr"));
            assert!(missing.contains("tts"));
            assert!(!missing.contains("chat"));
        }
        other => panic!("expected MissingAliases, got {other:?}"),
    }

    for name in ["quick-asr", "quality-asr", "tts"] {
        config.aliases.insert(
            name.to_string(),
            ModelAlias {
                deployment: format!("test-{name}-deployment"),
                preset: "test-preset".to_string(),
                endpoint: Some("http://127.0.0.1:18080".to_string()),
                attributes: Default::default(),
            },
        );
    }
    config.validate_daemon().unwrap();
    let chat = config.required_alias("chat").unwrap();
    assert_eq!(chat.endpoint(&config.loom.endpoint), config.loom.endpoint);
    let tts = config.required_alias("tts").unwrap();
    assert_eq!(tts.endpoint(&config.loom.endpoint), "http://127.0.0.1:18080");
    assert!(matches!(
        config.required_alias("missing"),
        Err(ConfigError::MissingAliases(_))
    ));
}

#[test]
fn model_alias_attributes_roundtrip_from_toml() {
    let toml_text = r#"
[aliases.chat]
deployment = "test-deploy"
preset = "test-preset"
endpoint = "http://127.0.0.1:19999"
attributes = { max_sessions = 8, note = "x" }
"#;
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("config.toml");
    std::fs::write(&path, toml_text).unwrap();
    let loaded = GabbyConfig::load(Some(&path), &path).unwrap();
    loaded.config.validate().unwrap();
    let chat = loaded.config.alias("chat").unwrap();
    assert_eq!(chat.deployment, "test-deploy");
    assert_eq!(chat.preset, "test-preset");
    assert_eq!(chat.endpoint.as_deref(), Some("http://127.0.0.1:19999"));
    assert_eq!(chat.attributes.get("max_sessions").unwrap(), &serde_json::json!(8));
}
