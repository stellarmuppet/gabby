// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby admin and inspection CLI (`gabby`).
//!
//! M0: `--version`, `status` (home/config/daemon skeleton inspection, human
//! and `--json` output). M1 adds `db upgrade/status`, `persona
//! create/list/show`, and `session create/list/show/fork/bootstrap`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use clap::{Parser, Subcommand};
use serde::Serialize;
use serde_json::{Map, Value};

use gabby::config::{GabbyConfig, GabbyPaths, ModelAlias, resolve_home_from_env};
use gabby::loom::{LoomBackend, LoomHttpClient};
use gabby::protocol::records::{HistoryRecord, SessionEvent};
use gabby::store::{
    BootstrapSeed, BootstrapSessionRequest, ContextRevision, CreateSessionRequest,
    ForkSessionRequest, NullCheckpointHook, SessionKind, SessionQueueEntry, SessionRecord,
    SurfaceRecord, TurnRecord, UpgradeReport, create_persona, inspect_persona, list_personas,
    open_persona, schema_status, upgrade_persona_db,
};

const EXIT_OK: i32 = 0;
const EXIT_ERROR: i32 = 1;
const EXIT_USAGE: i32 = 2;

struct CliFailure {
    code: i32,
    message: String,
}

impl CliFailure {
    fn usage(message: impl Into<String>) -> Self {
        Self {
            code: EXIT_USAGE,
            message: message.into(),
        }
    }

    fn runtime(message: impl Into<String>) -> Self {
        Self {
            code: EXIT_ERROR,
            message: message.into(),
        }
    }
}

impl From<gabby::store::StoreError> for CliFailure {
    fn from(err: gabby::store::StoreError) -> Self {
        CliFailure::runtime(err.to_string())
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "gabby",
    version = gabby::VERSION,
    about = "Gabby admin and inspection CLI"
)]
struct Cli {
    /// Gabby home directory (defaults to $GABBY_HOME or ~/.gabby)
    #[arg(long, global = true, value_name = "DIR")]
    home: Option<PathBuf>,
    /// Config file (defaults to $GABBY_HOME/config.toml)
    #[arg(long, global = true, value_name = "FILE")]
    config: Option<PathBuf>,
    /// Print machine-readable JSON to stdout
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Show daemon/home/config status (M0 skeleton)
    Status,
    /// Check Loom health/readiness for all configured model aliases
    Health,
    /// Database schema maintenance
    Db {
        #[command(subcommand)]
        command: DbCommands,
    },
    /// Persona administration (M1)
    Persona {
        #[command(subcommand)]
        command: PersonaCommands,
    },
    /// Session administration (M1)
    Session {
        #[command(subcommand)]
        command: SessionCommands,
    },
}

#[derive(Debug, Subcommand)]
enum DbCommands {
    /// Apply ordered schema migrations (with backup + transactional apply)
    Upgrade {
        /// Limit to one persona id (default: all personas in $GABBY_HOME)
        #[arg(long)]
        persona: Option<String>,
    },
    /// Show in-database schema versions
    Status {
        #[arg(long)]
        persona: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum PersonaCommands {
    /// Create a persona directory + initialized persona.db
    Create {
        persona_id: String,
        #[arg(long)]
        display_name: Option<String>,
    },
    /// List personas
    List,
    /// Show persona metadata and schema status
    Show { persona_id: String },
}

#[derive(Debug, Subcommand)]
enum SessionCommands {
    /// Create an empty chat/controller session
    Create {
        persona_id: String,
        session_id: String,
        #[arg(long)]
        display_name: Option<String>,
        #[arg(long, default_value = "chat")]
        kind: String,
        #[arg(long)]
        owned_chat: Option<String>,
        #[arg(long)]
        system_file: Option<PathBuf>,
        #[arg(long)]
        turn_suffix_file: Option<PathBuf>,
    },
    /// List sessions in a persona
    List { persona_id: String },
    /// Show session record, history, queue, context revisions, turns, log
    Show {
        persona_id: String,
        session_id: String,
    },
    /// Fork a session from any context revision
    Fork {
        persona_id: String,
        source_session_id: String,
        new_session_id: String,
        #[arg(long)]
        display_name: Option<String>,
        #[arg(long)]
        context_rev: Option<u64>,
        #[arg(long)]
        system_file: Option<PathBuf>,
        #[arg(long)]
        turn_suffix_file: Option<PathBuf>,
    },
    /// Bootstrap a session from a context blob/summary seed file
    Bootstrap {
        persona_id: String,
        new_session_id: String,
        #[arg(long)]
        display_name: Option<String>,
        #[arg(long)]
        seed_file: PathBuf,
        #[arg(long, default_value = "context_blob")]
        seed_kind: String,
        #[arg(long, default_value = "chat")]
        kind: String,
        #[arg(long)]
        owned_chat: Option<String>,
        #[arg(long)]
        system_file: Option<PathBuf>,
        #[arg(long)]
        turn_suffix_file: Option<PathBuf>,
    },
}

#[derive(Debug, Serialize)]
struct DaemonStatus {
    running: bool,
    pid: Option<u32>,
}

#[derive(Debug, Serialize)]
struct PathSummary {
    config_file: PathBuf,
    daemon_log: PathBuf,
    socket_path: PathBuf,
    pid_file: PathBuf,
    personas_dir: PathBuf,
}

#[derive(Debug, Serialize)]
struct StatusReport {
    version: &'static str,
    home: PathBuf,
    config_path: Option<PathBuf>,
    config_found: bool,
    config_valid: bool,
    config_error: Option<String>,
    daemon_config_valid: bool,
    daemon_config_error: Option<String>,
    daemon: DaemonStatus,
    http_listen: String,
    loom_endpoint: String,
    aliases: BTreeMap<String, ModelAlias>,
    paths: PathSummary,
}

#[derive(Debug, Serialize)]
struct SessionShow {
    persona_id: String,
    session: SessionRecord,
    history: Vec<HistoryRecord>,
    queue: Vec<SessionQueueEntry>,
    context_revisions: Vec<ContextRevision>,
    turn_records: Vec<TurnRecord>,
    surfaces: Vec<SurfaceRecord>,
    events: Vec<SessionEvent>,
}

fn main() {
    let cli = Cli::parse();
    match dispatch(&cli) {
        Ok(()) => std::process::exit(EXIT_OK),
        Err(err) => {
            eprintln!("gabby: {}", err.message);
            std::process::exit(err.code);
        }
    }
}

fn dispatch(cli: &Cli) -> Result<(), CliFailure> {
    match &cli.command {
        Commands::Status => run_status(cli),
        Commands::Health => run_health(cli),
        Commands::Db { command } => run_db(cli, command),
        Commands::Persona { command } => run_persona(cli, command),
        Commands::Session { command } => run_session(cli, command),
    }
}

fn resolve_paths(cli: &Cli) -> Result<GabbyPaths, CliFailure> {
    let home = resolve_home_from_env(cli.home.as_deref())
        .map_err(|e| CliFailure::usage(e.to_string()))?;
    Ok(GabbyPaths::new(home))
}

fn print_json<T: Serialize>(value: &T) -> Result<(), CliFailure> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|e| CliFailure::runtime(format!("failed to serialize output: {e}")))?;
    println!("{text}");
    Ok(())
}

fn daemon_status(paths: &GabbyPaths) -> DaemonStatus {
    let pid_path = paths.pid_file();
    let Ok(text) = std::fs::read_to_string(&pid_path) else {
        return DaemonStatus {
            running: false,
            pid: None,
        };
    };
    let Ok(pid) = text.trim().parse::<u32>() else {
        return DaemonStatus {
            running: false,
            pid: None,
        };
    };
    let proc_dir = PathBuf::from(format!("/proc/{pid}"));
    let running = pid > 0 && proc_dir.exists();
    DaemonStatus {
        running,
        pid: if running { Some(pid) } else { None },
    }
}

fn run_status(cli: &Cli) -> Result<(), CliFailure> {
    let home = resolve_home_from_env(cli.home.as_deref())
        .map_err(|e| CliFailure::usage(e.to_string()))?;
    let paths = GabbyPaths::new(home);
    let loaded = GabbyConfig::load(cli.config.as_deref(), &paths.config_file())
        .map_err(|e| CliFailure::usage(e.to_string()))?;
    let config_error = loaded.config.validate().err().map(|e| e.to_string());
    let config_ok = config_error.is_none();
    let daemon_error = if config_ok {
        loaded.config.validate_daemon().err().map(|e| e.to_string())
    } else {
        None
    };
    let report = StatusReport {
        version: gabby::VERSION,
        home: paths.home().to_path_buf(),
        config_path: loaded.path,
        config_found: loaded.file_found,
        config_valid: config_ok,
        config_error,
        daemon_config_valid: config_ok && daemon_error.is_none(),
        daemon_config_error: daemon_error,
        daemon: daemon_status(&paths),
        http_listen: loaded.config.server.http_listen.clone(),
        loom_endpoint: loaded.config.loom.endpoint.clone(),
        aliases: loaded.config.aliases.clone(),
        paths: PathSummary {
            config_file: paths.config_file(),
            daemon_log: paths.daemon_log(),
            socket_path: paths.socket_path(),
            pid_file: paths.pid_file(),
            personas_dir: paths.personas_dir(),
        },
    };

    if cli.json {
        print_json(&report)?;
    } else {
        println!("gabby {} (M0 skeleton)", report.version);
        println!("home: {}", report.home.display());
        match (&report.config_path, report.config_found) {
            (Some(path), true) => println!("config: {} (loaded)", path.display()),
            (Some(path), false) => println!("config: {} (missing; using defaults)", path.display()),
            (None, _) => println!("config: none"),
        }
        if let Some(err) = &report.config_error {
            println!("config validation: INVALID: {err}");
        } else if let Some(err) = &report.daemon_config_error {
            println!("daemon config: INCOMPLETE: {err}");
        } else if report.daemon_config_valid {
            println!("daemon config: ok");
        } else {
            println!("daemon config: invalid");
        }
        if let Some(pid) = report.daemon.pid {
            println!("daemon: running (pid {pid})");
        } else {
            println!("daemon: not running");
        }
        println!("http listen: {}", report.http_listen);
        println!("loom endpoint: {}", report.loom_endpoint);
        if report.aliases.is_empty() {
            println!("model aliases: (none configured)");
        } else {
            println!("model aliases:");
            for (name, alias) in &report.aliases {
                println!(
                    "  {name} -> deployment={} preset={}",
                    alias.deployment, alias.preset
                );
            }
        }
        println!("log: {}", report.paths.daemon_log.display());
        println!("socket: {}", report.paths.socket_path.display());
        println!("personas: {}", report.paths.personas_dir.display());
    }
    Ok(())
}

fn run_health(cli: &Cli) -> Result<(), CliFailure> {
    let paths = resolve_paths(cli)?;
    let loaded = GabbyConfig::load(cli.config.as_deref(), &paths.config_file())
        .map_err(|e| CliFailure::usage(e.to_string()))?;
    loaded
        .config
        .validate_daemon()
        .map_err(|e| CliFailure::runtime(format!("invalid daemon config: {e}")))?;
    let client = LoomHttpClient::from_config(&loaded.config)
        .map_err(|e| CliFailure::runtime(e.to_string()))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| CliFailure::runtime(format!("failed to start async runtime: {e}")))?;
    let health = runtime
        .block_on(client.health())
        .map_err(|e| CliFailure::runtime(format!("Loom health check failed: {e}")))?;
    if cli.json {
        print_json(&health)?;
    } else {
        for (endpoint, deployments) in &health.endpoints {
            println!("endpoint: {endpoint}");
            for deployment in deployments {
                println!(
                    "  deployment: {} registration={}{}{}",
                    deployment.id,
                    deployment.registration,
                    deployment
                        .device
                        .as_ref()
                        .map(|d| format!(" device={d}"))
                        .unwrap_or_default(),
                    deployment
                        .pool
                        .as_ref()
                        .map(|p| format!(" pool={p}"))
                        .unwrap_or_default()
                );
            }
        }
        for alias in health.aliases.values() {
            println!(
                "alias {} -> {} (preset {}) {}",
                alias.alias,
                alias.deployment,
                alias.preset,
                if alias.ready {
                    "ready".to_string()
                } else {
                    format!(
                        "NOT READY ({})",
                        alias.registration.as_deref().unwrap_or("missing")
                    )
                }
            );
        }
    }
    if !health.all_aliases_ready {
        return Err(CliFailure::runtime(
            "not all configured model aliases are ready",
        ));
    }
    Ok(())
}

fn run_db(cli: &Cli, command: &DbCommands) -> Result<(), CliFailure> {
    let paths = resolve_paths(cli)?;
    match command {
        DbCommands::Upgrade { persona } => {
            let ids = target_persona_ids(&paths, persona.as_deref(), true)?;
            let mut reports: Vec<UpgradeReport> = Vec::new();
            for id in &ids {
                reports.push(upgrade_persona_db(&paths, id)?);
            }
            if cli.json {
                print_json(&reports)?;
            } else if reports.is_empty() {
                println!("no persona databases under {}", paths.personas_dir().display());
            } else {
                for report in &reports {
                    let applied = if report.applied.is_empty() {
                        "already up to date".to_string()
                    } else {
                        report.applied.join(", ")
                    };
                    let backup = report
                        .backup_path
                        .as_ref()
                        .map(|p| format!(" backup={}", p.display()))
                        .unwrap_or_default();
                    println!(
                        "{}: schema v{} -> v{} ({}){}",
                        report.path.display(),
                        report.from_version,
                        report.to_version,
                        applied,
                        backup
                    );
                }
            }
            Ok(())
        }
        DbCommands::Status { persona } => {
            let ids = target_persona_ids(&paths, persona.as_deref(), false)?;
            let mut statuses = Vec::new();
            for id in &ids {
                statuses.push(schema_status(&paths.persona_db(id))?);
            }
            if cli.json {
                print_json(&statuses)?;
            } else if statuses.is_empty() {
                println!("no persona databases under {}", paths.personas_dir().display());
            } else {
                for status in &statuses {
                    let version = status
                        .schema_version
                        .map(|v| format!("v{v}"))
                        .unwrap_or_else(|| "uninitialized".to_string());
                    println!(
                        "{}: {version} (required v{}) {}",
                        status.path.display(),
                        status.required_version,
                        if status.up_to_date { "ok" } else { "NEEDS UPGRADE" }
                    );
                }
            }
            Ok(())
        }
    }
}

fn target_persona_ids(
    paths: &GabbyPaths,
    persona: Option<&str>,
    require_existing_db: bool,
) -> Result<Vec<String>, CliFailure> {
    if let Some(id) = persona {
        if id.is_empty() {
            return Err(CliFailure::usage("persona id must not be empty"));
        }
        if require_existing_db && !paths.persona_db(id).exists() {
            return Err(CliFailure::runtime(format!(
                "persona {id} not found (no database at {})",
                paths.persona_db(id).display()
            )));
        }
        if !require_existing_db && !paths.persona_db(id).exists() {
            return Err(CliFailure::runtime(format!(
                "persona {id} not found (no database at {})",
                paths.persona_db(id).display()
            )));
        }
        return Ok(vec![id.to_string()]);
    }
    let mut ids = Vec::new();
    for summary in list_personas(paths)? {
        ids.push(summary.persona_id);
    }
    Ok(ids)
}

fn run_persona(cli: &Cli, command: &PersonaCommands) -> Result<(), CliFailure> {
    let paths = resolve_paths(cli)?;
    match command {
        PersonaCommands::Create {
            persona_id,
            display_name,
        } => {
            create_persona(&paths, persona_id, display_name.as_deref(), Value::Object(Map::new()))?;
            let info = inspect_persona(&paths, persona_id)?;
            if cli.json {
                print_json(&info)?;
            } else {
                println!(
                    "created persona {} at {} (schema v{})",
                    info.persona_id,
                    info.db_path.display(),
                    info.schema_version.unwrap_or(0)
                );
            }
            Ok(())
        }
        PersonaCommands::List => {
            let personas = list_personas(&paths)?;
            if cli.json {
                print_json(&personas)?;
            } else if personas.is_empty() {
                println!("no personas under {}", paths.personas_dir().display());
            } else {
                for p in &personas {
                    println!(
                        "{} display_name={} schema={} sessions={} db={}",
                        p.persona_id,
                        p.display_name.as_deref().unwrap_or("-"),
                        p.schema_version
                            .map(|v| format!("v{v}"))
                            .unwrap_or_else(|| "uninitialized".to_string()),
                        p.session_count,
                        p.db_path.display()
                    );
                }
            }
            Ok(())
        }
        PersonaCommands::Show { persona_id } => {
            let info = inspect_persona(&paths, persona_id)?;
            if cli.json {
                print_json(&info)?;
            } else {
                println!("persona: {}", info.persona_id);
                println!("display_name: {}", info.display_name.as_deref().unwrap_or("-"));
                println!(
                    "schema: {} (required v{}, {})",
                    info.schema_version
                        .map(|v| format!("v{v}"))
                        .unwrap_or_else(|| "uninitialized".to_string()),
                    gabby::store::SCHEMA_VERSION,
                    if info.schema_ok { "ok" } else { "NOT READY" }
                );
                println!("db: {}", info.db_path.display());
                println!("sessions: {}", info.session_count);
                println!("defaults: {}", info.defaults);
                println!("created_at: {}", info.created_at.as_deref().unwrap_or("-"));
                println!("updated_at: {}", info.updated_at.as_deref().unwrap_or("-"));
            }
            Ok(())
        }
    }
}

fn read_optional_file(path: &Option<PathBuf>) -> Result<Option<String>, CliFailure> {
    match path {
        Some(p) => std::fs::read_to_string(p)
            .map(Some)
            .map_err(|e| CliFailure::runtime(format!("failed to read {}: {e}", p.display()))),
        None => Ok(None),
    }
}

fn print_session_record(record: &SessionRecord, json: bool) -> Result<(), CliFailure> {
    if json {
        print_json(record)
    } else {
        println!("session: {}", record.session_id);
        println!("display_name: {}", record.display_name);
        println!("kind: {} seed_kind: {}", record.kind.as_str(), record.seed_kind.as_str());
        println!("context_rev: {}", record.context_rev);
        println!("parent_session_id: {}", record.parent_session_id.as_deref().unwrap_or("-"));
        println!(
            "fork_context_rev: {}",
            record
                .fork_context_rev
                .map(|v| v.to_string())
                .unwrap_or_else(|| "-".to_string())
        );
        println!("owned_chat_session_id: {}", record.owned_chat_session_id.as_deref().unwrap_or("-"));
        println!("loom_checkpoint: {}", record.loom_checkpoint.as_deref().unwrap_or("-"));
        println!("system_path: {}", record.system_path);
        println!("turn_suffix_path: {}", record.turn_suffix_path);
        println!("history_path: {}", record.history_path);
        println!("log_path: {}", record.log_path);
        Ok(())
    }
}

fn run_session(cli: &Cli, command: &SessionCommands) -> Result<(), CliFailure> {
    let paths = resolve_paths(cli)?;
    match command {
        SessionCommands::Create {
            persona_id,
            session_id,
            display_name,
            kind,
            owned_chat,
            system_file,
            turn_suffix_file,
        } => {
            let store = open_persona(&paths, persona_id)?;
            let kind = SessionKind::parse(kind).map_err(|e| CliFailure::usage(e.to_string()))?;
            let mut req = CreateSessionRequest::new(session_id.clone(), display_name.clone().unwrap_or_else(|| session_id.clone()));
            req.kind = kind;
            req.owned_chat_session_id = owned_chat.clone();
            req.system_text = read_optional_file(system_file)?;
            req.turn_suffix_text = read_optional_file(turn_suffix_file)?;
            let record = store.create_session(req)?;
            print_session_record(&record, cli.json)
        }
        SessionCommands::List { persona_id } => {
            let store = open_persona(&paths, persona_id)?;
            let sessions = store.list_sessions()?;
            if cli.json {
                print_json(&sessions)
            } else if sessions.is_empty() {
                println!("no sessions in persona {persona_id}");
                Ok(())
            } else {
                for s in &sessions {
                    println!(
                        "{} display_name={} kind={} seed={} context_rev={} parent={}",
                        s.session_id,
                        s.display_name,
                        s.kind.as_str(),
                        s.seed_kind.as_str(),
                        s.context_rev,
                        s.parent_session_id.as_deref().unwrap_or("-")
                    );
                }
                Ok(())
            }
        }
        SessionCommands::Show {
            persona_id,
            session_id,
        } => {
            let store = open_persona(&paths, persona_id)?;
            let session = store.get_session(session_id)?;
            let history = store.read_history(session_id)?;
            let queue = store.list_queue(session_id)?;
            let context_revisions = store.list_context_revisions(session_id)?;
            let turn_records = store.list_turn_records(session_id)?;
            let surfaces: Vec<SurfaceRecord> = store
                .list_surfaces()?
                .into_iter()
                .filter(|s| s.bound_session_id.as_deref() == Some(session_id))
                .collect();
            let events = store.read_session_events(session_id)?;
            let show = SessionShow {
                persona_id: persona_id.clone(),
                session,
                history,
                queue,
                context_revisions,
                turn_records,
                surfaces,
                events,
            };
            if cli.json {
                print_json(&show)?;
            } else {
                println!("persona: {}", show.persona_id);
                print_session_record(&show.session, false)?;
                println!("history_records: {}", show.history.len());
                for record in &show.history {
                    match record {
                        HistoryRecord::Turn {
                            turn_id,
                            user_text,
                            assistant,
                            ..
                        } => println!(
                            "  turn {turn_id}: user={:?} assistant={:?}",
                            user_text, assistant
                        ),
                        HistoryRecord::BargeIn { user_text, .. } => {
                            println!("  barge_in: user={:?}", user_text)
                        }
                        HistoryRecord::Compaction { summary_text, .. } => println!(
                            "  compaction: {} chars",
                            summary_text.chars().count()
                        ),
                    }
                }
                println!("queue_entries: {}", show.queue.len());
                for entry in &show.queue {
                    println!(
                        "  #{} {} state={} kind={} utterance={} coalesce={} cancel={}",
                        entry.position,
                        entry.entry_id,
                        entry.state.as_str(),
                        entry.kind,
                        entry.utterance_id,
                        entry.coalesce_group.as_deref().unwrap_or("-"),
                        entry.cancel_group.as_deref().unwrap_or("-")
                    );
                }
                println!("context_revisions: {}", show.context_revisions.len());
                for rev in &show.context_revisions {
                    println!(
                        "  rev {} kind={} tokens={} sha={}",
                        rev.context_rev,
                        rev.kind.as_str(),
                        rev.token_count
                            .map(|v| v.to_string())
                            .unwrap_or_else(|| "-".to_string()),
                        &rev.history_sha256[..rev.history_sha256.len().min(12)]
                    );
                }
                println!("turns: {}", show.turn_records.len());
                println!("surfaces: {}", show.surfaces.len());
                println!("events: {}", show.events.len());
                if let Some(last) = show.events.last() {
                    println!("last_event: rev={} type={}", last.rev, last.event_type);
                }
            }
            Ok(())
        }
        SessionCommands::Fork {
            persona_id,
            source_session_id,
            new_session_id,
            display_name,
            context_rev,
            system_file,
            turn_suffix_file,
        } => {
            let store = open_persona(&paths, persona_id)?;
            let req = ForkSessionRequest {
                source_session_id: source_session_id.clone(),
                new_session_id: new_session_id.clone(),
                display_name: display_name.clone().unwrap_or_else(|| new_session_id.clone()),
                context_rev: *context_rev,
                system_text: read_optional_file(system_file)?,
                turn_suffix_text: read_optional_file(turn_suffix_file)?,
                metadata: Map::new(),
            };
            let hook = NullCheckpointHook;
            let record = store.fork_session(req, Some(&hook))?;
            print_session_record(&record, cli.json)
        }
        SessionCommands::Bootstrap {
            persona_id,
            new_session_id,
            display_name,
            seed_file,
            seed_kind,
            kind,
            owned_chat,
            system_file,
            turn_suffix_file,
        } => {
            let store = open_persona(&paths, persona_id)?;
            let summary_text = std::fs::read_to_string(seed_file).map_err(|e| {
                CliFailure::runtime(format!("failed to read seed {}: {e}", seed_file.display()))
            })?;
            let seed = match seed_kind.as_str() {
                "context_blob" => BootstrapSeed::ContextBlob {
                    summary_text,
                    metadata: Map::new(),
                },
                "summary" => BootstrapSeed::Summary {
                    summary_text,
                    metadata: Map::new(),
                },
                other => {
                    return Err(CliFailure::usage(format!(
                        "invalid seed kind {other:?} (expected context_blob or summary)"
                    )));
                }
            };
            let req = BootstrapSessionRequest {
                new_session_id: new_session_id.clone(),
                display_name: display_name.clone().unwrap_or_else(|| new_session_id.clone()),
                kind: SessionKind::parse(kind).map_err(|e| CliFailure::usage(e.to_string()))?,
                owned_chat_session_id: owned_chat.clone(),
                seed,
                system_text: read_optional_file(system_file)?,
                turn_suffix_text: read_optional_file(turn_suffix_file)?,
                metadata: Map::new(),
            };
            let record = store.bootstrap_session(req)?;
            print_session_record(&record, cli.json)
        }
    }
}
