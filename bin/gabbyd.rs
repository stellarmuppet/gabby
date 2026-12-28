// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby daemon skeleton (`gabbyd`, M0).
//!
//! M0 provides `--version` and `--check`: resolve home/config, create the
//! private home layout, open the canonical JSONL logger, validate the daemon
//! config (including required model aliases), and emit structured log records.
//! Starting real network/gateway/session services is M3+; a plain `gabbyd`
//! invocation refuses explicitly with exit code 3 instead of pretending to run.

use std::path::PathBuf;

use clap::Parser;
use serde::Serialize;

use gabby::config::{
    GabbyConfig, GabbyPaths, JsonlLogger, LogLevel, LogRecord, init_stderr_tracing,
    resolve_home_from_env,
};
use gabby::store::verify_home_schemas;

const EXIT_OK: i32 = 0;
const EXIT_ERROR: i32 = 1;
const EXIT_USAGE: i32 = 2;
const EXIT_NOT_IMPLEMENTED: i32 = 3;

#[derive(Debug, Parser)]
#[command(
    name = "gabbyd",
    version = gabby::VERSION,
    about = "Gabby daemon (M0 skeleton)"
)]
struct Args {
    /// Gabby home directory (defaults to $GABBY_HOME or ~/.gabby)
    #[arg(long, global = true, value_name = "DIR")]
    home: Option<PathBuf>,
    /// Config file (defaults to $GABBY_HOME/config.toml)
    #[arg(long, global = true, value_name = "FILE")]
    config: Option<PathBuf>,
    /// Validate config, create home layout/log, emit check record, then exit
    #[arg(long)]
    check: bool,
    /// Print check result as JSON
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Serialize)]
struct CheckReport {
    ok: bool,
    version: &'static str,
    home: PathBuf,
    config_path: Option<PathBuf>,
    config_found: bool,
    error: Option<String>,
    http_listen: String,
    loom_endpoint: String,
    aliases: Vec<String>,
    datastores: Vec<String>,
    log_path: PathBuf,
}

fn main() {
    let args = Args::parse();
    std::process::exit(run(args));
}

fn log_with(logger: &JsonlLogger, record: &LogRecord) -> Option<i32> {
    match logger.log(record) {
        Ok(()) => None,
        Err(e) => {
            eprintln!("gabbyd: failed to write canonical log: {e}");
            Some(EXIT_ERROR)
        }
    }
}

fn run(args: Args) -> i32 {
    let home = match resolve_home_from_env(args.home.as_deref()) {
        Ok(home) => home,
        Err(e) => {
            eprintln!("gabbyd: {e}");
            return EXIT_USAGE;
        }
    };
    let paths = GabbyPaths::new(home);

    if let Err(e) = paths.ensure_layout() {
        eprintln!("gabbyd: failed to create Gabby home layout: {e}");
        return EXIT_ERROR;
    }

    let loaded = match GabbyConfig::load(args.config.as_deref(), &paths.config_file()) {
        Ok(loaded) => loaded,
        Err(e) => {
            // Best-effort log if possible; the config may be what failed.
            if let Ok(logger) = JsonlLogger::open(&paths.daemon_log()) {
                let _ = logger.log(
                    &LogRecord::new(LogLevel::Error, "gabbyd", "daemon.config_error")
                        .with_field("error", e.to_string()),
                );
            }
            eprintln!("gabbyd: {e}");
            return EXIT_USAGE;
        }
    };

    let logger = match JsonlLogger::open(&paths.daemon_log()) {
        Ok(logger) => logger,
        Err(e) => {
            eprintln!("gabbyd: cannot open canonical log: {e}");
            return EXIT_ERROR;
        }
    };
    if let Err(e) = init_stderr_tracing() {
        eprintln!("gabbyd: failed to initialize tracing: {e}");
        return EXIT_ERROR;
    }

    // M1: daemon hard-fails on older/unknown persona datastores (no
    // auto-upgrade); `gabby db upgrade` is the explicit migration path.
    let datastores = match verify_home_schemas(&paths) {
        Ok(list) => list,
        Err(err) => {
            let record = LogRecord::new(LogLevel::Error, "gabbyd", "daemon.schema_invalid")
                .with_field("error", err.to_string());
            if let Some(code) = log_with(&logger, &record) {
                return code;
            }
            eprintln!("gabbyd: persona datastore schema check failed: {err}");
            if args.json && args.check {
                let report = CheckReport {
                    ok: false,
                    version: gabby::VERSION,
                    home: paths.home().to_path_buf(),
                    config_path: loaded.path,
                    config_found: loaded.file_found,
                    error: Some(err.to_string()),
                    http_listen: loaded.config.server.http_listen.clone(),
                    loom_endpoint: loaded.config.loom.endpoint.clone(),
                    aliases: loaded.config.aliases.keys().cloned().collect(),
                    datastores: Vec::new(),
                    log_path: paths.daemon_log(),
                };
                if let Ok(text) = serde_json::to_string_pretty(&report) {
                    println!("{text}");
                }
            }
            return EXIT_USAGE;
        }
    };
    let datastore_ids: Vec<String> = datastores.into_iter().map(|(id, _)| id).collect();

    let validation = loaded.config.validate_daemon();
    let aliases: Vec<String> = loaded.config.aliases.keys().cloned().collect();
    if let Err(err) = &validation {
        let record = LogRecord::new(LogLevel::Error, "gabbyd", "daemon.config_invalid")
            .with_field(
                "config_path",
                loaded
                    .path
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_default(),
            )
            .with_field("config_found", loaded.file_found)
            .with_field("error", err.to_string());
        if let Some(code) = log_with(&logger, &record) {
            return code;
        }
        eprintln!(
            "gabbyd: invalid daemon config ({}): {err}",
            loaded
                .path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "<none>".to_string())
        );
        let report = CheckReport {
            ok: false,
            version: gabby::VERSION,
            home: paths.home().to_path_buf(),
            config_path: loaded.path,
            config_found: loaded.file_found,
            error: Some(err.to_string()),
            http_listen: loaded.config.server.http_listen.clone(),
            loom_endpoint: loaded.config.loom.endpoint.clone(),
            aliases,
            datastores: datastore_ids,
            log_path: paths.daemon_log(),
        };
        if args.json && args.check {
            if let Ok(text) = serde_json::to_string_pretty(&report) {
                println!("{text}");
            }
        }
        return EXIT_USAGE;
    }

    let check_record = LogRecord::new(LogLevel::Info, "gabbyd", "daemon.check")
        .with_field(
            "config_path",
            loaded
                .path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_default(),
        )
        .with_field("config_found", loaded.file_found)
        .with_field("http_listen", loaded.config.server.http_listen.clone())
        .with_field("loom_endpoint", loaded.config.loom.endpoint.clone())
        .with_field("aliases", serde_json::json!(aliases.clone()))
        .with_field("datastores", serde_json::json!(datastore_ids.clone()));
    if let Some(code) = log_with(&logger, &check_record) {
        return code;
    }

    let report = CheckReport {
        ok: true,
        version: gabby::VERSION,
        home: paths.home().to_path_buf(),
        config_path: loaded.path.clone(),
        config_found: loaded.file_found,
        error: None,
        http_listen: loaded.config.server.http_listen.clone(),
        loom_endpoint: loaded.config.loom.endpoint.clone(),
        aliases,
        datastores: datastore_ids,
        log_path: paths.daemon_log(),
    };

    if args.check {
        if args.json {
            match serde_json::to_string_pretty(&report) {
                Ok(text) => println!("{text}"),
                Err(e) => {
                    eprintln!("gabbyd: failed to serialize check result: {e}");
                    return EXIT_ERROR;
                }
            }
        } else {
            println!("gabbyd {} check ok", gabby::VERSION);
            println!("home: {}", report.home.display());
            println!("log: {}", report.log_path.display());
            println!("http listen: {}", report.http_listen);
            println!("loom endpoint: {}", report.loom_endpoint);
            println!("aliases: {}", report.aliases.join(", "));
            if report.datastores.is_empty() {
                println!("datastores: (none)");
            } else {
                println!("datastores ok: {}", report.datastores.join(", "));
            }
        }
        return EXIT_OK;
    }

    let record = LogRecord::new(LogLevel::Error, "gabbyd", "daemon.not_implemented")
        .with_field(
            "reason",
            "M0 skeleton: network services, gateway, and session actors arrive in later milestones",
        );
    if let Some(code) = log_with(&logger, &record) {
        return code;
    }
    eprintln!(
        "gabbyd: M0 skeleton has no daemon services yet; run `gabbyd --check` to validate config/home"
    );
    EXIT_NOT_IMPLEMENTED
}
