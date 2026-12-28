// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby daemon (`gabbyd`): config/home/logging, schema checks, and the M3
//! public protocol gateway (HTTP/WS/SSE + Unix socket + debug web UI).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use serde::Serialize;

use gabby::config::{
    GabbyConfig, GabbyPaths, JsonlLogger, LogLevel, LogRecord, init_stderr_tracing,
    resolve_home_from_env,
};
use gabby::daemons::{
    Gateway, GatewayOptions, bind_unix_listener, serve_http, serve_unix,
};
use gabby::loom::{CancelToken, LoomBackend, LoomHttpClient};
use gabby::store::verify_home_schemas;

const EXIT_OK: i32 = 0;
const EXIT_ERROR: i32 = 1;
const EXIT_USAGE: i32 = 2;

#[derive(Debug, Parser)]
#[command(
    name = "gabbyd",
    version = gabby::VERSION,
    about = "Gabby daemon (M3 public protocol gateway)"
)]
struct Args {
    /// Gabby home directory (defaults to $GABBY_HOME or ~/.gabby)
    #[arg(long, global = true, value_name = "DIR")]
    home: Option<PathBuf>,
    /// Config file (defaults to $GABBY_HOME/config.toml)
    #[arg(long, global = true, value_name = "FILE")]
    config: Option<PathBuf>,
    /// Validate config/schemas/home/log, emit check record, then exit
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

fn emit_check_failure(args: &Args, report: &CheckReport) {
    if args.json && args.check {
        if let Ok(text) = serde_json::to_string_pretty(report) {
            println!("{text}");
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
        Ok(logger) => Arc::new(logger),
        Err(e) => {
            eprintln!("gabbyd: cannot open canonical log: {e}");
            return EXIT_ERROR;
        }
    };
    if let Err(e) = init_stderr_tracing() {
        eprintln!("gabbyd: failed to initialize tracing: {e}");
        return EXIT_ERROR;
    }

    // Daemon hard-fails on older/uninitialized/unknown-newer persona schemas
    // (never auto-upgrades); `gabby db upgrade` is the explicit path.
    let datastores = match verify_home_schemas(&paths) {
        Ok(list) => list,
        Err(err) => {
            let record = LogRecord::new(LogLevel::Error, "gabbyd", "daemon.schema_invalid")
                .with_field("error", err.to_string());
            if let Some(code) = log_with(&logger, &record) {
                return code;
            }
            eprintln!("gabbyd: persona datastore schema check failed: {err}");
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
            emit_check_failure(&args, &report);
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
        emit_check_failure(&args, &report);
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

    if args.check {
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

    // Start daemon services.
    let listen: SocketAddr = match loaded.config.server.http_listen.parse() {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!("gabbyd: invalid http_listen: {e}");
            return EXIT_USAGE;
        }
    };
    let client = match LoomHttpClient::from_config(&loaded.config) {
        Ok(client) => Arc::new(client),
        Err(e) => {
            eprintln!("gabbyd: cannot initialize Loom backend: {e}");
            return EXIT_ERROR;
        }
    };
    let backend: Arc<dyn LoomBackend> = client;
    let gateway = match Gateway::new(
        paths.clone(),
        loaded.config.clone(),
        backend,
        Some(Arc::clone(&logger)),
        GatewayOptions::default(),
    ) {
        Ok(gateway) => gateway,
        Err(e) => {
            let record = LogRecord::new(LogLevel::Error, "gabbyd", "daemon.start_failed")
                .with_field("error", e.to_string());
            let _ = logger.log(&record);
            eprintln!("gabbyd: failed to initialize gateway: {e}");
            return EXIT_ERROR;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("gabbyd: cannot start async runtime: {e}");
            return EXIT_ERROR;
        }
    };
    let daemon_result = runtime.block_on(async {
        let tcp_listener = match tokio::net::TcpListener::bind(listen).await {
            Ok(listener) => listener,
            Err(e) => return Err(format!("cannot bind {listen}: {e}")),
        };
        let unix_listener = match bind_unix_listener(&paths.socket_path()) {
            Ok(listener) => listener,
            Err(e) => return Err(format!("cannot bind unix socket: {e}")),
        };
        let pid_path = paths.pid_file();
        if let Err(e) = gabby::config::home::write_private_atomic(
            &pid_path,
            format!("{}\n", std::process::id()).as_bytes(),
        ) {
            return Err(format!("cannot write pid file: {e}"));
        }
        if let Some(code) = log_with(
            &logger,
            &LogRecord::new(LogLevel::Info, "gabbyd", "daemon.started")
                .with_field("http_listen", listen.to_string())
                .with_field("unix_socket", paths.socket_path().display().to_string())
                .with_field("loom_endpoint", loaded.config.loom.endpoint.clone())
                .with_field("aliases", serde_json::json!(loaded.config.aliases.keys().cloned().collect::<Vec<_>>()))
                .with_field("datastores", serde_json::json!(datastore_ids)),
        ) {
            return Err(format!("log write failed (exit {code})"));
        }
        eprintln!("gabbyd {} listening on http://{listen} and {}", gabby::VERSION, paths.socket_path().display());
        let shutdown = CancelToken::new();
        let gw_http = Arc::clone(&gateway);
        let http_shutdown = shutdown.clone();
        let http_task = tokio::spawn(async move {
            serve_http(gw_http, tcp_listener, http_shutdown).await
        });
        let gw_unix = Arc::clone(&gateway);
        let unix_shutdown = shutdown.clone();
        let unix_task = tokio::spawn(async move {
            serve_unix(gw_unix, unix_listener, unix_shutdown).await
        });
        // Wait for SIGINT or SIGTERM.
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|e| format!("cannot install SIGTERM handler: {e}"))?;
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
        shutdown.cancel();
        // Unix listener uses its own token; both are cancelled below.
        // Note: serve_unix shutdown token captured by closure; cancel via task abort.
        unix_task.abort();
        let _ = http_task.await;
        let _ = std::fs::remove_file(paths.pid_file());
        let _ = std::fs::remove_file(paths.socket_path());
        Ok::<(), String>(())
    });
    match daemon_result {
        Ok(()) => {
            let _ = logger.log(
                &LogRecord::new(LogLevel::Info, "gabbyd", "daemon.stopped"),
            );
            EXIT_OK
        }
        Err(message) => {
            let _ = logger.log(
                &LogRecord::new(LogLevel::Error, "gabbyd", "daemon.start_failed")
                    .with_field("error", message.clone()),
            );
            eprintln!("gabbyd: {message}");
            let _ = std::fs::remove_file(paths.pid_file());
            let _ = std::fs::remove_file(paths.socket_path());
            EXIT_ERROR
        }
    }
}
