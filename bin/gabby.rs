// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby admin and inspection CLI (`gabby`).
//!
//! M0 provides `--version`, `status` (home/config/daemon skeleton inspection,
//! human and `--json` output), and explicit M1 stubs for `db upgrade` and
//! `persona`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use clap::{Parser, Subcommand};
use serde::Serialize;

use gabby::config::{
    GabbyConfig, GabbyPaths, ModelAlias, resolve_home_from_env,
};

const EXIT_OK: i32 = 0;
const EXIT_ERROR: i32 = 1;
const EXIT_USAGE: i32 = 2;
const EXIT_NOT_IMPLEMENTED: i32 = 3;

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
    /// Database maintenance (M1)
    Db {
        #[command(subcommand)]
        command: DbCommands,
    },
    /// Persona administration (M1)
    Persona {
        #[command(subcommand)]
        command: PersonaCommands,
    },
}

#[derive(Debug, Subcommand)]
enum DbCommands {
    /// Apply ordered schema migrations (M1)
    Upgrade,
}

#[derive(Debug, Subcommand)]
enum PersonaCommands {
    /// List personas (M1)
    List,
    /// Create a persona (M1)
    Create { persona_id: String },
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

fn main() {
    let cli = Cli::parse();
    let code = match cli.command {
        Commands::Status => run_status(&cli),
        Commands::Db { command } => run_db_stub(command),
        Commands::Persona { command } => run_persona_stub(command),
    };
    std::process::exit(code);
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

fn run_status(cli: &Cli) -> i32 {
    let home = match resolve_home_from_env(cli.home.as_deref()) {
        Ok(home) => home,
        Err(e) => {
            eprintln!("gabby: {e}");
            return EXIT_USAGE;
        }
    };
    let paths = GabbyPaths::new(home);
    let loaded = match GabbyConfig::load(cli.config.as_deref(), &paths.config_file()) {
        Ok(loaded) => loaded,
        Err(e) => {
            eprintln!("gabby: {e}");
            return EXIT_USAGE;
        }
    };
    let config_error = loaded.config.validate().err().map(|e| e.to_string());
    let config_ok = config_error.is_none();
    let daemon_error = if config_ok {
        loaded
            .config
            .validate_daemon()
            .err()
            .map(|e| e.to_string())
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
        match serde_json::to_string_pretty(&report) {
            Ok(text) => println!("{text}"),
            Err(e) => {
                eprintln!("gabby: failed to serialize status: {e}");
                return EXIT_ERROR;
            }
        }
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
        if report.daemon.running {
            if let Some(pid) = report.daemon.pid {
                println!("daemon: running (pid {pid})");
            }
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
    EXIT_OK
}

fn run_db_stub(command: DbCommands) -> i32 {
    match command {
        DbCommands::Upgrade => {
            eprintln!(
                "gabby: `db upgrade` is not implemented yet (persona/session store arrives in M1)"
            );
            EXIT_NOT_IMPLEMENTED
        }
    }
}

fn run_persona_stub(command: PersonaCommands) -> i32 {
    match command {
        PersonaCommands::List => {
            eprintln!("gabby: `persona list` is not implemented yet (arrives in M1)");
            EXIT_NOT_IMPLEMENTED
        }
        PersonaCommands::Create { persona_id } => {
            eprintln!(
                "gabby: `persona create {persona_id}` is not implemented yet (arrives in M1)"
            );
            EXIT_NOT_IMPLEMENTED
        }
    }
}
