//! Hearthwise — Rust home-automation controller.
//!
//! Subcommands:
//!   serve   — run the daemon (API + homekit + mcp + MQTT + scheduler)
//!   migrate — convert a Home Assistant automations.yaml into a hearthwise one

use hearthwise::api;
use hearthwise::automations;
use hearthwise::config;
use hearthwise::db;
use hearthwise::entities;
use hearthwise::history;
use hearthwise::homekit;
use hearthwise::matter;
use hearthwise::mcp;
use hearthwise::mqtt;
use hearthwise::modules;
use hearthwise::ramps;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::Context;
use clap::{Parser, Subcommand};
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(name = "hearthwise", version, about = "Home-automation controller")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the daemon (load config, wire subsystems, serve API + MCP).
    Serve {
        /// Path to the hearthwise.yaml config file.
        #[arg(long, default_value = "hearthwise.yaml")]
        config: PathBuf,
    },
    /// Migrate a Home Assistant automations.yaml into a hearthwise subset file
    /// plus a report (which automations migrated / were dropped / need manual review).
    Migrate {
        /// Path to the HA automations.yaml.
        #[arg(long)]
        from: PathBuf,
        /// Output directory for automations.migrated.yaml + automations.migration-report.md
        /// (default: alongside the source file).
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Quiet default that still yields to an explicit RUST_LOG. `mdns_sd` logs
    // one ERROR per unsolicited neighbour DNS packet ("Invalid name
    // compression: pointer N must be less than the start offset M") — purely
    // cosmetic, dozens per minute on this LAN.
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,mdns_sd=off"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();

    let cli = Cli::parse();
    match cli.command {
        Command::Serve { config } => serve(config).await,
        Command::Migrate { from, out } => migrate(from, out),
    }
}

async fn serve(config_path: PathBuf) -> anyhow::Result<()> {
    let config = Arc::new(config::Config::load(&config_path).await.context("loading config")?);

    let listen_addr: SocketAddr = config
        .listen_addr
        .parse()
        .with_context(|| format!("invalid listen_addr {:?}", config.listen_addr))?;
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("creating data_dir {}", config.data_dir.display()))?;

    // Storage
    let db_path = config.data_dir.join("hearthwise.db");
    let db = db::Db::open(&db_path).with_context(|| format!("opening db {}", db_path.display()))?;
    let db = Arc::new(Mutex::new(db));

    // Entity registry
    let entities = Arc::new(entities::Entities::new());

    // MQTT: command channel + publisher wiring
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    entities.set_publisher(mqtt::command_publisher(cmd_tx));
    let mqtt_config = config.mqtt.clone();
    let mqtt_entities = entities.clone();

    // Built-in modules (power/solar/envoy) — register their entities
    for module in modules::enabled_modules(&config) {
        tracing::info!(module = module.name(), "registering module entities");
        modules::register_entities(&entities, module.as_ref());
    }

    // Automations
    let mut automation_builder = automations::Automations::new(
        entities.clone(),
        Some(db.clone()),
        config.public_url.clone(),
    );
    
    // Wire up solar calculator if location is configured
    automation_builder = automation_builder.with_solar(
        config.location.latitude,
        config.location.longitude,
    );
    
    let automations = Arc::new(automation_builder);
    if config.automations.enabled {
        match automations.load_from(&config.automations.file) {
            Ok(list) => tracing::info!(
                count = list.len(),
                file = %config.automations.file.display(),
                "loaded automations"
            ),
            Err(e) => tracing::warn!("automations not loaded: {e}"),
        }
        let scheduler = automations.clone();
        tokio::spawn(async move { scheduler.spawn_scheduler().await });
    }

    // History recorder: the registry is in-memory, so state is persisted here.
    let recorder = std::sync::Arc::new(history::HistoryRecorder::new(
        db.clone(),
        entities.clone(),
        config.history.raw_days,
    ));
    tokio::spawn({
        let recorder = recorder.clone();
        async move { recorder.spawn().await }
    });

    // Start MQTT after the history recorder has subscribed, so the retained
    // whole-house meter readings at connect time are not missed by history.
    tokio::task::yield_now().await;
    tokio::spawn(async move {
        if let Err(e) = mqtt::run(mqtt_config, mqtt_entities, cmd_rx).await {
            tracing::error!("mqtt worker exited: {e:#}");
        }
    });

    // HomeKit (optional)
    // Live status closure: accessories register asynchronously long after
    // startup, so a snapshot string would claim "registered=0" forever.
    let mut homekit_status: Arc<dyn Fn() -> String + Send + Sync> =
        Arc::new(|| "disabled".to_string());
    let mut _homekit_guard = None;
    if config.homekit.enabled {
        match homekit::start_homekit(&config, entities.clone(), entities.state_sender()).await {
            Ok(handle) => {
                let status = format!("running registered={}", handle.registered);
                if let Some(code) = &handle.setup_code {
                    tracing::info!(
                        "homekit: first-time provisioning setup code (printed ONCE): {code}"
                    );
                }
                tracing::info!("homekit started: {status}");
                let live = handle.live_count.clone();
                homekit_status = Arc::new(move || format!("running registered={}", live()));
                _homekit_guard = Some(handle);
            }
            Err(e) => {
                tracing::warn!("homekit failed to start: {e:#}");
                let status = format!("error: {e:#}");
                homekit_status = Arc::new(move || status.clone());
            }
        }
    }

    // Matter (optional): a single OnOff light node on Ethernet, run by the
    // bridge on its own OS thread (the rs-matter futures need a 16 MiB stack
    // and an async-io reactor, neither of which is the tokio runtime). The
    // bridge thread itself waits for the first exposed entity, because the
    // entity registry is in-memory and fills asynchronously via MQTT discovery.
    let mut _matter_guard = None;
    if config.matter.enabled {
        match matter::start_matter_bridge(&config, entities.clone()) {
            Ok(handle) => {
                tracing::info!(
                    port = handle.port,
                    expose = ?config.matter.expose,
                    "matter bridge thread started"
                );
                _matter_guard = Some(handle);
            }
            Err(e) => tracing::warn!("matter failed to start: {e}"),
        }
    }

    // Virtual ramp switches (optional): a switch entity whose `on` edge starts a
    // timed brightness ramp on a light, then clears itself. Registered here —
    // after the entity registry, HomeKit and Matter are up — so the new
    // `switch.*` entities are picked up by the HomeKit mirror loop and
    // advertised live, and Matter sees them too. A ramp that fails to register
    // or start only logs: it must not take the daemon down.
    if config.ramps.is_empty() {
        tracing::debug!("ramps: nothing to run (disabled or no ramps configured)");
    } else {
        let specs = ramps::register_switches(&entities, &config.ramps.specs);
        let spawned = ramps::spawn_watchers(entities.clone(), specs);
        tracing::info!(spawned, "ramps: watchers started");
    }

    // Shared state
    let state = Arc::new(api::AppState {
        entities: entities.clone(),
        config: config.clone(),
        db: db.clone(),
        automations: automations.clone(),
        started_at: Instant::now(),
        homekit_status,
    });

    // MCP (optional): agents-only bearer auth
    let mcp_router = if config.mcp.enabled {
        Some(mcp::router(state.clone()))
    } else {
        None
    };

    let app = api::router(state, mcp_router);

    // Graceful shutdown: SIGINT (Ctrl-C) or SIGTERM
    let shutdown = shutdown_signal();
    api::serve(app, listen_addr, shutdown).await.context("api serve")?;

    tracing::info!("hearthwise shutting down");
    Ok(())
}

fn migrate(from: PathBuf, out_dir: Option<PathBuf>) -> anyhow::Result<()> {
    let out_dir = out_dir.unwrap_or_else(|| from.parent().map(|p| p.to_path_buf()).unwrap_or_else(|| PathBuf::from(".")));
    std::fs::create_dir_all(&out_dir)
        .with_context(|| format!("creating out dir {}", out_dir.display()))?;
    let source_name = from
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "automations.yaml".to_string());

    let report = automations::migrate_ha_file(&from, &out_dir, &source_name)
        .map_err(|e| anyhow::anyhow!("migration failed: {e}"))?;

    let report_md = automations::render_report_md(&report, &source_name, &from.display().to_string());
    println!("{report_md}");
    println!();
    println!("migrated file: {}", out_dir.join("automations.migrated.yaml").display());
    println!("report file:    {}", out_dir.join("automations.migration-report.md").display());
    Ok(())
}

/// Resolves when SIGINT or SIGTERM arrives.
async fn shutdown_signal() {
    use tokio::signal;

    let ctrl_c = signal::ctrl_c();

    #[cfg(unix)]
    {
        let mut term = signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}
