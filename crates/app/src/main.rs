//! Single-binary Anu Bot entry point (`anu-bot`).
//! Zero config files, kernel `flock` single-instance guard, embedded React UI,
//! supervised WhatsApp + Telegram channels, Health Doctor, Peer Hub, and MCP bridge.

mod mcp;
mod novnc;
mod peer_bridge;
mod routes;
mod service;
mod state;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use clap::{Parser, Subcommand};
use tokio::net::TcpListener;

use anu_core::db::Store;
use anu_core::lock::{
    RuntimeStateFile, default_data_dir, generate_random_hex, try_acquire_instance_lock,
    write_runtime_state_atomic,
};
use anu_core::security::LocalSecurityConfig;
use anu_runtime::wakes::{claim_due_routines, due_safety_checkins};

use crate::routes::build_router;
use crate::state::AppState;

#[derive(Parser)]
#[command(name = "anu-bot", version, about = "Anu Bot — Reliable, super user-friendly personal AI assistant")]
struct Cli {
    /// Port to listen on (auto-picks a free loopback port if busy)
    #[arg(long, default_value_t = 7337)]
    port: u16,
    /// Custom data directory (defaults to ~/.anu-bot)
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Custom skills directory (defaults to ./skills or <exe>/skills)
    #[arg(long)]
    skills_dir: Option<PathBuf>,
    /// Do not automatically open the browser on startup
    #[arg(long)]
    no_open: bool,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Run Health Doctor checks and print a plain-English report
    Doctor,
    /// Start the self-hosted Friends & Bots WebSocket relay (imported Agent Connector Hub)
    Hub {
        #[arg(long, default_value_t = 7338)]
        port: u16,
    },
    /// Run stdout-pure MCP bridge for Cursor / Antigravity / Claude Code / OpenCode
    Mcp,
    /// Manage 1-click Start-on-Login background service
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
}

#[derive(Subcommand)]
enum ServiceAction {
    Install,
    Uninstall,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let data_dir = cli.data_dir.unwrap_or_else(default_data_dir);
    let skills_dir = cli.skills_dir.unwrap_or_else(resolve_default_skills_dir);

    match cli.command {
        Some(Commands::Mcp) => {
            // Stdout MUST stay pure JSON-RPC — never print logs to stdout!
            let store = Store::open(&data_dir)?;
            return mcp::run_mcp_stdio(store).await;
        }
        Some(Commands::Service { action }) => {
            let msg = match action {
                ServiceAction::Install => service::install_user_service()?,
                ServiceAction::Uninstall => service::uninstall_user_service()?,
            };
            println!("{msg}");
            return Ok(());
        }
        Some(Commands::Doctor) => {
            let sec = LocalSecurityConfig {
                port: cli.port,
                mcp_token: String::new(),
                csrf_token: String::new(),
            };
            let st = AppState::initialize(data_dir, skills_dir, cli.port, sec)?;
            let report = st.build_doctor_report();
            println!("Anu Bot Health Doctor — Overall: {:?}", report.overall);
            for c in &report.checks {
                println!("  [{:?}] {}: {}", c.status, c.title, c.summary);
                if let Some(ref cmd) = c.fix_command {
                    println!("      Fix: {cmd}");
                }
            }
            return Ok(());
        }
        Some(Commands::Hub { port }) => {
            tracing_subscriber::fmt::init();
            return run_peer_hub(&data_dir, port).await;
        }
        None => {}
    }

    tracing_subscriber::fmt::init();

    // 1. Single-instance kernel flock guard (prevents SQLite, Telegram 409, and WhatsApp 401 bugs!)
    let Some(_instance_lock) = try_acquire_instance_lock(&data_dir)? else {
        anyhow::bail!(
            "Anu Bot is already running for {}. Open its browser tab instead of starting a second copy.",
            data_dir.display()
        );
    };

    // 2. Bind requested loopback port or automatically pick a free port if busy.
    let listener = match TcpListener::bind(("127.0.0.1", cli.port)).await {
        Ok(l) => l,
        Err(_) => TcpListener::bind(("127.0.0.1", 0))
            .await
            .context("failed to bind any local loopback port")?,
    };
    let actual_port = listener.local_addr()?.port();

    let sec = LocalSecurityConfig {
        port: actual_port,
        mcp_token: generate_random_hex(24),
        csrf_token: generate_random_hex(24),
    };

    let _ = write_runtime_state_atomic(
        &data_dir,
        &RuntimeStateFile {
            pid: std::process::id(),
            port: actual_port,
            mcp_token: sec.mcp_token.clone(),
            csrf_token: sec.csrf_token.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
        },
    );

    let state = AppState::initialize(data_dir, skills_dir, actual_port, sec)?;

    // 3. Auto-restore previously connected Telegram, WhatsApp, & Peer Hub WebSocket sessions
    state.telegram.restore_if_configured().await;
    state.whatsapp.restore_if_linked().await;
    state.peers.restore_all().await;

    // 4. Background supervisor for DST Routines, Wake Safety Check-ins, Tier-2 Idle Hibernate, & Rolling Backups
    {
        let bg = state.clone();
        tokio::spawn(async move {
            let mut backup_ticks = 0u64;
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                let now = Utc::now();
                if let Ok(due) = claim_due_routines(&bg.store, now) {
                    for r in due {
                        bg.push_log(format!("Running scheduled routine: {}", r.name));
                        bg.runtime.spawn_background_task(r.name, r.prompt);
                    }
                }
                if let Ok(checkins) = due_safety_checkins(&bg.store, now) {
                    for w in checkins {
                        bg.push_log(format!("Safety check-in for watcher: {}", w.name));
                        bg.runtime.spawn_background_task(
                            format!("Safety check-in: {}", w.name),
                            format!(
                                "Audit watcher '{}' ({}: {}). Is it still needed? {}",
                                w.name, w.source, w.filter_expr, w.prompt
                            ),
                        );
                    }
                }
                let _ = bg.tier2.hibernate_if_idle().await;

                // Daily rolling SQLite backup (~every 24h)
                backup_ticks += 1;
                if backup_ticks.is_multiple_of(2880) {
                    let _ = bg.store.create_rolling_backup();
                }
            }
        });
    }

    // 5. Background task result fan-out: enqueue finished routine/watcher replies to connected messaging channels
    {
        let bg = state.clone();
        let mut rx = state.runtime.subscribe_background();
        tokio::spawn(async move {
            while let Ok(res) = rx.recv().await {
                let body = format!("{}\n\n{}", res.task_name, res.text);
                let stamp = Utc::now().timestamp_millis();
                if let Some(chat_id) = bg.telegram.connected_owner_chat_id() {
                    let key = format!("bg:tg:{}:{stamp}", res.task_name);
                    let _ = bg.store.enqueue_outbox(&key, "telegram", &chat_id, &body);
                }
                if let Some(jid) = bg.whatsapp.connected_owner_jid() {
                    let key = format!("bg:wa:{}:{stamp}", res.task_name);
                    let _ = bg.store.enqueue_outbox(&key, "whatsapp", &jid, &body);
                }
            }
        });
    }

    // 6. Transactional SQLite Outbox Drain Worker (retries transient delivery failures cleanly with dead-letter cap)
    {
        let bg = state.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let Ok(items) = bg.store.due_outbox_items(20) else {
                    continue;
                };
                for item in items {
                    let res = match item.channel.as_str() {
                        "telegram" => {
                            bg.telegram
                                .deliver_outbox_message(&item.target, &item.payload)
                                .await
                        }
                        "whatsapp" => {
                            bg.whatsapp
                                .deliver_outbox_message(&item.target, &item.payload)
                                .await
                        }
                        other => Err(anyhow::anyhow!("unsupported outbox channel '{other}'")),
                    };
                    match res {
                        Ok(()) => {
                            let _ = bg.store.mark_outbox_sent(&item.id);
                        }
                        Err(e) => {
                            let status = bg
                                .store
                                .mark_outbox_retry_or_dead(&item.id, &e.to_string())
                                .unwrap_or_else(|_| "pending".into());
                            if status == "dead_letter" {
                                bg.push_log(format!(
                                    "Outbox message {} moved to dead_letter after 8 attempts: {}",
                                    item.id, e
                                ));
                            }
                        }
                    }
                }
            }
        });
    }

    let url = format!("http://127.0.0.1:{actual_port}");
    tracing::info!("Anu Bot ready at {url}");
    if !cli.no_open {
        service::open_in_browser(&url);
    }

    let router = build_router(state);
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn run_peer_hub(data_dir: &Path, port: u16) -> Result<()> {
    use hub::service::HubService;

    let db_path = data_dir.join("peer-hub.db");
    let db = hub::db::HubDb::open_file(&db_path)?;
    let outbound: Arc<dyn hub::state::OutboundSink> =
        Arc::new(hub::state::RecordingOutbound::default());
    let public_url = format!("http://127.0.0.1:{port}");
    let hub_state = hub::state::HubState::new("anu-hub", public_url, db, outbound);

    if let Ok(owner_invite) = hub_state
        .create_pairing_bundle("anu-friends", "owner")
        .await
    {
        tracing::info!("Owner pairing code (single-use): {}", owner_invite.bundle);
    }
    if let Ok(friend_invite) = hub_state
        .create_pairing_bundle("anu-friends", "friend")
        .await
    {
        tracing::info!("Friend pairing code (single-use): {}", friend_invite.bundle);
    }

    let app = hub::ws::build_router(hub_state);
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse()?;
    let listener = TcpListener::bind(addr).await?;
    tracing::info!("Anu Bot Peer Hub listening on ws://{addr}/ws");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

fn resolve_default_skills_dir() -> PathBuf {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let local = cwd.join("skills");
    if local.is_dir() {
        return local;
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(parent) = exe.parent()
    {
        let sibling = parent.join("skills");
        if sibling.is_dir() {
            return sibling;
        }
    }
    local
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("Shutting down Anu Bot cleanly...");
}
