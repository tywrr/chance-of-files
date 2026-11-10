//! `chance-of-files`: the MCP server, in a pod next to cloudflared (and `rclone rcd`, with the
//! rclone backend).
//!
//! ```text
//! chance-of-files [--config PATH]
//! ```
//!
//! The config file comes from `--config`, else `CHANCE_OF_FILES_CONFIG`, else
//! `/etc/chance-of-files/config.toml`. Secrets come from the environment: `INTERNAL_TOKEN`
//! (what the auth Worker sends as a bearer token), `PCLOUD_TOKEN` (pCloud's OAuth token, with
//! `backend = "pcloud"`) or `RC_PASS` (rclone's rc password, with the rclone backend), and
//! `LINK_KEY` (signs links; without it there are no links). Logs are JSON lines on stdout;
//! `RUST_LOG` filters them (default `info`).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use chance_of_files_core::{Health, McpServer, StateStore};
use chance_of_files_pcloud::PcloudStorage;
use chance_of_files_rclone::RcloneStorage;
use chance_of_files_server::backend::AnyStorage;
use chance_of_files_server::config::{self, Backend, DEFAULT_CONFIG_PATH};
use chance_of_files_server::links::{LinkServer, housekeeping};
use chance_of_files_server::state::State;
use chance_of_files_server::{App, health_loop, router};
use tracing_subscriber::EnvFilter;

const USAGE: &str = "usage: chance-of-files [--config PATH]\n\nSee config.example.toml for the \
                     file; INTERNAL_TOKEN, PCLOUD_TOKEN or RC_PASS, and LINK_KEY come from the environment.";

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_current_span(false)
        .with_span_list(false)
        .with_target(false)
        .with_writer(std::io::stdout)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config_path = match config_path(std::env::args().skip(1)) {
        Ok(Some(path)) => path,
        Ok(None) => return ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let settings = match config::load(&config_path, &|name| std::env::var(name).ok()) {
        Ok(settings) => settings,
        Err(message) => {
            tracing::error!(error = %message, "can't start: bad configuration");
            return ExitCode::from(78);
        }
    };
    for key in &settings.unknown_keys {
        tracing::warn!(key = %key, "unknown config key ignored");
    }
    if settings.internal_token.len() < 32 {
        tracing::warn!("INTERNAL_TOKEN is shorter than 32 characters; use a long random value");
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            tracing::error!(error = %e, "can't start the async runtime");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(serve(settings)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            tracing::error!(error = %message, "stopped");
            ExitCode::FAILURE
        }
    }
}

/// The config file from the arguments or the environment; `None` after `--help`/`--version`.
fn config_path(mut args: impl Iterator<Item = String>) -> Result<Option<PathBuf>, String> {
    let mut path = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("chance-of-files {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "--config" => path = Some(args.next().ok_or("--config needs a path")?),
            other => match other.strip_prefix("--config=") {
                Some(value) => path = Some(value.to_owned()),
                None => return Err(format!("unknown argument {other:?}")),
            },
        }
    }
    let path = path
        .or_else(|| std::env::var("CHANCE_OF_FILES_CONFIG").ok())
        .filter(|p| !p.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_CONFIG_PATH.to_owned());
    Ok(Some(PathBuf::from(path)))
}

async fn serve(settings: config::Settings) -> Result<(), String> {
    // Jobs, links and the audit log; without it the server is read-only, as v0.3 was.
    let state = match &settings.state_dir {
        Some(dir) => {
            let staging = settings
                .staging
                .clone()
                .unwrap_or_else(|| dir.join("staging"));
            match State::open(dir, &staging) {
                Ok(state) => Some(Arc::new(state)),
                Err(e) => {
                    tracing::error!(error = %e, "can't open state.db; writes and links are off");
                    None
                }
            }
        }
        None => {
            tracing::warn!("no [server] state_dir: writes and links are off");
            None
        }
    };
    let mut watch = false;
    let storage = Arc::new(match settings.backend {
        Backend::Rclone(config) => AnyStorage::Rclone(RcloneStorage::new(config)?),
        Backend::Pcloud { config, watch: w } => {
            watch = w;
            AnyStorage::Pcloud(PcloudStorage::new(config)?)
        }
    });
    let fs = storage.describe();
    let health = Arc::new(Health::new());
    let mut mcp = McpServer::new(storage.clone(), settings.core)
        .with_policy(settings.policy.clone())
        .with_health(health.clone());
    if let Some(state) = &state {
        mcp = mcp.with_state(state.clone() as Arc<dyn StateStore>);
    }
    let mut link_server = None;
    match (&state, settings.links) {
        (Some(state), Some(links)) => {
            mcp = mcp.with_links(links.clone());
            link_server = Some(LinkServer::new(state.clone(), links));
        }
        (_, _) => {
            let why = settings
                .links_off
                .as_deref()
                .unwrap_or("off: no state database");
            tracing::warn!(reason = %why, "links are off");
        }
    }

    // Without a usable index the server still works, live, as v0.2 did.
    let mut indexer = None;
    let mut index_handle = None;
    match settings.index {
        None if settings.index_needs_dir => tracing::warn!(
            "the index is off: neither [index].dir nor [server].state_dir is set, so there is \
             nowhere to keep it; every tool asks the backend directly and the audit tools are \
             missing"
        ),
        None => tracing::info!("the index is turned off; every tool asks the backend directly"),
        Some(config) => {
            let dir = config.dir.display().to_string();
            let roots: Vec<String> = config.roots.iter().map(|r| r.path.clone()).collect();
            match chance_of_files_index::open(
                config,
                settings.policy,
                health.clone(),
                storage.clone(),
            ) {
                Ok((handle, background)) => {
                    tracing::info!(dir = %dir, ?roots, "index open");
                    index_handle = Some(handle.clone());
                    mcp = mcp.with_index(handle);
                    indexer = Some(background);
                }
                Err(e) => {
                    tracing::error!(dir = %dir, error = %e, "can't open the index; serving without it");
                }
            }
        }
    }
    let mut app = App::new(mcp, settings.internal_token, settings.max_body_bytes);
    if let Some(links) = link_server {
        app = app.with_links(links);
    }
    let app = Arc::new(app);

    // rclone may start after us in the pod, and pCloud may be unreachable for a while: the
    // backend is asked until it answers, and only then do health checks and walks start.
    let probe = app.clone();
    let health_every = settings.health_every;
    tokio::spawn(async move {
        let mut wait = std::time::Duration::from_secs(1);
        loop {
            match probe.mcp.storage().ready().await {
                Ok(caps) => {
                    let hashes: Vec<&str> = caps.hashes.iter().map(|h| h.name()).collect();
                    tracing::info!(remote = %fs, ?hashes, dir_move = caps.server_dir_move, "storage is up");
                    break;
                }
                Err(e) => {
                    tracing::warn!(remote = %fs, error = %e, "storage not reachable yet");
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(std::time::Duration::from_secs(60));
                }
            }
        }
        tokio::spawn(health_loop(
            probe.mcp.storage().clone(),
            probe.mcp.health().clone(),
            health_every,
        ));
        tokio::spawn(jobs_loop(probe.clone()));
        tokio::spawn(housekeeping(probe.clone()));
        match index_handle {
            Some(index) if watch => {
                tokio::spawn(chance_of_files_server::watch::follow(
                    probe.mcp.storage().clone(),
                    index,
                ));
            }
            _ => {}
        }
        if let Some(indexer) = indexer {
            indexer.run().await;
        }
    });

    let listener = tokio::net::TcpListener::bind(settings.listen)
        .await
        .map_err(|e| format!("can't listen on {}: {e}", settings.listen))?;
    tracing::info!(
        listen = %settings.listen,
        version = env!("CARGO_PKG_VERSION"),
        "chance-of-files listening"
    );
    axum::serve(listener, router(app))
        .with_graceful_shutdown(shutdown())
        .await
        .map_err(|e| format!("server error: {e}"))?;
    tracing::info!("shut down");
    Ok(())
}

/// Follows async folder jobs to the end, so the index learns about them even if nobody asks
/// job_status. Checking for running jobs is one query on state.db; the backend is asked only
/// about jobs that run.
async fn jobs_loop(app: Arc<App<Arc<AnyStorage>>>) {
    let Some(state) = app.mcp.state().cloned() else {
        return;
    };
    loop {
        chance_of_files_core::writes::poll_jobs(app.mcp.storage(), &state, app.mcp.index()).await;
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

/// Resolves on SIGTERM (Kubernetes stopping the pod) or Ctrl-C.
async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = term => {},
    }
    tracing::info!("shutting down");
}
