//! HTTP layer (axum): addon manifest, health, status API, actions, UI.

pub mod api;
pub mod catalog;
pub mod ui;

use std::sync::{Arc, Mutex};
use std::time::Instant;

use axum::Router;
use axum::routing::{get, post};
use tokio::sync::broadcast;

use crate::config::Config;
use crate::log::Ring;
use crate::state::Daemon;
use crate::store::writer::Progress;

/// Per-request state shared by all handlers.
#[derive(Clone)]
pub struct AppState {
    pub daemon: Arc<Daemon>,
    pub ring: Ring,
    pub cfg: Arc<Config>,
    pub started: Instant,
    /// Latest writer progress (updated by the progress task at startup).
    pub progress: Arc<Mutex<Option<Progress>>>,
}

impl AppState {
    /// Build per-request state (the progress cache starts empty).
    pub fn new(daemon: Arc<Daemon>, ring: Ring, cfg: Arc<Config>) -> Self {
        Self {
            daemon,
            ring,
            cfg,
            started: Instant::now(),
            progress: Arc::new(Mutex::new(None)),
        }
    }
}

/// The single axum router (UI + manifest + health + API + actions).
pub fn router(state: AppState) -> Router {
    let mut rx = state.daemon.store().progress_subscriber();
    let cache = state.progress.clone();
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(p) => {
                    *cache.lock().unwrap() = Some(p);
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Router::new()
        .route("/", get(ui::index))
        .route("/manifest.json", get(ui::manifest))
        .route("/logo.png", get(ui::logo))
        .route("/catalog/movie/{*path}", get(catalog::catalog))
        .route("/healthz", get(api::healthz))
        .route("/api/status", get(api::status))
        .route("/api/runs", get(api::runs))
        .route("/api/log", get(api::log_tail))
        .route("/api/actions/force-seed", post(api::force_seed))
        .route("/api/actions/start-crawl", post(api::start_crawl))
        .route("/api/actions/force-cdc", post(api::force_cdc))
        .route("/api/actions/pause", post(api::pause))
        .route("/api/actions/resume", post(api::resume))
        .with_state(state)
}

/// Bind and serve until the listener closes (dropped on shutdown).
pub async fn run(state: AppState) -> Result<(), Box<dyn std::error::Error>> {
    let addr = format!("{}:{}", state.cfg.host, state.cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!(%addr, pid = std::process::id(), "listening");
    axum::serve(listener, router(state)).await?;
    Ok(())
}
