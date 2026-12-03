//! HTTP layer (axum): addon manifest, health, status API, actions, UI.

pub mod api;
pub mod catalog;
pub mod ui;

use std::sync::{Arc, Mutex};
use std::time::Instant;

use axum::Router;
use axum::extract::Request;
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use tokio::sync::broadcast;
use tower_http::compression::{CompressionLayer, CompressionLevel, predicate::SizeAbove};
use tower_http::cors::CorsLayer;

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

/// The external base URL (no trailing slash): `base_url` if set, else
/// `http://{host}:{port}` (direct access). Used to build the absolute URLs
/// (the install/configure URLs + the manifest logo) that the user's browser
/// must reach — not just the daemon's bind address.
pub fn base_url(cfg: &Config) -> String {
    match &cfg.base_url {
        Some(b) if !b.is_empty() => b.trim_end_matches('/').to_string(),
        _ => format!("http://{}:{}", cfg.host, cfg.port),
    }
}

/// Trace-level logging for every incoming HTTP request: one line per response
/// with method + URI + status + elapsed. `/api/log` and `/api/status` are
/// polled constantly by the UI, so they are skipped.
async fn trace_request(req: Request, next: Next) -> Response {
    if req.uri().path() == "/api/log" || req.uri().path() == "/api/status" {
        return next.run(req).await;
    }

    let method = req.method().clone();
    let uri = req.uri().clone();
    let start = std::time::Instant::now();

    let res = next.run(req).await;

    tracing::trace!(
        method = %method,
        uri = %uri,
        status = res.status().as_u16(),
        elapsed_ms = start.elapsed().as_millis() as u64,
        "http response"
    );

    res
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
        .route("/tmdb-logo.svg", get(ui::tmdb_logo))
        .route("/configure", get(ui::configure))
        .route("/catalog/movie/{*path}", get(catalog::catalog))
        // Per-user config: the `/{token}/` prefix is a short token (the
        // `user_configs` PK); the manifest + catalogs are built from that
        // token's stored config (built-in four + the user's shelves).
        .route("/{token}/manifest.json", get(ui::manifest_token))
        .route(
            "/{token}/catalog/movie/{*path}",
            get(catalog::catalog_token),
        )
        .route("/{token}/configure", get(ui::configure))
        .route("/healthz", get(api::healthz))
        .route("/api/status", get(api::status))
        .route("/api/search", get(catalog::search))
        .route("/api/config", get(api::get_config).post(api::save_config))
        .route("/api/runs", get(api::runs))
        .route("/api/log", get(api::log_tail))
        .route("/api/actions/force-seed", post(api::force_seed))
        .route("/api/actions/start-crawl", post(api::start_crawl))
        .route("/api/actions/force-cdc", post(api::force_cdc))
        .route("/api/actions/pause", post(api::pause))
        .route("/api/actions/resume", post(api::resume))
        .layer(middleware::from_fn(trace_request))
        .layer(CorsLayer::permissive())
        // Full response compression (gzip/brotli/deflate/zstd), following the
        // pattern used by reth and GreptimeDB: fastest level, and only for
        // bodies > 1 KiB (compressing tiny responses costs more than sending
        // them raw). The client's `Accept-Encoding` picks the algorithm.
        .layer(
            CompressionLayer::new()
                .gzip(true)
                .br(true)
                .deflate(true)
                .zstd(true)
                .quality(CompressionLevel::Fastest)
                .compress_when(SizeAbove::new(1024)),
        )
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
