//! HTTP layer (axum). I1: manifest + healthz. I5 adds catalog/search/log.

use std::sync::Arc;
use std::time::Instant;

use axum::{Json, Router, extract::State, routing::get};
use serde_json::json;

use crate::config::Config;
use crate::log::Ring;
use crate::store::Store;

pub const ADDON_ID: &str = "community.filmfest";

#[derive(Clone)]
pub struct AppState {
    // Used from I5 (catalog/search/log endpoints); unused in I1.
    #[allow(dead_code)]
    pub store: Arc<Store>,
    #[allow(dead_code)]
    pub ring: Ring,
    pub started: Instant,
    pub cfg: Arc<Config>,
}

async fn manifest(State(state): State<AppState>) -> Json<serde_json::Value> {
    Json(json!({
        "id": ADDON_ID,
        "version": env!("CARGO_PKG_VERSION"),
        "name": "Film Festival Catalog",
        "description": "International film festival catalogs",
        "logo": format!("http://{}:{}/logo.png", state.cfg.host, state.cfg.port),
        "background": null,
        "resources": [
            {
                "name": "catalog",
                "types": ["movie"],
                "idFromTypes": ["movie"],
                "idFromItems": ["movie"],
            }
        ],
        "types": ["movie"],
        "catalogs": [
            {
                "type": "movie",
                "id": format!("{ADDON_ID}.festival"),
                "name": "Film Festivals"
            }
        ]
    }))
}

async fn healthz(State(state): State<AppState>) -> Json<serde_json::Value> {
    Json(json!({
        "status": "ok",
        "uptime_secs": state.started.elapsed().as_secs(),
        "pid": std::process::id(),
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(manifest))
        .route("/healthz", get(healthz))
        .with_state(state)
}

pub async fn run(state: AppState) -> Result<(), Box<dyn std::error::Error>> {
    let addr = format!("{}:{}", state.cfg.host, state.cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!(%addr, pid = std::process::id(), "listening");
    axum::serve(listener, router(state)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::util::ServiceExt;

    async fn test_state() -> AppState {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            tmdb_api_key: "k".into(),
            port: 7000,
            host: "127.0.0.1".into(),
            data_dir: dir.path().to_path_buf(),
            max_seed_records: None,
        };
        let store = Store::init(&cfg, cfg.max_seed_records).await.unwrap();
        AppState {
            store: Arc::new(store),
            ring: Arc::new(std::sync::Mutex::new(Default::default())),
            started: Instant::now(),
            cfg: Arc::new(cfg),
        }
    }

    #[tokio::test]
    async fn manifest_endpoint() {
        let app = router(test_state().await);
        let res = app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["id"], ADDON_ID);
        assert_eq!(v["types"][0], "movie");
    }

    #[tokio::test]
    async fn healthz_endpoint() {
        let app = router(test_state().await);
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["status"], "ok");
        assert!(v["pid"].is_u64());
    }
}
