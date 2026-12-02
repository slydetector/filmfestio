//! Addon manifest + embedded UI (zero external assets).

use axum::Json;
use axum::extract::State;
use axum::http::header;
use axum::response::{Html, IntoResponse};
use serde_json::{Value, json};

use super::AppState;
use super::catalog;

pub const ADDON_ID: &str = catalog::ADDON_ID;

/// AIOStreams addon manifest (served at `/manifest.json`; the UI owns `/`).
/// The four festival catalogs, each with its premiere-year `genre` options.
pub async fn manifest(State(state): State<AppState>) -> Json<Value> {
    let pool = state.daemon.store().pool();
    let catalogs = catalog::manifest_catalogs(&pool, state.cfg.catalog_page_size).await;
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
        "idPrefixes": ["tmdb:"],
        "catalogs": catalogs
    }))
}

/// The embedded dashboard (polled live from this daemon).
pub async fn index() -> impl IntoResponse {
    Html(include_str!("../../assets/index.html"))
}

/// The addon logo (an embedded PNG, served at `/logo.png`).
pub async fn logo() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("image/png"),
        )],
        include_bytes!("../../assets/logo.png"),
    )
}
