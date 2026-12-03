//! Addon manifest + embedded UI (zero external assets).

use axum::Json;
use axum::extract::{Path, State};
use axum::http::header;
use axum::response::{Html, IntoResponse};
use serde_json::{Value, json};

use super::AppState;
use super::catalog;

pub const ADDON_ID: &str = catalog::ADDON_ID;

/// AIOStreams addon manifest (served at `/manifest.json`; the UI owns `/`).
/// The built-in four festival catalogs, each with its premiere-year `genre`
/// options (no config prefix → no user shelves).
pub async fn manifest(State(state): State<AppState>) -> Json<Value> {
    manifest_json(&state, &catalog::UserConfig::default()).await
}

/// The manifest with a `/{token}/` prefix: the built-in four plus the config's
/// shelves (looked up in the DB by token).
pub async fn manifest_token(
    State(state): State<AppState>,
    Path(token): Path<String>,
) -> Json<Value> {
    let user_config = catalog::load_user_config(&state, &token).await;
    manifest_json(&state, &user_config).await
}

/// Build the manifest JSON for a given (decoded) user config.
async fn manifest_json(state: &AppState, config: &catalog::UserConfig) -> Json<Value> {
    let pool = state.daemon.store().pool();
    let catalogs = catalog::manifest_catalogs(&pool, state.cfg.catalog_page_size, config).await;
    Json(json!({
        "id": ADDON_ID,
        "version": env!("CARGO_PKG_VERSION"),
        "name": "Film Festival Catalog",
        "description": "International film festival catalogs",
        "logo": format!("{}/logo.png", super::base_url(&state.cfg)),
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
        // AIOStreams shows a Reconfigure (gear) button in the My Addons list
        // when `configurable` is true; it opens `<manifest-url>/configure`
        // (swapping `/manifest.json` → `/configure`) in a new tab. The built-in
        // catalogs work without a config, so it isn't required.
        "behaviorHints": { "configurable": true, "configurationRequired": false },
        "catalogs": catalogs
    }))
}

/// The embedded dashboard (polled live from this daemon).
pub async fn index() -> impl IntoResponse {
    Html(include_str!("../../assets/index.html"))
}

/// The configure page (served at `/configure` and `/{token}/configure`): try a
/// search term, preview it, name it into a shelf, Save, and get the install URL.
pub async fn configure() -> impl IntoResponse {
    Html(include_str!("../../assets/configure.html"))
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

/// The TMDB attribution logo (an embedded SVG, served at `/tmdb-logo.svg`).
pub async fn tmdb_logo() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("image/svg+xml"),
        )],
        include_bytes!("../../assets/tmdb-logo.svg"),
    )
}
