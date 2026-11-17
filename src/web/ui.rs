//! Addon manifest + embedded UI (zero external assets).

use axum::Json;
use axum::extract::State;
use axum::response::{Html, IntoResponse};
use serde_json::{Value, json};

use super::AppState;

pub const ADDON_ID: &str = "community.filmfest";

/// AIOStreams addon manifest (served at `/manifest.json`; the UI owns `/`).
pub async fn manifest(State(state): State<AppState>) -> Json<Value> {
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

/// The embedded dashboard (polled live from this daemon).
pub async fn index() -> impl IntoResponse {
    Html(include_str!("../../assets/index.html"))
}
