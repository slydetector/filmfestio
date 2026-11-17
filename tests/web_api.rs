//! I5: web surface — healthz probe (200/503), status payload shape,
//! runs/log endpoints, force-seed actions (202/400/409), pause/resume,
//! embedded UI + manifest.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{Stub, gz_bytes, resp, seed_rows};
use filmfest::config::Config;
use filmfest::state::{Daemon, Mode};
use filmfest::store::Store;
use filmfest::web::AppState;
use filmfest::web::router;
use jiff::civil::Date;
use serde_json::Value;
use tower::util::ServiceExt;

fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

fn test_cfg(dir: &Path) -> Config {
    Config {
        tmdb_api_key: "k".into(),
        port: 0,
        host: "0.0.0.0".into(),
        data_dir: dir.to_path_buf(),
        max_seed_records: None,
    }
}

async fn make_app(dir: &Path, seed_base: String) -> AppState {
    let cfg = test_cfg(dir);
    let store = Store::init(&cfg, None).await.unwrap();
    let daemon = Daemon::new(Arc::new(store), seed_base);
    AppState::new(daemon, filmfest::log::init(), Arc::new(cfg))
}

async fn get(app: &AppState, uri: &str) -> (StatusCode, Value) {
    let res = router(app.clone())
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let st = res.status();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        st,
        serde_json::from_slice(&body)
            .unwrap_or(Value::String(String::from_utf8_lossy(&body).into())),
    )
}

async fn post(app: &AppState, uri: &str, body: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = router(app.clone()).oneshot(req).await.unwrap();
    let st = res.status();
    let b = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        st,
        serde_json::from_slice(&b).unwrap_or(Value::String(String::from_utf8_lossy(&b).into())),
    )
}

/// Wait until the daemon leaves Seeding (a spawned seed run finished).
async fn settle(app: &AppState) {
    for _ in 0..100 {
        if app.daemon.mode() == Mode::Steady {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("daemon did not return to steady");
}

#[tokio::test]
async fn healthz_reports_state_and_db() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    let (st, v) = get(&app, "/healthz").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["state"], "steady");
    assert_eq!(v["db"], "ok");
}

#[tokio::test]
async fn healthz_503_when_pool_unreachable() {
    // I5.1: inject a pool failure (closed pool), not an unlinked DB file.
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    app.daemon.store().close().await.unwrap();
    let (st, v) = get(&app, "/healthz").await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(v["db"], "error");
}

#[tokio::test]
async fn status_payload_shape() {
    // I5.2: every documented field present with the documented type,
    // after a real ingest.
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    let date = d(2026, 11, 15);
    seed_rows(app.daemon.store(), date, &[1, 2, 3]).await;

    let (st, v) = get(&app, "/api/status").await;
    assert_eq!(st, StatusCode::OK);

    assert_eq!(v["state"], "steady");
    assert!(!v["daemon_started_at"].as_str().unwrap().is_empty());
    assert!(v["uptime_s"].is_u64());

    let seed = &v["seed"];
    assert_eq!(seed["date"], "2026-11-15");
    assert!(
        seed["file"]
            .as_str()
            .unwrap()
            .contains("movie_ids_11_15_2026.json.gz")
    );
    assert_eq!(seed["row_count"], 3);
    assert!(seed["ingested_at"].as_str().is_some());

    let corpus = &v["corpus"];
    assert_eq!(corpus["movies_ok"], 0);
    assert_eq!(corpus["movies_not_found"], 0);
    assert_eq!(corpus["failures"], 0);
    assert_eq!(corpus["seed_ids"], 3);
    assert!(corpus["db_size_bytes"].as_u64().unwrap() > 0);

    let runs = v["last_runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["kind"], "seed");
    assert_eq!(runs[0]["detail"]["status"], "ok");
    assert!(v["progress"].is_null()); // not seeding
}

#[tokio::test]
async fn force_seed_accepts_and_completes() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    let body = "{\"id\":10,\"original_title\":\"A\",\"popularity\":1.5}\n{\"id\":11,\"original_title\":\"B\",\"popularity\":2.5}";
    stub.set(
        "/p/exports/movie_ids_11_15_2026.json.gz",
        vec![resp(200, &gz_bytes(body.as_bytes()))],
    )
    .await;
    let app = make_app(dir.path(), stub.base()).await;

    let (st, v) = post(&app, "/api/actions/force-seed", "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(v["run"]["state"], "seeding");

    settle(&app).await;
    let (_, v) = get(&app, "/api/status").await;
    assert_eq!(v["seed"]["date"], "2026-11-15");
    assert_eq!(v["seed"]["row_count"], 2);
    assert_eq!(v["last_runs"][0]["detail"]["status"], "ok");
}

#[tokio::test]
async fn force_seed_409_while_seeding() {
    // Single-flight: already Seeding (held by another run) → 409.
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    app.daemon.begin_seed().await.unwrap();
    let (st, v) = post(&app, "/api/actions/force-seed", "{}").await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(v["state"], "seeding");
    app.daemon.end_seed().await;
}

#[tokio::test]
async fn pause_resume_and_409_while_paused() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;

    let (st, v) = post(&app, "/api/actions/pause", "{}").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["state"], "paused");
    let (_, s) = get(&app, "/api/status").await;
    assert_eq!(s["state"], "paused");

    let (st, v) = post(&app, "/api/actions/force-seed", "{}").await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(v["state"], "paused");

    let (st, v) = post(&app, "/api/actions/resume", "{}").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["state"], "steady");
    let (_, s) = get(&app, "/api/status").await;
    assert_eq!(s["state"], "steady");
}

#[tokio::test]
async fn force_seed_400_on_bad_date() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    let (st, v) = post(&app, "/api/actions/force-seed", r#"{"date":"nope"}"#).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(v["error"].as_str().unwrap().contains("invalid date"));
}

#[tokio::test]
async fn runs_endpoint_returns_rows() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    seed_rows(app.daemon.store(), d(2026, 11, 15), &[1, 2]).await;

    let (st, v) = get(&app, "/api/runs?limit=2").await;
    assert_eq!(st, StatusCode::OK);
    let runs = v["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["kind"], "seed");
    assert_eq!(runs[0]["ids"], 2);
}

#[tokio::test]
async fn log_endpoint_returns_ring_tail() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    {
        let mut ring = app.ring.lock().unwrap();
        ring.push_back("MARKER-XYZ-123".into());
    }
    let (st, v) = get(&app, "/api/log?lines=5").await;
    assert_eq!(st, StatusCode::OK);
    let joined: String = v["lines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l.as_str().unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(joined.contains("MARKER-XYZ-123"));
}

#[tokio::test]
async fn ui_index_and_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;

    let res = router(app.clone())
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let html = String::from_utf8_lossy(&body);
    assert!(html.contains("filmfestd"));
    assert!(html.contains("/api/status"));

    let (st, v) = get(&app, "/manifest.json").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["id"], "community.filmfest");
    assert_eq!(v["types"][0], "movie");
}
