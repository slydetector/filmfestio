//! Web surface — healthz probe (200/503), status payload shape,
//! runs/log endpoints, force-seed actions (202/400/409), pause/resume,
//! embedded UI + manifest.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{Stub, gz_bytes, resp, seed_rows};

use filmfestio::config::Config;
use filmfestio::state::{CrawlConfig, Daemon, Mode};
use filmfestio::store::Store;
use filmfestio::tmdb::TmdbClient;
use filmfestio::web::AppState;
use filmfestio::web::router;
use jiff::civil::Date;
use serde_json::Value;
use tower::util::ServiceExt;

fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

fn test_cfg(dir: &Path) -> Config {
    Config {
        data_dir: dir.to_path_buf(),
        ..Config::default()
    }
}

async fn make_app(dir: &Path, seed_base: String) -> AppState {
    let cfg = test_cfg(dir);
    let store = Store::init(&cfg, None).await.unwrap();
    let tmdb = Arc::new(TmdbClient::with_base(&seed_base, "k"));
    let crawl = CrawlConfig {
        rps: 100,
        workers: 4,
        retries: 1,
        progress_interval: Duration::ZERO,
        crawl_limit: None,
        cache_url: None,
    };
    let daemon = Daemon::new(Arc::new(store), seed_base, tmdb, crawl, Duration::ZERO);
    AppState::new(daemon, filmfestio::log::init(), Arc::new(cfg))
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
    // Inject a pool failure (closed pool), not an unlinked DB file.
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    app.daemon.store().close().await.unwrap();
    let (st, v) = get(&app, "/healthz").await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(v["db"], "error");
}

#[tokio::test]
async fn status_payload_shape() {
    // Every documented field present with the documented type,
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
    assert_eq!(corpus["unfetched"], 3);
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
    assert!(html.contains("filmfestio"));
    assert!(html.contains("/api/status"));

    let (st, v) = get(&app, "/manifest.json").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["id"], "filmfestio");
    assert_eq!(v["types"][0], "movie");
}

/// `/logo.png` serves the embedded logo (200, `image/png`, non-empty).
#[tokio::test]
async fn logo_serves_png() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    let res = router(app.clone())
        .oneshot(
            Request::builder()
                .uri("/logo.png")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["content-type"], "image/png");
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(body.len() > 100, "logo png is non-trivial");
    assert!(body.starts_with(b"\x89PNG"), "body is a PNG");
}

// ── start-crawl orchestration ──────────────────────────────────────

const CRAWL_FIXTURE: &str = include_str!("fixtures/minotaur_848700.json");
const CRAWL_MOVIE_ID: i64 = 848700;

fn crawl_path(id: i64) -> String {
    format!("/movie/{id}?language=en-US&append_to_response=release_dates&api_key=k")
}

#[derive(sqlx::FromRow)]
struct CrawlRunRow {
    ids: Option<i64>,
    upserts: Option<i64>,
    not_found: Option<i64>,
    failures: Option<i64>,
    detail: Option<String>,
}

/// Poll until a `kind='crawl'` run row exists, then return it.
async fn wait_crawl_run(app: &AppState) -> CrawlRunRow {
    let pool = app.daemon.store().pool();
    for _ in 0..300 {
        if let Some(r) = sqlx::query_as::<_, CrawlRunRow>(
            "SELECT ids, upserts, not_found, failures, detail \
             FROM tmdb_runs WHERE kind = 'crawl' ORDER BY id DESC LIMIT 1",
        )
        .fetch_optional(&pool)
        .await
        .unwrap()
        {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no kind='crawl' run row within timeout");
}

/// A full start-crawl ends with a correct run row + app_state rollups.
#[tokio::test]
async fn start_crawl_records_run_row_and_rollups() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    stub.set("/configuration?api_key=k", vec![resp(200, b"{}")])
        .await;
    stub.set(
        &crawl_path(CRAWL_MOVIE_ID),
        vec![resp(200, CRAWL_FIXTURE.as_bytes())],
    )
    .await;
    let app = make_app(dir.path(), format!("http://{}", stub.addr)).await;

    seed_rows(app.daemon.store(), d(2026, 11, 15), &[CRAWL_MOVIE_ID]).await;
    let (st, _) = post(&app, "/api/actions/start-crawl", "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);

    let run = wait_crawl_run(&app).await;
    assert_eq!(run.ids, Some(1));
    assert_eq!(run.upserts, Some(1));
    assert_eq!(run.not_found, Some(0));
    assert_eq!(run.failures, Some(0));

    let (movies, fin): (i64, Option<String>) =
        sqlx::query_as("SELECT movies_ok, crawl_finished_at FROM app_state WHERE id = 1")
            .fetch_one(&app.daemon.store().pool())
            .await
            .unwrap();
    assert_eq!(movies, 1, "rollup movies_ok reflects the crawl");
    assert!(fin.is_some(), "rollup crawl_finished_at set");
}

/// A completed crawl bootstraps the CDC cursor (`cdc_processed_through` →
/// yesterday) when unset, and never rewinds it on a re-crawl (a CDC run may have
/// advanced it past yesterday).
#[tokio::test]
async fn start_crawl_bootstraps_cdc_cursor_without_rewind() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    stub.set("/configuration?api_key=k", vec![resp(200, b"{}")])
        .await;
    // Two 200s so both the first crawl and the re-crawl fetch the movie.
    stub.set(
        &crawl_path(CRAWL_MOVIE_ID),
        vec![
            resp(200, CRAWL_FIXTURE.as_bytes()),
            resp(200, CRAWL_FIXTURE.as_bytes()),
        ],
    )
    .await;
    let app = make_app(dir.path(), format!("http://{}", stub.addr)).await;
    let pool = app.daemon.store().pool();
    // First crawl (fresh db, cursor NULL) → bootstraps the cursor to yesterday.
    seed_rows(app.daemon.store(), d(2026, 11, 15), &[CRAWL_MOVIE_ID]).await;
    assert_eq!(
        post(&app, "/api/actions/start-crawl", "{}").await.0,
        StatusCode::ACCEPTED
    );
    wait_crawl_run(&app).await;
    // end_crawl (mode→Steady) runs *after* record_crawl commits the run row, so
    // settle before the follow-up start-crawl (a Crawl-mode daemon returns 409).
    settle(&app).await;

    // Derive "yesterday" from the crawl's own clock (the run row's
    // finished_at), not the test's wall clock, so a midnight boundary between
    // the two can't make the expected and actual dates disagree.
    let finished_at: String = sqlx::query_scalar(
        "SELECT finished_at FROM tmdb_runs WHERE kind = 'crawl' ORDER BY id DESC LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let crawl_day = finished_at
        .parse::<jiff::Timestamp>()
        .unwrap()
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .date();
    let yesterday = (crawl_day - jiff::Span::new().days(1)).to_string();
    let cur: Option<String> =
        sqlx::query_scalar("SELECT cdc_processed_through FROM app_state WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        cur.as_deref(),
        Some(yesterday.as_str()),
        "first crawl bootstraps the CDC cursor to yesterday"
    );

    // Simulate CDC having advanced the cursor past yesterday; a re-crawl must not rewind it.
    let advanced = (crawl_day + jiff::Span::new().days(5)).to_string();
    sqlx::query("UPDATE app_state SET cdc_processed_through = ?1 WHERE id = 1")
        .bind(&advanced)
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(
        post(&app, "/api/actions/start-crawl", "{}").await.0,
        StatusCode::ACCEPTED
    );
    wait_crawl_run(&app).await;
    settle(&app).await;

    let cur2: Option<String> =
        sqlx::query_scalar("SELECT cdc_processed_through FROM app_state WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        cur2.as_deref(),
        Some(advanced.as_str()),
        "a re-crawl does not rewind an advanced cursor"
    );
}

/// A per-run `limit` caps the number of items planned/fetched.
#[tokio::test]
async fn start_crawl_respects_limit() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    stub.set("/configuration?api_key=k", vec![resp(200, b"{}")])
        .await;
    for id in [CRAWL_MOVIE_ID, 11, 12] {
        stub.set(&crawl_path(id), vec![resp(200, CRAWL_FIXTURE.as_bytes())])
            .await;
    }
    let app = make_app(dir.path(), format!("http://{}", stub.addr)).await;

    seed_rows(
        app.daemon.store(),
        d(2026, 11, 15),
        &[CRAWL_MOVIE_ID, 11, 12],
    )
    .await;
    let (st, _) = post(&app, "/api/actions/start-crawl", r#"{"limit": 2}"#).await;
    assert_eq!(st, StatusCode::ACCEPTED);

    let run = wait_crawl_run(&app).await;
    assert_eq!(run.ids, Some(2), "limit caps the planned list");
}

/// A bad key (failing /configuration) → no crawl, run row status failed,
/// rollups unchanged.
#[tokio::test]
async fn start_crawl_bad_key_fails_run() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    stub.set("/configuration?api_key=k", vec![resp(401, b"{}")])
        .await;
    let app = make_app(dir.path(), format!("http://{}", stub.addr)).await;

    seed_rows(app.daemon.store(), d(2026, 11, 15), &[CRAWL_MOVIE_ID]).await;
    let (st, _) = post(&app, "/api/actions/start-crawl", "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);

    let run = wait_crawl_run(&app).await;
    let detail: serde_json::Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["status"], "failed");
    let movies: i64 = sqlx::query_scalar("SELECT movies_ok FROM app_state WHERE id = 1")
        .fetch_one(&app.daemon.store().pool())
        .await
        .unwrap();
    assert_eq!(movies, 0, "no movies written, rollups unchanged");
}

/// start-crawl while Paused → 409.
#[tokio::test]
async fn start_crawl_409_when_paused() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path(), "http://127.0.0.1:1/p/exports/".into()).await;
    let (st, _) = post(&app, "/api/actions/pause", "{}").await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = post(&app, "/api/actions/start-crawl", "{}").await;
    assert_eq!(st, StatusCode::CONFLICT);
}
