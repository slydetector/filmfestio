//! `/api/*` handlers: status, runs, log, actions.

use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json as JsonResponse, Response};
use jiff::Timestamp;
use jiff::civil::Date;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::SqlitePool;
use std::str::FromStr;

use crate::log::{self, RING_SIZE};

use super::AppState;

/// `SELECT 1` probe on the read pool (503 when it fails).
pub async fn db_probe(pool: &SqlitePool) -> bool {
    sqlx::query_scalar::<_, i64>("SELECT 1")
        .fetch_one(pool)
        .await
        .is_ok()
}

/// JSON error response (small enough for `Result<_, E>` return positions).
#[derive(Debug)]
pub(crate) struct ApiError(StatusCode, Value);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut r = JsonResponse(self.1).into_response();
        *r.status_mut() = self.0;
        r
    }
}

fn json_err(status: StatusCode, body: Value) -> ApiError {
    ApiError(status, body)
}

pub(crate) async fn healthz(State(s): State<AppState>) -> Response {
    let state = s.daemon.mode().as_str();
    let db_ok = db_probe(&s.daemon.store().pool()).await;
    let body = JsonResponse(json!({ "state": state, "db": if db_ok { "ok" } else { "error" } }));
    let mut r = body.into_response();
    if !db_ok {
        *r.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    }
    r
}

/// One JSON document: state, daemon, seed, corpus, last runs, progress.
pub(crate) async fn status(State(s): State<AppState>) -> JsonResponse<Value> {
    let pool = s.daemon.store().pool();

    let (daemon_started_at, seed) = seed_block(&pool).await;
    let corpus = corpus_block(&s).await;
    let runs = last_runs(&pool, 10).await;
    let progress = if s.daemon.mode() == crate::state::Mode::Seeding {
        s.progress.lock().unwrap().clone()
    } else {
        None
    };

    JsonResponse(json!({
        "state": s.daemon.mode().as_str(),
        "daemon_started_at": daemon_started_at,
        "uptime_s": s.started.elapsed().as_secs(),
        "seed": seed,
        "corpus": corpus,
        "last_runs": runs,
        "progress": progress.map(|p| json!({ "phase": p.phase, "done": p.done, "total": p.total })),
        "crawl": crawl_block(&s).await,
    }))
}

/// The live crawl progress block for `/api/status` (null when not crawling):
/// `done/total`, rate, eta, and the ok/not_found/failed tallies.
async fn crawl_block(s: &AppState) -> Value {
    let Some(p) = s.daemon.crawl_progress() else {
        return Value::Null;
    };
    let done = p.done();
    let total = p.total();
    let elapsed = ((Timestamp::now() - p.started_at()).as_millis() as f64 / 1000.0).max(1e-9);
    let rate = done as f64 / elapsed;
    let eta = if rate > 0.0 {
        (total - done) as f64 / rate
    } else {
        0.0
    };
    json!({
        "done": done, "total": total, "rate": rate, "eta": eta,
        "failures": p.failed(), "not_found": p.not_found(), "not_cached": p.not_cached(), "ok": p.ok(),
        "rate_limited": p.rate_limited(),
    })
}

#[derive(sqlx::FromRow)]
struct AppSeedState {
    seed_date: Option<String>,
    seed_file: Option<String>,
    seed_row_count: Option<i64>,
    seed_ingested_at: Option<String>,
    daemon_started_at: Option<String>,
}

/// (daemon_started_at, seed block) from app_state.
async fn seed_block(pool: &SqlitePool) -> (Option<String>, Value) {
    match AppSeedState::find(pool).await {
        Ok(r) => (
            r.daemon_started_at,
            json!({
                "date": r.seed_date,
                "file": r.seed_file,
                "row_count": r.seed_row_count,
                "ingested_at": r.seed_ingested_at,
            }),
        ),
        Err(e) => {
            tracing::error!(%e, "status: app_state read failed");
            (
                None,
                json!({ "date": null, "file": null, "row_count": null, "ingested_at": null }),
            )
        }
    }
}

impl AppSeedState {
    async fn find(pool: &SqlitePool) -> Result<Self, sqlx::Error> {
        sqlx::query_as(
            "SELECT seed_date, seed_file, seed_row_count, seed_ingested_at, daemon_started_at \
             FROM app_state WHERE id = 1",
        )
        .fetch_one(pool)
        .await
    }
}

#[derive(sqlx::FromRow)]
struct CorpusCounts {
    seed_ids: i64,
    movies_ok: i64,
}

impl CorpusCounts {
    async fn find(pool: &SqlitePool) -> Result<Self, sqlx::Error> {
        sqlx::query_as(
            r#"
            SELECT
                (SELECT COUNT(*) FROM tmdb_seed_ids) AS seed_ids,
                (SELECT movies_ok FROM app_state WHERE id = 1) AS movies_ok
            "#,
        )
        .fetch_one(pool)
        .await
    }
}

async fn corpus_block(s: &AppState) -> Value {
    let pool = s.daemon.store().pool();
    let db_size = s
        .daemon
        .store()
        .data_dir()
        .join("filmfest.db")
        .metadata()
        .map(|m| m.len())
        .unwrap_or(0);

    match CorpusCounts::find(&pool).await {
        Ok(c) => json!({
            "movies_ok": c.movies_ok,
            "unfetched": c.seed_ids - c.movies_ok,
            "seed_ids": c.seed_ids,
            "db_size_bytes": db_size,
        }),
        Err(e) => {
            tracing::error!(%e, "status: corpus counts failed");
            json!({
                "movies_ok": 0, "unfetched": 0, "seed_ids": 0,
                "db_size_bytes": db_size
            })
        }
    }
}

#[derive(sqlx::FromRow)]
struct RunRow {
    id: i64,
    kind: String,
    started_at: String,
    finished_at: Option<String>,
    pages: Option<i64>,
    ids: Option<i64>,
    upserts: Option<i64>,
    deletions: Option<i64>,
    deleted_ids: Option<String>,
    not_found: Option<i64>,
    failures: Option<i64>,
    duration_ms: Option<i64>,
    detail: Option<String>,
}

/// Last runs as JSON objects (newest first).
async fn last_runs(pool: &SqlitePool, limit: i64) -> Vec<Value> {
    let rows = match sqlx::query_as::<_, RunRow>(
        "SELECT id, kind, started_at, finished_at, pages, ids, upserts, deletions, \
         deleted_ids, not_found, failures, duration_ms, detail \
         FROM tmdb_runs ORDER BY id DESC LIMIT ?",
    )
    .bind(limit)
    .fetch_all(pool)
    .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(%e, "status: runs read failed");
            return Vec::new();
        }
    };
    rows.into_iter()
        .map(|r| {
            let detail = r
                .detail
                .as_deref()
                .and_then(|d| serde_json::from_str(d).ok())
                .unwrap_or(Value::Null);
            json!({
                "id": r.id,
                "kind": r.kind,
                "started_at": r.started_at,
                "finished_at": r.finished_at,
                "pages": r.pages,
                "ids": r.ids,
                "upserts": r.upserts,
                "deletions": r.deletions,
                "deleted_ids": r.deleted_ids,
                "not_found": r.not_found,
                "failures": r.failures,
                "duration_ms": r.duration_ms,
                "detail": detail,
            })
        })
        .collect()
}

/// `GET /api/runs?limit=` (default 10, max 100).
pub(crate) async fn runs(
    State(s): State<AppState>,
    Query(params): Query<RunsQuery>,
) -> JsonResponse<Value> {
    let limit = params.limit.unwrap_or(10).clamp(1, 100);
    JsonResponse(json!({ "runs": last_runs(&s.daemon.store().pool(), limit).await }))
}

#[derive(Deserialize)]
pub(crate) struct RunsQuery {
    limit: Option<i64>,
}

/// `GET /api/log?lines=` (default 200, max = ring size).
pub(crate) async fn log_tail(
    State(s): State<AppState>,
    Query(params): Query<LogQuery>,
) -> JsonResponse<Value> {
    let n = params.lines.unwrap_or(200).clamp(1, RING_SIZE as i64) as usize;
    JsonResponse(json!({ "lines": log::ring(&s.ring, n) }))
}

#[derive(Deserialize)]
pub(crate) struct LogQuery {
    lines: Option<i64>,
}

/// `POST /api/actions/force-seed` — body `{ "date": "YYYY-MM-DD"? }`.
/// 202 + accepted run; 400 bad date; 409 while Seeding (single-flight) or
/// Paused.
pub(crate) async fn force_seed(
    State(s): State<AppState>,
    Json(body): Json<ForceSeedBody>,
) -> Result<Response, ApiError> {
    let requested = match &body.date {
        Some(d) => Some(Date::from_str(d).map_err(|e| {
            json_err(
                StatusCode::BAD_REQUEST,
                json!({ "error": format!("invalid date {d:?}: {e}") }),
            )
        })?),
        None => None,
    };

    s.daemon.begin_seed().await.map_err(|mode| {
        json_err(
            StatusCode::CONFLICT,
            json!({
                "error": format!("cannot force-seed while {}", mode.as_str()),
                "state": mode.as_str(),
            }),
        )
    })?;

    let daemon = s.daemon.clone();
    tokio::spawn(async move {
        match daemon.run_seed(requested).await {
            Ok(r) => tracing::info!(date = %r.date_used, rows = r.row_count, "force-seed complete"),
            Err(e) => tracing::error!(%e, "force-seed failed"),
        }
    });

    let mut r = JsonResponse(json!({ "run": { "requested_date": body.date, "state": "seeding" } }))
        .into_response();
    *r.status_mut() = StatusCode::ACCEPTED;
    Ok(r)
}

#[derive(Deserialize)]
pub(crate) struct ForceSeedBody {
    date: Option<String>,
}

/// `POST /api/actions/start-crawl` — body `{ "limit": N? }`. Starts a TMDB
/// crawl of the unfetched ids (popularity-ordered). 202 + accepted; 409 while
/// Crawl (single-flight) or Paused. The per-run `limit` caps items fetched and
/// overrides the config `FILMFEST_TMDB_CRAWL_LIMIT` when present.
pub(crate) async fn start_crawl(
    State(s): State<AppState>,
    Json(body): Json<StartCrawlBody>,
) -> Result<Response, ApiError> {
    s.daemon.begin_crawl().await.map_err(|mode| {
        json_err(
            StatusCode::CONFLICT,
            json!({
                "error": format!("cannot start a crawl while {}", mode.as_str()),
                "state": mode.as_str(),
            }),
        )
    })?;

    let limit = body.limit;
    let cache = match &body.cache {
        Some(v) => match crate::cache::CacheMode::parse(v) {
            Some(m) => Some(m),
            None => {
                return Err(json_err(
                    StatusCode::BAD_REQUEST,
                    json!({ "error": format!("cache must be off|readwrite|readonly|airgapped, got {v:?}") }),
                ));
            }
        },
        None => None,
    };
    s.daemon.clone().spawn_crawl(limit, cache, "start-crawl");

    let mut r = JsonResponse(json!({ "state": "crawl", "limit": limit, "cache": body.cache }))
        .into_response();
    *r.status_mut() = StatusCode::ACCEPTED;
    Ok(r)
}

#[derive(Deserialize)]
pub(crate) struct StartCrawlBody {
    limit: Option<u64>,
    /// Per-run cache-mode override: `off` | `auto` | `only` (default = config).
    cache: Option<String>,
}

pub(crate) async fn pause(State(s): State<AppState>) -> JsonResponse<Value> {
    s.daemon.pause().await;
    JsonResponse(json!({ "state": "paused" }))
}

pub(crate) async fn resume(State(s): State<AppState>) -> JsonResponse<Value> {
    s.daemon.resume().await;
    JsonResponse(json!({ "state": "steady" }))
}
