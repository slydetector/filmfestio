//! `/api/*` handlers: status, runs, log, actions.

use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json as JsonResponse, Response};
use jiff::SpanRelativeTo;
use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::SqlitePool;
use std::str::FromStr;

use crate::log::{self, RING_SIZE};

use super::AppState;
use super::catalog;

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
    let runs = last_runs(&pool, 10, None).await;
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
        "cdc": cdc_block(&s).await,
    }))
}

/// The live crawl progress block for `/api/status` (null when not crawling):
/// `done/total`, rate, eta, and the ok/not_found/failed tallies.
async fn crawl_block(s: &AppState) -> Value {
    // The live-progress slot is shared with the CDC; only render it here while a
    // *crawl* owns it (else a CDC run's numbers would leak into the crawl panel).
    if s.daemon.mode() != crate::state::Mode::Crawl {
        return Value::Null;
    }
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
        "failures": p.failed(), "not_found": p.not_found(), "ok": p.ok(),
        "rate_limited": p.rate_limited(),
    })
}

/// The live CDC block for `/api/status`: the processed-through cursor,
/// `days_of_lag` (`today − processed_through`; steady state = the by-design
/// 1-day lag, `>1` signals a missed fire), and the last cdc run summary.
async fn cdc_block(s: &AppState) -> Value {
    let pool = s.daemon.store().pool();

    let processed_through: Option<String> =
        sqlx::query_scalar("SELECT cdc_processed_through FROM app_state WHERE id = 1")
            .fetch_one(&pool)
            .await
            .ok()
            .flatten();

    // `today − processed_through` (a UTC date diff, whole days). `null` cursor
    // → `null`. Steady state = 1 (the by-design lag); `>1` = a missed fire.
    let days_of_lag: Option<i64> = processed_through.as_deref().and_then(|pt| {
        let today = Timestamp::now().to_zoned_datetime(TimeZone::UTC).date();
        let pt_date = Date::from_str(pt).ok()?;
        let secs = (today - pt_date)
            .to_duration(SpanRelativeTo::days_are_24_hours())
            .ok()?
            .as_secs_f64();
        Some((secs / 86400.0).round() as i64)
    });

    let last_run = match CdcRunRow::find(&pool).await {
        Ok(Some(r)) => {
            let detail = r
                .detail
                .as_deref()
                .and_then(|d| serde_json::from_str::<Value>(d).ok());
            let status = detail
                .as_ref()
                .and_then(|v| v.get("status").and_then(|s| s.as_str()).map(str::to_string));
            let window_empty = detail
                .as_ref()
                .and_then(|v| v.get("window_empty").and_then(|b| b.as_bool()))
                .unwrap_or(false);
            json!({
                "at": r.finished_at,
                "status": status,
                "window_empty": window_empty,
                "ids": r.ids,
                "upserts": r.upserts,
                "deletions": r.deletions,
                "failures": r.failures,
            })
        }
        Ok(None) => Value::Null,
        Err(e) => {
            tracing::error!(%e, "status: cdc last-run read failed");
            Value::Null
        }
    };

    // Live progress while a CDC run is in flight (the shared slot is owned by
    // the CDC when `mode == Cdc`). `null` otherwise.
    let progress = (s.daemon.mode() == crate::state::Mode::Cdc)
        .then(|| s.daemon.crawl_progress())
        .flatten()
        .map(|p| {
            let done = p.done();
            let total = p.total();
            let elapsed =
                ((Timestamp::now() - p.started_at()).as_millis() as f64 / 1000.0).max(1e-9);
            let rate = done as f64 / elapsed;
            let eta = if rate > 0.0 {
                (total - done) as f64 / rate
            } else {
                0.0
            };
            json!({
                "done": done, "total": total, "rate": rate, "eta": eta,
                "ok": p.ok(), "not_found": p.not_found(),
                "failures": p.failed(), "rate_limited": p.rate_limited(),
            })
        });

    json!({
        "processed_through": processed_through,
        "days_of_lag": days_of_lag,
        "last_run": last_run,
        "progress": progress,
    })
}

#[derive(sqlx::FromRow)]
struct CdcRunRow {
    finished_at: Option<String>,
    ids: Option<i64>,
    upserts: Option<i64>,
    deletions: Option<i64>,
    failures: Option<i64>,
    detail: Option<String>,
}

impl CdcRunRow {
    async fn find(pool: &SqlitePool) -> Result<Option<Self>, sqlx::Error> {
        sqlx::query_as(
            "SELECT finished_at, ids, upserts, deletions, failures, detail \
             FROM tmdb_runs WHERE kind = 'cdc' ORDER BY id DESC LIMIT 1",
        )
        .fetch_optional(pool)
        .await
    }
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
        .join("filmfestio.db")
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

/// Last runs as JSON objects (newest first). `kind` filters by run kind
/// (`'cdc'`, `'crawl'`, `'seed'`); `None` = all kinds.
async fn last_runs(pool: &SqlitePool, limit: i64, kind: Option<&str>) -> Vec<Value> {
    let mut q = String::from(
        "SELECT id, kind, started_at, finished_at, pages, ids, upserts, deletions, \
         deleted_ids, not_found, failures, duration_ms, detail FROM tmdb_runs",
    );
    if kind.is_some() {
        q.push_str(" WHERE kind = ?");
    }
    q.push_str(" ORDER BY id DESC LIMIT ?");
    let mut query = sqlx::query_as::<_, RunRow>(sqlx::AssertSqlSafe(q.as_str()));
    if let Some(k) = kind {
        query = query.bind(k);
    }
    let rows = match query.bind(limit).fetch_all(pool).await {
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

/// `GET /api/runs?limit=&kind=` (default limit 10, max 100; `kind` filters by
/// run kind).
pub(crate) async fn runs(
    State(s): State<AppState>,
    Query(params): Query<RunsQuery>,
) -> JsonResponse<Value> {
    let limit = params.limit.unwrap_or(10).clamp(1, 100);
    JsonResponse(json!({
        "runs": last_runs(&s.daemon.store().pool(), limit, params.kind.as_deref()).await
    }))
}

#[derive(Deserialize)]
pub(crate) struct RunsQuery {
    limit: Option<i64>,
    /// Optional run-kind filter (`'cdc'`, `'crawl'`, `'seed'`).
    kind: Option<String>,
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
/// 202 + accepted run; 400 bad date; 409 while Seeding (single-flight).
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
/// Crawl (single-flight). The per-run `limit` caps items fetched and
/// overrides the config `FILMFESTIO_TMDB_CRAWL_LIMIT` when present.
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
    s.daemon.clone().spawn_crawl(limit, "start-crawl");

    let mut r = JsonResponse(json!({ "state": "crawl", "limit": limit })).into_response();
    *r.status_mut() = StatusCode::ACCEPTED;
    Ok(r)
}

#[derive(Deserialize)]
pub(crate) struct StartCrawlBody {
    limit: Option<u64>,
}

/// `POST /api/actions/force-cdc` — body `{ "limit": N? }`. Runs a CDC pass now
/// (enumerate → re-fetch → upsert/delete → advance the cursor). 202 + accepted;
/// 409 while Cdc (single-flight). `limit` caps the enumerated ids.
pub(crate) async fn force_cdc(
    State(s): State<AppState>,
    Json(body): Json<ForceCdcBody>,
) -> Result<Response, ApiError> {
    s.daemon.begin_cdc().await.map_err(|mode| {
        json_err(
            StatusCode::CONFLICT,
            json!({
                "error": format!("cannot run cdc while {}", mode.as_str()),
                "state": mode.as_str(),
            }),
        )
    })?;

    let limit = body.limit;
    s.daemon.clone().spawn_cdc(limit, "force-cdc");

    let mut r = JsonResponse(json!({ "state": "cdc", "limit": limit })).into_response();
    *r.status_mut() = StatusCode::ACCEPTED;
    Ok(r)
}

#[derive(Deserialize)]
pub(crate) struct ForceCdcBody {
    limit: Option<u64>,
}

/// `POST /api/actions/backfill` — body `{ "day": "YYYY-MM-DD" }`. Re-enumerates
/// one past day and re-fetches the changed movies, without advancing the CDC
/// cursor (the day is already processed). Recovers changes dropped by a
/// truncated enumeration. 202 + accepted; 400 bad date; 409 while Cdc
/// (single-flight).
pub(crate) async fn backfill(
    State(s): State<AppState>,
    Json(body): Json<BackfillBody>,
) -> Result<Response, ApiError> {
    let day = Date::from_str(&body.day).map_err(|e| {
        json_err(
            StatusCode::BAD_REQUEST,
            json!({ "error": format!("invalid date {:?}: {e}", body.day) }),
        )
    })?;
    let day_str = day.to_string();

    s.daemon.begin_cdc().await.map_err(|mode| {
        json_err(
            StatusCode::CONFLICT,
            json!({
                "error": format!("cannot backfill while {}", mode.as_str()),
                "state": mode.as_str(),
            }),
        )
    })?;

    s.daemon.clone().spawn_backfill(day_str.clone(), "backfill");

    let mut r = JsonResponse(json!({ "state": "cdc", "day": day_str })).into_response();
    *r.status_mut() = StatusCode::ACCEPTED;
    Ok(r)
}

#[derive(Deserialize)]
pub(crate) struct BackfillBody {
    day: String,
}

/// The `POST /api/config` body: an optional token (absent = create a new config;
/// present = update that config in place) + the shelves.
#[derive(Deserialize)]
pub struct SaveConfigBody {
    token: Option<String>,
    shelves: Vec<catalog::Shelf>,
}

/// Save a user config: `POST /api/config` with `{ token?, shelves }`. No
/// `token` → create (a new short token); a `token` → update in place (stable
/// token → stable install URL). Returns `{ token, install_url, configure_url }`.
pub(crate) async fn save_config(
    State(s): State<AppState>,
    Json(body): Json<SaveConfigBody>,
) -> Result<JsonResponse<Value>, ApiError> {
    let config = catalog::UserConfig {
        shelves: body.shelves,
    };
    let config_json = serde_json::to_string(&config).map_err(|e| {
        json_err(
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({ "error": e.to_string() }),
        )
    })?;
    let token = s
        .daemon
        .store()
        .save_user_config(body.token, &config_json)
        .await
        .map_err(|e| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "error": e.to_string() }),
            )
        })?;
    let base = super::base_url(&s.cfg);
    Ok(Json(json!({
        "token": token,
        "install_url": format!("{base}/{token}/manifest.json"),
        "configure_url": format!("{base}/{token}/configure"),
    })))
}

/// The `GET /api/config` query params: an optional token.
#[derive(Deserialize)]
pub struct GetConfigParams {
    token: Option<String>,
}

/// Read a user config: `GET /api/config?token=…` → `{ token, shelves }`. No
/// token / unknown token → `{ token: null, shelves: [] }` (the configure page
/// loads an existing config this way).
pub async fn get_config(
    State(s): State<AppState>,
    Query(params): Query<GetConfigParams>,
) -> impl IntoResponse {
    let shelves = match &params.token {
        Some(t) => catalog::load_user_config(&s, t).await.shelves,
        None => vec![],
    };
    JsonResponse(json!({ "token": params.token, "shelves": shelves }))
}
