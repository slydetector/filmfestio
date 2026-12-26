//! Single writer task: all DB writes go through one tokio task. Jobs
//! arrive over an mpsc; each job runs as async sqlx work (transactions
//! via `pool.begin()`). Results flow back over a oneshot; progress is
//! broadcast for the UI.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::tmdb::MoviePayload;
use jiff::Timestamp;
use sqlx::sqlite::{SqliteArguments, SqlitePool};
use sqlx::{Arguments, Executor, Pool};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;

/// One parsed line of the TMDB seed file.
#[derive(Debug, Clone, PartialEq)]
pub struct SeedRow {
    pub id: i64,
    /// As in the seed file; kept for inspection/debugging (the M2 crawl
    /// fetches the authoritative title into `tmdb_movies.title`).
    pub original_title: String,
    /// As in the seed file; used for M2 job ordering.
    pub popularity: f64,
}

/// Progress snapshot for the UI.
#[derive(Debug, Clone, PartialEq)]
pub struct Progress {
    pub done: u64,
    pub total: u64,
    pub phase: &'static str,
}

/// Job enum. `LoadSeedStream`/`ApplySeedDiff` seed the corpus;
/// `UpsertMovie` persists one crawled movie; `SetMode` flips the daemon mode.
#[allow(dead_code)]
pub enum WriteJob {
    /// Streamed seed load: consumes `batches` until the sender drops
    /// (end-of-stream), inserting under one held transaction, then commits
    /// and replies with the inserted row count.
    LoadSeedStream {
        batches: mpsc::Receiver<Vec<SeedRow>>,
        max: Option<u64>,
        reply: oneshot::Sender<Result<u64, String>>,
    },
    ApplySeedDiff {
        seed_date: String,
        seed_file: String,
        row_count: u64,
        run_started: Timestamp,
        /// Full detail JSON (`{status, tried_dates, attempts, malformed,
        /// samples}`) — built by the ingest pipeline.
        detail: String,
        reply: oneshot::Sender<Result<DiffResult, String>>,
    },
    /// Record a failed run (acquisition failed, or ingest failed before
    /// the ApplySeedDiff tx committed): a tmdb_runs row with status=failed
    /// in `detail`; app_state stays at the last good seed.
    RecordRunFailure {
        started: Timestamp,
        detail: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    SetMode {
        mode: String,
        at: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Upsert one movie (content + `updated_at`/`updated_by`) and replace its
    /// `tmdb_releases` rows in one committed transaction. Only a 200 payload
    /// arrives (a 404/failure writes nothing).
    UpsertMovie {
        /// Boxed so the enum stays small (this variant's payload is large
        /// relative to the others; it is also sent over a bounded channel).
        payload: Box<MoviePayload>,
        /// Stamped on the row: `'crawl'` (the crawl) or `'cdc'` (a CDC
        /// re-fetch).
        updated_by: &'static str,
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Delete one movie by id (a 404 in CDC): `DELETE FROM tmdb_movies WHERE
    /// id=?` (cascades to `tmdb_releases`). Replies the rows deleted (0 when
    /// absent — idempotent).
    DeleteMovie {
        id: i64,
        reply: oneshot::Sender<Result<u64, String>>,
    },
    /// Save a user config (create or update-in-place). `token` is `None` for a
    /// create (the writer generates a short token) or `Some` to update that
    /// token **in place** (stable token → stable install URL). Replies the
    /// token.
    SaveUserConfig {
        token: Option<String>,
        config_json: String,
        reply: oneshot::Sender<Result<String, String>>,
    },
    /// Reclaim all freelist pages via `PRAGMA incremental_vacuum` (unbounded;
    /// a no-op when `auto_vacuum` isn't applied or the freelist is empty).
    /// Runs through the writer so it serializes with data writes; submitted
    /// after a CDC, when no more writes are expected until the next run.
    /// Replies the number of pages reclaimed (`page_count` before − after).
    Vacuum {
        reply: oneshot::Sender<Result<u32, String>>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct DiffResult {
    pub deletions: u64,
    pub deleted_sample: Vec<i64>,
}

/// Writer batch statistics, shared (via `Arc`) so the crawl progress ticker
/// can report the average batch size over its interval.
pub struct BatchStats {
    /// Total movies written across all batches since the last `take_avg`.
    sum: AtomicU64,
    /// Number of batches committed since the last `take_avg`.
    count: AtomicU64,
}

impl Default for BatchStats {
    fn default() -> Self {
        Self {
            sum: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }
}

impl BatchStats {
    pub fn new() -> Self {
        Self::default()
    }
    /// Record a committed batch of `size` movies.
    pub fn record(&self, size: usize) {
        self.sum.fetch_add(size as u64, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }
    /// Read-and-reset the window totals → the average batch size, or `None`
    /// when no batch committed in the window.
    pub fn take_avg(&self) -> Option<f64> {
        let sum = self.sum.swap(0, Ordering::Relaxed);
        let count = self.count.swap(0, Ordering::Relaxed);
        (count > 0).then_some(sum as f64 / count as f64)
    }
}

/// Spawn the writer. Returns the job sender, the batch-stats handle, and the
/// task handle.
pub fn spawn(
    pool: Pool<sqlx::Sqlite>,
    progress: broadcast::Sender<Progress>,
    max_seed_records: Option<u64>,
    write_batch: usize,
    write_batch_idle_ms: u64,
) -> (mpsc::Sender<WriteJob>, Arc<BatchStats>, JoinHandle<()>) {
    let write_batch = write_batch.max(1);
    // The channel must be able to supply a full buffer.
    let (tx, mut rx) = mpsc::channel::<WriteJob>(write_batch.max(64));
    let stats = Arc::new(BatchStats::new());
    let stats2 = stats.clone();
    let idle = Duration::from_millis(write_batch_idle_ms);
    let handle = tokio::spawn(async move {
        tracing::debug!("writer: started");
        // `pending` holds a control job (SetMode / ApplySeedDiff / …) that
        // interrupted a batch fill; it is handled before the next recv so FIFO
        // order (and the batch barrier) is preserved.
        let mut pending: Option<WriteJob> = None;
        loop {
            let job = match pending.take() {
                Some(j) => j,
                None => match rx.recv().await {
                    Some(j) => j,
                    None => break,
                },
            };
            match job {
                // Deliberate buffer: accumulate up to `write_batch` upserts,
                // each additional pull bounded by `idle` (so a slow tail / the
                // end of the crawl flushes a partial batch, not a full one).
                WriteJob::UpsertMovie {
                    payload,
                    updated_by,
                    reply,
                } => {
                    let mut batch = vec![(*payload, updated_by, reply)];
                    while batch.len() < write_batch {
                        match tokio::time::timeout(idle, rx.recv()).await {
                            Ok(Some(WriteJob::UpsertMovie {
                                payload,
                                updated_by,
                                reply,
                            })) => batch.push((*payload, updated_by, reply)),
                            Ok(Some(other)) => {
                                pending = Some(other);
                                break;
                            }
                            // Ok(None) = channel closed; Err(_) = idle elapsed.
                            Ok(None) | Err(_) => break,
                        }
                    }
                    stats2.record(batch.len());
                    if let Err(e) = upsert_movies(&pool, batch).await {
                        tracing::error!(%e, "writer: upsert batch failed");
                    }
                }
                other => {
                    let progress = progress.clone();
                    if let Err(e) = handle_job(&pool, &progress, max_seed_records, other).await {
                        tracing::error!(%e, "writer: job failed");
                    }
                }
            }
        }
        tracing::debug!("writer: drained, exiting");
    });
    (tx, stats, handle)
}

async fn handle_job(
    pool: &SqlitePool,
    progress: &broadcast::Sender<Progress>,
    max: Option<u64>,
    job: WriteJob,
) -> Result<(), String> {
    match job {
        WriteJob::LoadSeedStream { batches, reply, .. } => {
            let _ = reply.send(load_seed_stream(pool, batches, max, progress).await);
        }
        WriteJob::ApplySeedDiff {
            seed_date,
            seed_file,
            row_count,
            run_started,
            detail,
            reply,
        } => {
            let _ = reply.send(
                apply_seed_diff(
                    pool,
                    &seed_date,
                    &seed_file,
                    row_count,
                    run_started,
                    &detail,
                )
                .await,
            );
        }
        WriteJob::RecordRunFailure {
            started,
            detail,
            reply,
        } => {
            let _ = reply.send(record_run_failure(pool, started, &detail).await);
        }
        WriteJob::SetMode { at, reply, .. } => {
            let _ = reply.send(set_mode(pool, &at).await);
        }
        WriteJob::DeleteMovie { id, reply } => {
            let _ = reply.send(delete_movie(pool, id).await);
        }
        WriteJob::SaveUserConfig {
            token,
            config_json,
            reply,
        } => {
            let _ = reply.send(save_user_config(pool, token, &config_json).await);
        }
        WriteJob::Vacuum { reply } => {
            let _ = reply.send(vacuum(pool).await);
        }
        // Upserts are batched in the writer loop (`spawn`), never routed here.
        WriteJob::UpsertMovie { .. } => unreachable!("upserts are batched in spawn"),
    }
    Ok(())
}

/// DELETE + streamed insert under ONE held transaction. Batches arrive
/// over `batches` (the seed pipeline); end-of-stream (sender dropped)
/// commits. Rollback on any mid-stream error leaves the table exactly as
/// it was. `max` (FILMFESTIO_MAX_SEED_RECORDS) stops inserting after N rows
/// while keeping the channel drained.
async fn load_seed_stream(
    pool: &SqlitePool,
    mut batches: mpsc::Receiver<Vec<SeedRow>>,
    max: Option<u64>,
    progress: &broadcast::Sender<Progress>,
) -> Result<u64, String> {
    tracing::info!("seed load starting");
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    let mut done: u64 = 0;
    {
        sqlx::query("DELETE FROM tmdb_seed_ids;")
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        // Per-row execute with a cached statement (same SQL string → the
        // connection's statement cache reuses the prepared statement).
        const INSERT_SQL: &str =
            "INSERT INTO tmdb_seed_ids (id, popularity, original_title) VALUES (?1, ?2, ?3)";
        while let Some(batch) = batches.recv().await {
            for row in &batch {
                if let Some(n) = max
                    && done >= n
                {
                    break;
                }
                let mut args = SqliteArguments::default();
                args.add(row.id).map_err(|e| e.to_string())?;
                args.add(row.popularity).map_err(|e| e.to_string())?;
                args.add(&row.original_title).map_err(|e| e.to_string())?;
                (&mut *tx)
                    .execute((INSERT_SQL, Some(args)))
                    .await
                    .map_err(|e| e.to_string())?;
                done += 1;
            }
            // total=0: indeterminate (the stream length is unknown up
            // front) — the UI renders it as a running count.
            let _ = progress.send(Progress {
                done,
                total: 0,
                phase: "load-seed",
            });
        }
    }
    tx.commit().await.map_err(|e| e.to_string())?;
    tracing::info!(rows = done, "seed load done");
    Ok(done)
}

/// Two independent transactions (crash at any point → re-run is
/// idempotent):
/// A: DELETE vanished movies (ids no longer in the seed; sample ≤100
///    collected before the delete)
/// B: app_state seed columns + tmdb_runs row (kind='seed')
async fn apply_seed_diff(
    pool: &SqlitePool,
    seed_date: &str,
    seed_file: &str,
    row_count: u64,
    run_started: Timestamp,
    detail: &str,
) -> Result<DiffResult, String> {
    // tx A: collect the deletion sample BEFORE deleting, then delete.
    let (deletions, deleted_sample): (u64, Vec<i64>) = {
        let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
        let sample: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM tmdb_movies
             WHERE id NOT IN (SELECT id FROM tmdb_seed_ids) LIMIT 100",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        let res =
            sqlx::query("DELETE FROM tmdb_movies WHERE id NOT IN (SELECT id FROM tmdb_seed_ids)")
                .execute(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
        let deletions = res.rows_affected();
        tx.commit().await.map_err(|e| e.to_string())?;
        tracing::info!(deletions, "vanished movies deleted");
        (deletions, sample)
    };

    // tx B: app_state seed columns + tmdb_runs row.
    {
        let now = Timestamp::now();
        let duration_ms = (now - run_started).abs().as_millis_f64() as i64;
        let now_s = iso_utc(now);
        let started_s = iso_utc(run_started);
        let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
        sqlx::query(
            "UPDATE app_state SET
                seed_date = ?1, seed_file = ?2, seed_row_count = ?3, seed_ingested_at = ?4
             WHERE id = 1",
        )
        .bind(seed_date)
        .bind(seed_file)
        .bind(row_count as i64)
        .bind(&now_s)
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        sqlx::query(
            "INSERT INTO tmdb_runs (kind, started_at, finished_at, ids, deletions, deleted_ids, duration_ms, detail)
             VALUES ('seed', ?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(&started_s)
        .bind(&now_s)
        .bind(row_count as i64)
        .bind(deletions as i64)
        .bind(serde_json::to_string(&deleted_sample).map_err(|e| e.to_string())?)
        .bind(duration_ms)
        .bind(detail)
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
    }

    Ok(DiffResult {
        deletions,
        deleted_sample,
    })
}

/// One row per pipeline execution — here: a run that failed before any
/// seed transaction committed. `detail` carries `{"status":"failed",
/// "error": …}`; app_state is untouched.
async fn record_run_failure(
    pool: &SqlitePool,
    started: Timestamp,
    detail: &str,
) -> Result<(), String> {
    let now = Timestamp::now();
    let duration_ms = (now - started).abs().as_millis_f64() as i64;
    sqlx::query(
        "INSERT INTO tmdb_runs (kind, started_at, finished_at, duration_ms, detail)
         VALUES ('seed', ?1, ?2, ?3, ?4)",
    )
    .bind(iso_utc(started))
    .bind(iso_utc(now))
    .bind(duration_ms)
    .bind(detail)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

async fn set_mode(pool: &SqlitePool, at: &str) -> Result<(), String> {
    sqlx::query("UPDATE app_state SET last_mode_change_at = ?1 WHERE id = 1")
        .bind(at)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Delete one movie by id (a 404 in CDC). `tmdb_releases.movie_id … ON DELETE
/// CASCADE` removes its release rows. Returns the rows deleted (0 when the id
/// is absent — idempotent).
async fn delete_movie(pool: &SqlitePool, id: i64) -> Result<u64, String> {
    let res = sqlx::query("DELETE FROM tmdb_movies WHERE id = ?1")
        .bind(id)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    Ok(res.rows_affected())
}

/// Reclaim all freelist pages (`PRAGMA incremental_vacuum`). A no-op when
/// `auto_vacuum` isn't applied or the freelist is empty. Returns the number
/// of pages reclaimed (`page_count` before − after).
async fn vacuum(pool: &SqlitePool) -> Result<u32, String> {
    let before: i64 = sqlx::query_scalar("PRAGMA page_count")
        .fetch_one(pool)
        .await
        .map_err(|e| e.to_string())?;
    sqlx::query("PRAGMA incremental_vacuum")
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    let after: i64 = sqlx::query_scalar("PRAGMA page_count")
        .fetch_one(pool)
        .await
        .map_err(|e| e.to_string())?;
    Ok(u32::try_from(before.saturating_sub(after)).unwrap_or(0))
}

/// Create or update-in-place a `user_configs` row. `token` is `None` for a
/// create (generates a short token) or `Some` for an in-place update (an upsert,
/// so a missing token is created). Returns the token.
async fn save_user_config(
    pool: &SqlitePool,
    token: Option<String>,
    config_json: &str,
) -> Result<String, String> {
    let now = now_utc_str();
    match token {
        Some(t) => {
            sqlx::query(
                "INSERT INTO user_configs (token, config_json, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?3) \
                 ON CONFLICT(token) DO UPDATE SET config_json = excluded.config_json, updated_at = ?3",
            )
            .bind(&t)
            .bind(config_json)
            .bind(&now)
            .execute(pool)
            .await
            .map_err(|e| e.to_string())?;
            Ok(t)
        }
        None => {
            let t = new_config_token();
            sqlx::query(
                "INSERT INTO user_configs (token, config_json, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?3)",
            )
            .bind(&t)
            .bind(config_json)
            .bind(&now)
            .execute(pool)
            .await
            .map_err(|e| e.to_string())?;
            Ok(t)
        }
    }
}

/// A short random URL-safe config token (~12 chars). 12 chars from a 64-char
/// alphabet is ~72 bits — collision-free in practice for a self-hosted
/// instance. URL-safe (no `+`, `/`, `=`) so it sits cleanly in a path segment.
fn new_config_token() -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    (0..12)
        .map(|_| ALPHABET[rand::random_range(0..ALPHABET.len())] as char)
        .collect()
}

/// Apply one movie to an **open** transaction (no begin/commit): upsert the
/// `tmdb_movies` row (content + `updated_at = now`, `updated_by`), then replace
/// its `tmdb_releases` via delete-then-insert (handles rows added *and* removed
/// between fetches). The caller owns the transaction — a batch commits them all
/// at once, a single movie is a batch of one. Any error here rolls the whole
/// open transaction back.
async fn upsert_movie_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    payload: &MoviePayload,
    updated_by: &str,
) -> Result<(), String> {
    let m = &payload.movie;
    let now = now_utc_str();

    sqlx::query(
        "INSERT INTO tmdb_movies (
            id, title, original_title, original_language, movie_status, release_date,
            runtime, video, imdb_id, vote_average, vote_count, popularity, overview,
            tagline, genres, production_companies, production_countries, spoken_languages,
            budget, revenue, homepage, poster_path, backdrop_path,
            updated_at, updated_by
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
            ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25
         )
         ON CONFLICT(id) DO UPDATE SET
            title = excluded.title, original_title = excluded.original_title,
            original_language = excluded.original_language, movie_status = excluded.movie_status,
            release_date = excluded.release_date, runtime = excluded.runtime,
            video = excluded.video, imdb_id = excluded.imdb_id,
            vote_average = excluded.vote_average, vote_count = excluded.vote_count,
            popularity = excluded.popularity, overview = excluded.overview,
            tagline = excluded.tagline, genres = excluded.genres,
            production_companies = excluded.production_companies,
            production_countries = excluded.production_countries,
            spoken_languages = excluded.spoken_languages, budget = excluded.budget,
            revenue = excluded.revenue, homepage = excluded.homepage,
            poster_path = excluded.poster_path, backdrop_path = excluded.backdrop_path,
            updated_at = excluded.updated_at,
            updated_by = excluded.updated_by",
    )
    .bind(m.id)
    .bind(&m.title)
    .bind(&m.original_title)
    .bind(&m.original_language)
    .bind(&m.movie_status)
    .bind(&m.release_date)
    .bind(m.runtime)
    .bind(m.video)
    .bind(&m.imdb_id)
    .bind(m.vote_average)
    .bind(m.vote_count)
    .bind(m.popularity)
    .bind(&m.overview)
    .bind(&m.tagline)
    .bind(&m.genres)
    .bind(&m.production_companies)
    .bind(&m.production_countries)
    .bind(&m.spoken_languages)
    .bind(m.budget)
    .bind(m.revenue)
    .bind(&m.homepage)
    .bind(&m.poster_path)
    .bind(&m.backdrop_path)
    .bind(&now)
    .bind(updated_by)
    .execute(&mut **tx)
    .await
    .map_err(|e| e.to_string())?;

    sqlx::query("DELETE FROM tmdb_releases WHERE movie_id = ?1")
        .bind(m.id)
        .execute(&mut **tx)
        .await
        .map_err(|e| e.to_string())?;

    if !payload.releases.is_empty() {
        const RELEASE_SQL: &str = "INSERT INTO tmdb_releases \
            (movie_id, country, release_date, type, certification, note) \
            VALUES (?1, ?2, ?3, ?4, ?5, ?6)";
        for r in &payload.releases {
            sqlx::query(RELEASE_SQL)
                .bind(m.id)
                .bind(&r.country)
                .bind(&r.release_date)
                .bind(r.release_type)
                .bind(&r.certification)
                .bind(&r.note)
                .execute(&mut **tx)
                .await
                .map_err(|e| e.to_string())?;
        }
    }

    Ok(())
}

/// One item of an upsert batch: the payload, the `updated_by` stamp, and the
/// reply.
type UpsertBatchItem = (
    MoviePayload,
    &'static str,
    oneshot::Sender<Result<(), String>>,
);

/// A batch of movies under ONE transaction + ONE commit. Any apply error (or a
/// failed commit) rolls the whole batch back, leaving every movie in it exactly
/// as it was. Each movie's oneshot reply gets `Ok(())` on a successful commit,
/// `Err` on rollback (so the crawler marks the whole batch failed). Returns the
/// batch result for logging.
pub(crate) async fn upsert_movies(
    pool: &SqlitePool,
    batch: Vec<UpsertBatchItem>,
) -> Result<(), String> {
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    let mut apply: Result<(), String> = Ok(());
    for (payload, updated_by, _) in batch.iter() {
        if let Err(e) = upsert_movie_tx(&mut tx, payload, updated_by).await {
            apply = Err(e);
            break;
        }
    }
    let result = if apply.is_ok() {
        tx.commit().await.map_err(|e| e.to_string())
    } else {
        apply
    };
    for (_, _, reply) in batch {
        let _ = reply.send(match &result {
            Ok(()) => Ok(()),
            Err(e) => Err(e.clone()),
        });
    }
    result
}

/// Format a timestamp as UTC ISO-8601 (second precision).
fn iso_utc(ts: Timestamp) -> String {
    ts.to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .datetime()
        .strftime("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

/// Current UTC time as ISO-8601 (second precision).
pub fn now_utc_str() -> String {
    iso_utc(Timestamp::now())
}
