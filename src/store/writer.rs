//! Single writer task: all DB writes go through one tokio task. Jobs
//! arrive over an mpsc; each job runs as async sqlx work (transactions
//! via `pool.begin()`). Results flow back over a oneshot; progress is
//! broadcast for the UI (I5).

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

/// Progress snapshot for the UI (I5).
#[derive(Debug, Clone, PartialEq)]
pub struct Progress {
    pub done: u64,
    pub total: u64,
    pub phase: &'static str,
}

/// Job enum. `LoadSeedStream`/`ApplySeedDiff` seed the corpus; `SetMode`
/// flips the daemon mode.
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
        /// samples}`) — built by the ingest pipeline (I4).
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
}

#[derive(Debug, Clone, PartialEq)]
pub struct DiffResult {
    pub deletions: u64,
    pub deleted_sample: Vec<i64>,
}

/// Spawn the writer. Returns the job sender and the task handle.
pub fn spawn(
    pool: Pool<sqlx::Sqlite>,
    progress: broadcast::Sender<Progress>,
    max_seed_records: Option<u64>,
) -> (mpsc::Sender<WriteJob>, JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<WriteJob>(64);
    let handle = tokio::spawn(async move {
        tracing::debug!("writer: started");
        while let Some(job) = rx.recv().await {
            let progress = progress.clone();
            let result = handle_job(&pool, &progress, max_seed_records, job).await;
            if let Err(e) = result {
                tracing::error!(%e, "writer: job failed");
            }
        }
        tracing::debug!("writer: drained, exiting");
    });
    (tx, handle)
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
    }
    Ok(())
}

/// DELETE + streamed insert under ONE held transaction. Batches arrive
/// over `batches` (the seed pipeline); end-of-stream (sender dropped)
/// commits. Rollback on any mid-stream error leaves the table exactly as
/// it was. `max` (FILMFEST_MAX_SEED_RECORDS) stops inserting after N rows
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

/// Three independent transactions (crash at any point → re-run is
/// idempotent):
/// A: present_in_seed flip both directions
/// B: DELETE vanished movies (sample ≤100 ids collected before delete)
/// C: app_state seed columns + tmdb_runs row (kind='seed')
async fn apply_seed_diff(
    pool: &SqlitePool,
    seed_date: &str,
    seed_file: &str,
    row_count: u64,
    run_started: Timestamp,
    detail: &str,
) -> Result<DiffResult, String> {
    // tx A: flip both directions.
    {
        let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
        sqlx::query("UPDATE tmdb_movies SET present_in_seed = 0;")
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query(
            "UPDATE tmdb_movies SET present_in_seed = 1
             WHERE id IN (SELECT id FROM tmdb_seed_ids);",
        )
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
    }

    // tx B: collect the deletion sample BEFORE deleting, then delete.
    let (deletions, deleted_sample): (u64, Vec<i64>) = {
        let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
        let sample: Vec<i64> =
            sqlx::query_scalar("SELECT id FROM tmdb_movies WHERE present_in_seed = 0 LIMIT 100")
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
        let res = sqlx::query("DELETE FROM tmdb_movies WHERE present_in_seed = 0")
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        let deletions = res.rows_affected();
        tx.commit().await.map_err(|e| e.to_string())?;
        tracing::info!(deletions, "vanished movies deleted");
        (deletions, sample)
    };

    // tx C: app_state seed columns + tmdb_runs row.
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
