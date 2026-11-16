//! Single writer task: all DB writes go through one tokio task. Jobs
//! arrive over an mpsc; each job runs as async sqlx work (transactions
//! via `pool.begin()`). Results flow back over a oneshot; progress is
//! broadcast for the UI (I5).

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use sqlx::sqlite::{SqliteArguments, SqlitePool};
use sqlx::{Arguments, Executor, Pool};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;

/// One parsed line of the TMDB seed file.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SeedRow {
    pub id: i64,
    pub popularity: f64,
}

/// Progress snapshot for the UI (I5).
#[derive(Debug, Clone, PartialEq)]
pub struct Progress {
    pub done: u64,
    pub total: u64,
    pub phase: &'static str,
}

/// Job enum. `LoadSeed`/`ApplySeedDiff` are seeded by I3; `SetMode` by I4.
#[allow(dead_code)]
pub enum WriteJob {
    LoadSeed {
        rows: Vec<SeedRow>,
        reply: oneshot::Sender<Result<u64, String>>,
    },
    ApplySeedDiff {
        seed_date: String,
        seed_file: String,
        row_count: u64,
        run_started_at: Instant,
        reply: oneshot::Sender<Result<DiffResult, String>>,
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
        WriteJob::LoadSeed { rows, reply } => {
            // FILMFEST_MAX_SEED_RECORDS: process only the first N records
            // (dev/testing against the 1.3M-line seed file).
            let full = rows.len() as u64;
            let rows = match max {
                Some(n) if full > n => &rows[..n as usize],
                _ => &rows,
            };
            if (rows.len() as u64) != full {
                tracing::info!(
                    limited = rows.len(),
                    full,
                    "seed truncated to FILMFEST_MAX_SEED_RECORDS"
                );
            }
            let _ = reply.send(load_seed(pool, rows, progress).await);
        }
        WriteJob::ApplySeedDiff {
            seed_date,
            seed_file,
            row_count,
            run_started_at,
            reply,
        } => {
            let _ = reply.send(
                apply_seed_diff(pool, &seed_date, &seed_file, row_count, run_started_at).await,
            );
        }
        WriteJob::SetMode { at, reply, .. } => {
            let _ = reply.send(set_mode(pool, &at).await);
        }
    }
    Ok(())
}

/// DELETE + bulk insert (5k batches) in one transaction. Rollback on any
/// mid-batch error leaves the table exactly as it was.
async fn load_seed(
    pool: &SqlitePool,
    rows: &[SeedRow],
    progress: &broadcast::Sender<Progress>,
) -> Result<u64, String> {
    let total = rows.len() as u64;
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    {
        sqlx::query("DELETE FROM tmdb_seed_ids;")
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        // Per-row execute with a cached statement (same SQL string → the
        // connection's statement cache reuses the prepared statement).
        const INSERT_SQL: &str = "INSERT INTO tmdb_seed_ids (id, popularity) VALUES (?1, ?2)";
        const BATCH: usize = 5_000;
        let mut done: u64 = 0;
        for chunk in rows.chunks(BATCH) {
            for row in chunk {
                let mut args = SqliteArguments::default();
                args.add(row.id).map_err(|e| e.to_string())?;
                args.add(row.popularity).map_err(|e| e.to_string())?;
                (&mut *tx)
                    .execute((INSERT_SQL, Some(args)))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            done += chunk.len() as u64;
            let _ = progress.send(Progress {
                done,
                total,
                phase: "load-seed",
            });
        }
    }
    tx.commit().await.map_err(|e| e.to_string())?;
    tracing::info!(rows = total, "seed rows loaded");
    Ok(total)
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
    run_started_at: Instant,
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
        let now = unix_now() as i64;
        let duration_ms = run_started_at.elapsed().as_millis() as i64;
        let started = now - run_started_at.elapsed().as_secs() as i64;
        let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
        sqlx::query(
            "UPDATE app_state SET
                seed_date = ?1, seed_file = ?2, seed_row_count = ?3, seed_ingested_at = ?4
             WHERE id = 1",
        )
        .bind(seed_date)
        .bind(seed_file)
        .bind(row_count as i64)
        .bind(format_unix_secs(now as u64))
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        sqlx::query(
            "INSERT INTO tmdb_runs (kind, started_at, finished_at, ids, deletions, deleted_ids, duration_ms, detail)
             VALUES ('seed', ?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(format_unix_secs(started as u64))
        .bind(format_unix_secs(now as u64))
        .bind(row_count as i64)
        .bind(deletions as i64)
        .bind(serde_json::to_string(&deleted_sample).map_err(|e| e.to_string())?)
        .bind(duration_ms)
        .bind(seed_file)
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

async fn set_mode(pool: &SqlitePool, at: &str) -> Result<(), String> {
    sqlx::query("UPDATE app_state SET last_mode_change_at = ?1 WHERE id = 1")
        .bind(at)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Current unix seconds (UTC).
pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Current time as UTC ISO-8601 (second precision).
pub fn unix_now_str() -> String {
    format_unix_secs(unix_now())
}

/// Format unix seconds as YYYY-MM-DDTHH:MM:SSZ (UTC) — civil calendar
/// algorithm (Howard Hinnant's).
fn format_unix_secs(secs: u64) -> String {
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let z = days as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if mo <= 2 { y + 1 } else { y };
    format!("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z", y, mo, d, h, m, s)
}
