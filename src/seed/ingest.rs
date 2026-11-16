//! Seed ingest (I4): the parsed seed meets the database. Submits the
//! writer jobs in order (LoadSeed → ApplySeedDiff), awaits each oneshot,
//! and returns the single report that UI responses (I5), logs, and the
//! `tmdb_runs.detail` JSON are built from.
//!
//! Failure semantics (P1 §4): any failure before the ApplySeedDiff
//! final transaction commits leaves `app_state` untouched — the last
//! good seed stays authoritative. The caller records a failed run via
//! [`record_failure`], which writes a `tmdb_runs` row (status=failed in
//! `detail`) without touching `app_state`. A re-run after failure must
//! converge.

use jiff::Timestamp;
use serde::Serialize;
use thiserror::Error;

use crate::seed::AcquiredSeed;
use crate::store::Store;
use crate::store::writer::WriteJob;

/// Outcome of one ingest. The single source for the UI response (I5),
/// logs, and (already persisted) the `tmdb_runs` row.
#[derive(Debug, Clone)]
pub struct IngestReport {
    /// The date of the seed file actually ingested — may be earlier than
    /// the requested date (date fallback, M1.6).
    pub date_used: String,
    pub url: String,
    /// Rows loaded (after any `FILMFEST_MAX_SEED_RECORDS` cap).
    pub row_count: u64,
    /// Lines in the file (good + malformed).
    pub total_lines: u64,
    pub malformed: u64,
    pub samples: Vec<String>,
    pub deletions: u64,
    pub deleted_sample: Vec<i64>,
    pub duration_ms: i64,
}

#[derive(Debug, Error)]
pub enum IngestError {
    #[error("seed writer job failed: {0}")]
    Writer(String),
    #[error("writer channel closed: {0}")]
    Channel(String),
}

/// One entry of the `tried_dates` detail array.
#[derive(Debug, Serialize)]
struct TriedDate {
    date: String,
    status: String,
}

/// The `tmdb_runs.detail` JSON for a successful ingest.
#[derive(Debug, Serialize)]
struct OkDetail {
    status: &'static str,
    tried_dates: Vec<TriedDate>,
    attempts: u32,
    malformed: u64,
    samples: Vec<String>,
}

/// The `tmdb_runs.detail` JSON for a failed run.
#[derive(Debug, Serialize)]
struct FailureDetail {
    status: &'static str,
    error: String,
}

/// Ingest an acquired seed: LoadSeed → ApplySeedDiff. Returns the
/// report; on failure, call [`record_failure`] to persist the run.
pub async fn ingest(store: &Store, acquired: AcquiredSeed) -> Result<IngestReport, IngestError> {
    let started = Timestamp::now();
    let AcquiredSeed { file, parsed } = acquired;

    let date_used = file.date.strftime("%Y-%m-%d").to_string();
    let seed_file = file
        .path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let total_lines = parsed.total_lines;
    let malformed = parsed.malformed;
    let samples = parsed.samples.clone();
    let tried_dates: Vec<TriedDate> = file
        .tried
        .iter()
        .map(|t| TriedDate {
            date: t.date.strftime("%Y-%m-%d").to_string(),
            status: t.status.clone(),
        })
        .collect();
    let attempts = file.attempts;

    // 1. LoadSeed (the writer applies the FILMFEST_MAX_SEED_RECORDS cap).
    let row_count = reply(store, |r| WriteJob::LoadSeed {
        rows: parsed.rows,
        reply: r,
    })
    .await?;

    // 2. ApplySeedDiff (flip, delete vanished, app_state + tmdb_runs row).
    let detail = serde_json::to_string(&OkDetail {
        status: "ok",
        tried_dates,
        attempts,
        malformed,
        samples: samples.clone(),
    })
    .map_err(|e| IngestError::Writer(e.to_string()))?;
    let diff = reply(store, |r| WriteJob::ApplySeedDiff {
        seed_date: date_used.clone(),
        seed_file,
        row_count,
        run_started: started,
        detail,
        reply: r,
    })
    .await?;

    let duration_ms = (Timestamp::now() - started).abs().as_millis_f64() as i64;
    tracing::info!(
        %date_used,
        rows = row_count,
        deletions = diff.deletions,
        malformed,
        duration_ms,
        "seed ingested"
    );

    Ok(IngestReport {
        date_used,
        url: file.url,
        row_count,
        total_lines,
        malformed,
        samples,
        deletions: diff.deletions,
        deleted_sample: diff.deleted_sample,
        duration_ms,
    })
}

/// Record a failed run (acquisition failed, or ingest failed before the
/// final transaction): `tmdb_runs` row with status=failed, `app_state`
/// untouched. Best-effort from the caller's view — a failure to record
/// is still returned.
pub async fn record_failure(store: &Store, started: Timestamp, error: &str) -> Result<(), String> {
    let detail = serde_json::to_string(&FailureDetail {
        status: "failed",
        error: error.to_string(),
    })
    .map_err(|e| e.to_string())?;
    reply(store, |r| WriteJob::RecordRunFailure {
        started,
        detail,
        reply: r,
    })
    .await
    .map_err(|e| e.to_string())
}

/// Send one job over the writer channel, awaiting its oneshot reply.
/// All writer jobs reply `Result<T, String>`.
async fn reply<T: Send>(
    store: &Store,
    make: impl FnOnce(tokio::sync::oneshot::Sender<Result<T, String>>) -> WriteJob,
) -> Result<T, IngestError> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    store
        .writer_tx()
        .send(make(tx))
        .await
        .map_err(|e| IngestError::Channel(e.to_string()))?;
    rx.await
        .map_err(|e| IngestError::Channel(e.to_string()))?
        .map_err(IngestError::Writer)
}
