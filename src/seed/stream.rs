//! Seed ingest as ONE streaming pipeline: HTTP fetch → gzip decode →
//! line framing → parse → 5 000-row batches → the writer's streaming
//! load. There is no on-disk seed file and no full-file materialization;
//! the body is consumed exactly once, top to bottom, while the writer
//! inserts batches in the background under a single held transaction.
//!
//! Backpressure is structural: every stage is an `AsyncRead`/`Stream`
//! that *pulls* from the next, and the batch hand-off to the writer is a
//! bounded `mpsc`. A slow database stalls the whole chain; memory stays
//! flat.
//!
//! Failure semantics (P1 §4): any failure before the writer's final
//! transaction commits leaves `app_state` untouched — the last good seed
//! stays authoritative. The caller records a failed run via
//! [`record_failure`].

use std::io;

use async_compression::tokio::bufread::GzipDecoder;
use futures_util::{StreamExt, TryStreamExt};
use jiff::Timestamp;
use jiff::civil::Date;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{FramedRead, LinesCodec};
use tokio_util::io::StreamReader;
use tokio_util::sync::CancellationToken;

use crate::seed::acquire::{self, AcquireError, DownloadOpts};
use crate::seed::dates;
use crate::store::Store;
use crate::store::writer::{DiffResult, SeedRow, WriteJob};

/// Rows per batch handed to the writer (one insert chunk).
const BATCH: usize = 5_000;
/// Batch-channel capacity (bounded → backpressure into the pipeline).
const BATCH_CHAN: usize = 8;
/// Progress cadence: one DEBUG line per this many lines processed.
const LOG_EVERY: u64 = 100_000;
/// How many malformed lines to keep as samples for reporting.
const SAMPLES: usize = 3;
/// Sample lines are truncated to this many chars (they land in
/// tmdb_runs.detail JSON and the UI).
const SAMPLE_MAX: usize = 200;

/// One raw NDJSON line. `id`, `popularity` (job ordering), and
/// `original_title` (inspection/debugging) survive; `adult`/`video` are
/// unused downstream (project decision).
#[derive(Debug, serde::Deserialize)]
struct Line {
    id: i64,
    original_title: String,
    popularity: f64,
}

/// Malformed-line sample: the offending text (truncated).
#[derive(Debug, thiserror::Error)]
#[error("seed stream failed: {0}")]
pub struct StreamError(String);

/// Failure of a full streaming seed run (acquisition, stream, or writer).
#[derive(Debug, thiserror::Error)]
pub enum SeedStreamError {
    #[error("seed acquisition failed: {0}")]
    Acquire(#[from] AcquireError),
    #[error("{0}")]
    Stream(#[from] StreamError),
    #[error("seed writer job failed: {0}")]
    Writer(String),
    #[error("writer channel closed: {0}")]
    Channel(String),
}

/// Outcome of one ingest. The single source for the UI response, logs,
/// and (already persisted) the `tmdb_runs` row.
#[derive(Debug, Clone)]
pub struct IngestReport {
    /// The date of the seed file actually ingested — may be earlier than
    /// the requested date (date fallback, M1.6).
    pub date_used: String,
    pub url: String,
    /// Rows loaded (after any `FILMFESTIO_MAX_SEED_RECORDS` cap).
    pub row_count: u64,
    /// Lines in the stream (good + malformed).
    pub total_lines: u64,
    pub malformed: u64,
    pub samples: Vec<String>,
    pub deletions: u64,
    pub deleted_sample: Vec<i64>,
    pub duration_ms: i64,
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

/// Run one full streaming seed ingest: resolve a date, stream the body
/// through parse into the writer's load, then apply the diff. Returns the
/// report; on failure, call [`record_failure`] to persist the run.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    client: &reqwest::Client,
    store: &Store,
    base: &str,
    requested: Option<Date>,
    today: Date,
    opts: &DownloadOpts,
    max: Option<u64>,
    token: &CancellationToken,
) -> Result<IngestReport, SeedStreamError> {
    let started = Timestamp::now();
    let plan = dates::plan_dates(requested, today);
    let resolved = acquire::resolve(client, base, &plan, opts).await?;

    let date_used = resolved.date.strftime("%Y-%m-%d").to_string();
    let seed_file = resolved
        .date
        .strftime("movie_ids_%m_%d_%Y.json.gz")
        .to_string();
    let tried_dates: Vec<TriedDate> = resolved
        .tried
        .iter()
        .map(|t| TriedDate {
            date: t.date.strftime("%Y-%m-%d").to_string(),
            status: t.status.clone(),
        })
        .collect();
    let attempts = resolved.attempts;
    let url = resolved.url.clone();
    tracing::info!(%url, %date_used, "seed streaming starting");

    // Batch channel: pipeline (this task) → writer (its task). Bounded →
    // backpressure. The writer owns the receiving end inside one
    // transaction; dropping our sender is the end-of-stream signal.
    let (batch_tx, batch_rx) = mpsc::channel::<Vec<SeedRow>>(BATCH_CHAN);
    let (load_reply_tx, load_reply_rx) = oneshot::channel();
    store
        .writer_tx()
        .send(WriteJob::LoadSeedStream {
            batches: batch_rx,
            max,
            reply: load_reply_tx,
        })
        .await
        .map_err(|e| SeedStreamError::Channel(e.to_string()))?;

    // Drive the pipeline. On return, `batch_tx` is dropped → the writer
    // sees end-of-stream and commits.
    let stats = stream_rows(resolved.response, batch_tx, max, token).await?;
    let row_count = load_reply_rx
        .await
        .map_err(|e| SeedStreamError::Channel(e.to_string()))?
        .map_err(SeedStreamError::Writer)?;

    // Apply the diff (delete vanished, app_state + tmdb_runs row) — the
    // commit that makes this seed authoritative.
    let detail = serde_json::to_string(&OkDetail {
        status: "ok",
        tried_dates,
        attempts,
        malformed: stats.malformed,
        samples: stats.samples.clone(),
    })
    .map_err(|e| SeedStreamError::Writer(e.to_string()))?;
    let diff: DiffResult = reply(store, |r| WriteJob::ApplySeedDiff {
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
        malformed = stats.malformed,
        duration_ms,
        "seed ingested"
    );

    Ok(IngestReport {
        date_used,
        url,
        row_count,
        total_lines: stats.total_lines,
        malformed: stats.malformed,
        samples: stats.samples,
        deletions: diff.deletions,
        deleted_sample: diff.deleted_sample,
        duration_ms,
    })
}

/// Statistics accumulated while streaming (lines seen, good rows,
/// malformed count + samples).
struct StreamStats {
    total_lines: u64,
    malformed: u64,
    samples: Vec<String>,
}

/// The heart of the pipeline: `fetch → gzip → lines → parse → batches`.
/// Sends each 5 000-row batch into `tx`; one DEBUG line per [`LOG_EVERY`]
/// lines. Stops pulling once the `max` cap (if any) is reached.
async fn stream_rows(
    resp: reqwest::Response,
    tx: mpsc::Sender<Vec<SeedRow>>,
    max: Option<u64>,
    token: &CancellationToken,
) -> Result<StreamStats, StreamError> {
    // HTTP bytes → AsyncRead → gzip → line frames. Each stage pulls from
    // the next; a stalled writer back-pressures all the way to the socket.
    let body = resp.bytes_stream();
    let reader = StreamReader::new(body.map_err(|e| io::Error::other(format!("network: {e}"))));
    let lines = FramedRead::new(GzipDecoder::new(reader), LinesCodec::new());

    let mut total_lines = 0u64;
    let mut malformed = 0u64;
    let mut samples: Vec<String> = Vec::new();
    let mut good = 0u64;
    let mut batch: Vec<SeedRow> = Vec::with_capacity(BATCH);
    let mut next_log = LOG_EVERY;

    tracing::info!("seed stream starting");
    tokio::pin!(lines);
    while let Some(frame) = lines.next().await {
        // Cancelled (SIGINT): stop pulling. Returning an error (not `Ok`) keeps
        // the seed from applying its diff — so `seed_date` stays unset and the
        // next startup re-seeds from scratch (the partial batch the writer
        // committed is wiped by the re-seed's `DELETE FROM tmdb_seed_ids`).
        if token.is_cancelled() {
            tracing::info!(rows = total_lines, "seed stream cancelled");
            return Err(StreamError("seed stream cancelled".into()));
        }
        let line = frame.map_err(|e| StreamError(format!("line decode: {e}")))?;
        if line.is_empty() {
            continue;
        }
        total_lines += 1;
        match parse_line(&line) {
            Ok(row) => {
                if let Some(n) = max
                    && good >= n
                {
                    break; // cap reached — stop pulling from the stream
                }
                good += 1;
                batch.push(row);
                if batch.len() >= BATCH {
                    tx.send(std::mem::take(&mut batch))
                        .await
                        .map_err(|e| StreamError(format!("writer channel: {e}")))?;
                }
            }
            Err(()) => {
                malformed += 1;
                if samples.len() < SAMPLES {
                    samples.push(line[..line.len().min(SAMPLE_MAX)].to_string());
                }
            }
        }
        if total_lines >= next_log {
            tracing::debug!("seed stream in progress: {} rows", total_lines);
            next_log += LOG_EVERY;
        }
    }
    if !batch.is_empty() {
        tx.send(batch)
            .await
            .map_err(|e| StreamError(format!("writer channel: {e}")))?;
    }
    tracing::info!("seed stream done");

    if total_lines == 0 {
        return Err(StreamError(
            "seed is empty (0 lines) — not a valid seed".into(),
        ));
    }
    Ok(StreamStats {
        total_lines,
        malformed,
        samples,
    })
}

/// Parse one NDJSON line into a `SeedRow`; `Err(())` = malformed.
fn parse_line(s: &str) -> Result<SeedRow, ()> {
    let l = serde_json::from_str::<Line>(s).map_err(|_| ())?;
    Ok(SeedRow {
        id: l.id,
        original_title: l.original_title,
        popularity: l.popularity,
    })
}

/// Record a failed run (acquisition, stream, or ingest failed before the
/// final transaction): a `tmdb_runs` row with status=failed;
/// `app_state` untouched.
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
) -> Result<T, SeedStreamError> {
    let (tx, rx) = oneshot::channel();
    store
        .writer_tx()
        .send(make(tx))
        .await
        .map_err(|e| SeedStreamError::Channel(e.to_string()))?;
    rx.await
        .map_err(|e| SeedStreamError::Channel(e.to_string()))?
        .map_err(SeedStreamError::Writer)
}
