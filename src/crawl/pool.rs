//! Crawl pool — N concurrent async fetchers that turn the planner's id list
//! into writer jobs, applying the per-request lifecycle: 200 → upsert; 404 →
//! no write; 429 → honor `Retry-After` (else backoff); 5xx/network →
//! backoff; 401/403 → abort the run. Concurrency is bounded by
//! `buffer_unordered(workers)`; the writer queue is the Store's bounded
//! channel, so a full queue blocks a worker (backpressure).

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{self, StreamExt};
use jiff::Timestamp;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::store::writer::WriteJob;
use crate::tmdb::{MoviePayload, TmdbError, TmdbSource};

/// Pool tuning.
#[derive(Debug, Clone, Copy)]
pub struct PoolConfig {
    /// Concurrent fetchers.
    pub workers: usize,
    /// Retries for 429/5xx/network (giving up after this many retries).
    pub retries: u32,
    /// Exponential backoff base: 1x, 2x, 4x, … capped at 16x (prod 1s).
    pub backoff_base: Duration,
    /// CDC: a 404 deletes the movie row (a deletion), not a `not_found`. The
    /// crawl leaves it `false` (a 404 writes nothing).
    pub delete_on_404: bool,
    /// Stamped on upserted rows: `"crawl"` or `"cdc"`.
    pub updated_by: &'static str,
}

impl PoolConfig {
    /// Production defaults (overridden by config wiring in orchestration).
    pub fn production() -> Self {
        Self {
            workers: 24,
            retries: 5,
            backoff_base: Duration::from_secs(1),
            delete_on_404: false,
            updated_by: "crawl",
        }
    }
}

/// Shared run-abort signal: a 401/403 sets the flag and records the reason.
struct Abort {
    flag: AtomicBool,
    reason: Mutex<Option<String>>,
}

/// In-memory progress snapshot, shared via `Arc` across workers and the
/// UI poll / log ticker. `done == ok + not_found + failed` once settled.
#[derive(Debug)]
pub struct CrawlProgress {
    done: AtomicU64,
    total: AtomicU64,
    ok: AtomicU64,
    not_found: AtomicU64,
    deletions: AtomicU64,
    failed: AtomicU64,
    /// 429 rate-limit responses observed (retried); does not bump `done`.
    rate_limited: AtomicU64,
    /// Sample of deleted ids (a 404 in CDC), capped at 100 — feeds the run row.
    deleted_ids: Mutex<Vec<i64>>,
    started_millis: AtomicI64,
}

impl CrawlProgress {
    pub fn new(total: u64) -> Self {
        Self {
            done: AtomicU64::new(0),
            total: AtomicU64::new(total),
            ok: AtomicU64::new(0),
            not_found: AtomicU64::new(0),
            deletions: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
            deleted_ids: Mutex::new(Vec::new()),
            started_millis: AtomicI64::new(Timestamp::now().as_millisecond()),
        }
    }
    pub fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }
    pub fn done(&self) -> u64 {
        self.done.load(Ordering::Relaxed)
    }
    pub fn ok(&self) -> u64 {
        self.ok.load(Ordering::Relaxed)
    }
    pub fn not_found(&self) -> u64 {
        self.not_found.load(Ordering::Relaxed)
    }
    pub fn deletions(&self) -> u64 {
        self.deletions.load(Ordering::Relaxed)
    }
    /// Record a deleted id in the sample (capped at 100 for the run row).
    pub fn record_deletion(&self, id: i64) {
        let mut v = self.deleted_ids.lock().unwrap();
        if v.len() < 100 {
            v.push(id);
        }
    }
    /// The collected deleted-id sample (≤ 100).
    pub fn deleted_sample(&self) -> Vec<i64> {
        self.deleted_ids.lock().unwrap().clone()
    }
    pub fn failed(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }
    pub fn rate_limited(&self) -> u64 {
        self.rate_limited.load(Ordering::Relaxed)
    }
    /// Count a 429 response (a retry, not a settled id — does not bump `done`).
    pub fn count_rate_limited(&self) {
        self.rate_limited.fetch_add(1, Ordering::Relaxed);
    }
    pub fn started_at(&self) -> Timestamp {
        Timestamp::from_millisecond(self.started_millis.load(Ordering::Relaxed))
            .expect("valid started timestamp")
    }
    fn bump(&self, counter: &AtomicU64) {
        self.done.fetch_add(1, Ordering::Relaxed);
        counter.fetch_add(1, Ordering::Relaxed);
    }
    fn bump_done_only(&self) {
        self.done.fetch_add(1, Ordering::Relaxed);
    }
}

/// Run the pool over `ids`. `Ok(())` when every id settles; `Err(reason)` if
/// the run aborted on a 401/403. `client` is any [`TmdbSource`] (the live
/// client, or a `CachingSource`); pacing lives in the source, not here.
pub async fn run<S: TmdbSource>(
    ids: Vec<i64>,
    client: &S,
    writer_tx: &mpsc::Sender<WriteJob>,
    progress: &CrawlProgress,
    cfg: &PoolConfig,
    token: &CancellationToken,
) -> Result<(), String> {
    let abort = Arc::new(Abort {
        flag: AtomicBool::new(false),
        reason: Mutex::new(None),
    });

    stream::iter(ids)
        .map({
            let abort = abort.clone();
            move |id| {
                let (client, writer_tx, progress, cfg, token) =
                    (client, writer_tx, progress, cfg, token);
                let abort = abort.clone();
                async move {
                    // Cancelled (shutdown): skip, don't fetch.
                    if token.is_cancelled() {
                        return Ok(());
                    }
                    // Already aborted (a concurrent 401/403): skip, don't fetch.
                    if abort.flag.load(Ordering::Relaxed) {
                        return Ok(());
                    }
                    fetch_and_write(id, client, writer_tx, progress, &abort, cfg, token).await
                }
            }
        })
        .buffer_unordered(cfg.workers)
        .for_each(|_| async {})
        .await;

    if abort.flag.load(Ordering::Relaxed) {
        return Err(abort
            .reason
            .lock()
            .unwrap()
            .clone()
            .unwrap_or("aborted".into()));
    }
    Ok(())
}

/// The log line for a progress snapshot: `done/total (pct) rate/s eta/s
/// ok=… not_found=… failed=…` (the log ticker uses it). `rate` is the
/// per-second throughput over the *most recent interval* — the caller measures
/// it (from the previous sample) so the line reflects current speed rather than
/// a cumulative average, which decays toward the steady rate and misleads
/// during an initial burst. `avg_batch` is the writer's average upsert-batch
/// size over the same interval (`None` when nothing committed) — higher means
/// more commit amortization. `cache_hit` is the response-cache hit rate over
/// the same interval, as a percentage (`None` → 0.0; `off` mode is always 0.0
/// because every fetch hits the origin).
pub fn progress_line(
    p: &CrawlProgress,
    rate: f64,
    avg_batch: Option<f64>,
    cache_hit: Option<f64>,
    label: &str,
) -> String {
    let done = p.done();
    let total = p.total();
    let pct = (done * 100).checked_div(total).unwrap_or(100);
    let eta = if rate > 0.0 {
        (total - done) as f64 / rate
    } else {
        0.0
    };
    let eta_h = crate::util::humanize_secs(eta);
    let batch = avg_batch.map_or("0.0".to_string(), |b| format!("{b:.1}"));
    let cache = cache_hit.map_or("0.0".to_string(), |c| format!("{c:.1}"));
    format!(
        "{label} in progress: {done}/{total} ({pct}%) rate={rate:.1}/s eta={eta_h} ok={} not_found={} deletions={} failed={} rate_limited={} batch_size={batch} cache_hit={cache}%",
        p.ok(),
        p.not_found(),
        p.deletions(),
        p.failed(),
        p.rate_limited()
    )
}

/// One id through the full lifecycle: fetch (with retry/backoff), then either
/// queue the upsert (200) or record the outcome with no write.
async fn fetch_and_write<S: TmdbSource>(
    id: i64,
    client: &S,
    writer_tx: &mpsc::Sender<WriteJob>,
    progress: &CrawlProgress,
    abort: &Abort,
    cfg: &PoolConfig,
    token: &CancellationToken,
) -> Result<(), TmdbError> {
    let payload = match fetch_with_retry(id, client, cfg, progress, token).await {
        Ok(p) => p,
        // 404: no retry. CDC deletes the row (a deletion); the crawl writes
        // nothing (counted not_found).
        Err(TmdbError::NotFound { .. }) => {
            if cfg.delete_on_404 {
                let (reply_tx, reply_rx) = oneshot::channel();
                let sent = writer_tx
                    .send(WriteJob::DeleteMovie {
                        id,
                        reply: reply_tx,
                    })
                    .await
                    .is_ok();
                match (sent, reply_rx.await) {
                    (true, Ok(Ok(_rows))) => {
                        progress.record_deletion(id);
                        progress.bump(&progress.deletions);
                    }
                    _ => progress.bump(&progress.failed),
                }
            } else {
                progress.bump(&progress.not_found);
            }
            return Ok(());
        }
        // 401/403: bad key — abort the whole run.
        Err(TmdbError::Auth { status, ex }) => {
            progress.bump_done_only();
            abort.flag.store(true, Ordering::Relaxed);
            *abort.reason.lock().unwrap() = Some(format!("bad TMDB API key (HTTP {status})"));
            return Err(TmdbError::Auth { status, ex });
        }
        // Cancelled (SIGINT mid-fetch): skip, no tally — the id stays unfetched.
        Err(TmdbError::Cancelled) => return Ok(()),
        // Retries exhausted (429/5xx/network/BadBody): no write, keep going.
        Err(e) => {
            progress.bump(&progress.failed);
            return Err(e);
        }
    };

    // 200: queue the upsert. `send` blocks when the bounded writer channel is
    // full (backpressure); we then await the commit before counting it ok, so
    // "done" means durably written (a failed write counts as failed).
    let (reply_tx, reply_rx) = oneshot::channel();
    writer_tx
        .send(WriteJob::UpsertMovie {
            payload: Box::new(payload),
            updated_by: cfg.updated_by,
            reply: reply_tx,
        })
        .await
        .map_err(|_| TmdbError::Network("writer channel closed".into()))?;
    match reply_rx.await {
        Ok(Ok(())) => progress.bump(&progress.ok),
        _ => progress.bump(&progress.failed),
    }
    Ok(())
}

/// Fetch one movie, pacing via the shared limiter and applying the retry
/// policy. `NotFound`/`Auth` return immediately (no retry); `RateLimited`
/// honors `Retry-After` (else backoff); `Server`/`Network`/`BadBody` back off
/// up to `retries`.
async fn fetch_with_retry<S: TmdbSource>(
    id: i64,
    client: &S,
    cfg: &PoolConfig,
    progress: &CrawlProgress,
    token: &CancellationToken,
) -> Result<MoviePayload, TmdbError> {
    let mut attempt = 0u32;
    loop {
        // Race the fetch against the cancel token so a hung/slow response is
        // dropped the instant SIGINT lands — cancellation is abortive *within*
        // an item, not just between them.
        let result = tokio::select! {
            r = client.movie(id) => r,
            _ = token.cancelled() => return Err(TmdbError::Cancelled),
        };
        match result {
            Ok(p) => return Ok(p),
            Err(TmdbError::NotFound { ex, .. }) => return Err(TmdbError::NotFound { id, ex }),
            Err(TmdbError::Auth { status, ex }) => return Err(TmdbError::Auth { status, ex }),
            Err(e) => {
                attempt += 1;
                if attempt > cfg.retries {
                    return Err(e);
                }
                if matches!(&e, TmdbError::RateLimited { .. }) {
                    progress.count_rate_limited();
                }
                let wait = match &e {
                    // Server's advised wait (already capped at 60 s by the client).
                    TmdbError::RateLimited {
                        retry_after: Some(d),
                        ..
                    } => *d,
                    // No advice (or non-429) → exponential backoff + 25% jitter.
                    _ => backoff_delay(cfg.backoff_base, attempt)
                        .mul_f64(1.0 + rand::random::<f64>() * 0.25),
                };
                // Race the backoff sleep against the token too (don't sit out a
                // backoff after a cancel).
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = token.cancelled() => return Err(TmdbError::Cancelled),
                };
            }
        }
    }
}

/// Deterministic exponential backoff base: `base * 2^(attempt-1)`, capped at
/// `base * 16`. Jitter is applied by the caller.
pub fn backoff_delay(base: Duration, attempt: u32) -> Duration {
    let exp = attempt.saturating_sub(1).min(4);
    base * 2u32.pow(exp)
}
