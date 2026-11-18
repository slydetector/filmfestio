//! Daemon state machine: `Mode { Steady, Seeding, Crawl, Paused }`.
//!
//! Transitions are the only mutators: each one logs, persists
//! `app_state.last_mode_change_at` via a writer job, and broadcasts the
//! new mode. Seeding is single-flight — `begin_seed` is an atomic
//! Steady→Seeding transition; anything else returns the current mode.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use serde::Serialize;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cache::valkey::ValkeyCache;
use crate::cache::{CacheMode, CacheStats, CachingSource};
use crate::crawl::pool::CrawlProgress;
use crate::crawl::{planner, pool};
use crate::seed;
use crate::seed::acquire::DownloadOpts;
use crate::seed::stream::{self, IngestReport, SeedStreamError};
use crate::store::Store;
use crate::store::writer::{self, WriteJob};
use crate::tmdb::{TmdbClient, TmdbSource};

/// Daemon operating mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Normal operation.
    Steady,
    /// A seed run is in progress (single-flight).
    Seeding,
    /// A TMDB crawl is in progress (single-flight). Seed + crawl.
    Crawl,
    /// Operator-paused: no new seed/crawl runs are accepted.
    Paused,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Steady => "steady",
            Mode::Seeding => "seeding",
            Mode::Crawl => "crawl",
            Mode::Paused => "paused",
        }
    }
}

/// Crawl run parameters (from `Config`), used to build the pool + limiter.
#[derive(Debug, Clone)]
pub struct CrawlConfig {
    pub rps: u32,
    pub workers: usize,
    pub retries: u32,
    /// Log-ticker interval; `Duration::ZERO` = off.
    pub progress_interval: Duration,
    /// Dev/testing cap on items per run (per-run `limit` takes precedence).
    pub crawl_limit: Option<u64>,
    /// Default response-cache mode (per-run `cache` override takes precedence).
    pub cache_mode: CacheMode,
    /// Valkey URL for the response cache (used by auto/only).
    pub cache_url: String,
}

/// The single source for a completed crawl's run row, logs, and API response.
#[derive(Debug, Clone, Copy)]
pub struct CrawlReport {
    pub ids: i64,
    pub upserts: i64,
    pub not_found: i64,
    pub failures: i64,
    pub duration_ms: i64,
    pub aborted: bool,
}

/// Failure of a full crawl run.
#[derive(Debug, thiserror::Error)]
pub enum CrawlRunError {
    #[error("TMDB key validation failed: {0}")]
    Key(String),
    #[error("plan failed: {0}")]
    Plan(String),
    #[error("cache unavailable: {0}")]
    Cache(String),
    #[error("crawl run failed: {0}")]
    Run(String),
}

/// A completed mode transition, broadcast to subscribers.
#[derive(Debug, Clone, Serialize)]
pub struct ModeEvent {
    pub mode: Mode,
    pub at: String,
}

/// Failure of a full streaming seed run.
#[derive(Debug, thiserror::Error)]
pub enum SeedRunError {
    #[error("seed run failed: {0}")]
    Run(#[source] SeedStreamError),
}

/// The daemon core: store + state machine + seed orchestration.
pub struct Daemon {
    store: Arc<Store>,
    mode: Arc<Mutex<Mode>>,
    events: tokio::sync::broadcast::Sender<ModeEvent>,
    /// Base URL for seed downloads (injectable for tests).
    seed_base: String,
    /// TMDB client (key validation + the pool's fetches). Owns the rate
    /// limiter, which paces real API calls (a cache hit never reaches it).
    tmdb: Arc<TmdbClient>,
    /// Crawl run parameters.
    crawl: CrawlConfig,
    /// The in-flight crawl's progress, or `None` when not crawling. Read by the
    /// UI poll (`/api/status`).
    current_progress: Arc<RwLock<Option<Arc<CrawlProgress>>>>,
    /// Cancels the in-flight crawl on shutdown, so the writer can drain and the
    /// store can close cleanly within the budget (a running crawl would else
    /// keep the writer channel open until it finishes).
    cancel: CancellationToken,
    /// The in-flight crawl task (auto- or start-crawl), if any. Shutdown cancels
    /// and joins this before closing the store, so the run's post-pool work
    /// (record the run row and persist the mode) completes while the pool is open.
    crawl_task: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl Daemon {
    pub fn new(
        store: Arc<Store>,
        seed_base: String,
        tmdb: Arc<TmdbClient>,
        crawl: CrawlConfig,
    ) -> Arc<Self> {
        let (events, _) = tokio::sync::broadcast::channel(16);
        Arc::new(Self {
            store,
            mode: Arc::new(Mutex::new(Mode::Steady)),
            events,
            seed_base,
            tmdb,
            crawl,
            current_progress: Arc::new(RwLock::new(None)),
            cancel: CancellationToken::new(),
            crawl_task: Arc::new(Mutex::new(None)),
        })
    }

    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// Cancel the in-flight crawl (called on shutdown). The pool stops pulling
    /// new ids; in-flight fetches finish, then the writer drains the bounded
    /// queue and the store closes cleanly.
    pub fn cancel_crawl(&self) {
        self.cancel.cancel();
    }

    /// Launch a crawl as a tracked background task. The handle is stored in
    /// `crawl_task` so shutdown can cancel + join it before closing the store.
    /// `label` names the completion log. Fire-and-forget.
    pub fn spawn_crawl(
        self: Arc<Self>,
        limit: Option<u64>,
        cache: Option<CacheMode>,
        label: &'static str,
    ) {
        let label = label.to_string();
        let daemon = self.clone();
        let child = tokio::spawn(async move {
            let res = daemon.run_crawl(limit, cache).await;
            match &res {
                Ok(r) => tracing::info!(
                    ids = r.ids,
                    upserts = r.upserts,
                    not_found = r.not_found,
                    failures = r.failures,
                    "{label} complete"
                ),
                Err(e) => tracing::error!(%e, "{label} failed"),
            }
            *daemon.crawl_task.lock().unwrap() = None; // clear on completion
        });
        *self.crawl_task.lock().unwrap() = Some(child);
    }

    /// Take the in-flight crawl handle out (so shutdown can join it before
    /// closing the store). `None` when not crawling.
    pub fn take_crawl_task(&self) -> Option<JoinHandle<()>> {
        self.crawl_task.lock().unwrap().take()
    }

    pub fn mode(&self) -> Mode {
        *self.mode.lock().unwrap()
    }

    /// The in-flight crawl's progress, or `None` when not crawling.
    pub fn crawl_progress(&self) -> Option<Arc<CrawlProgress>> {
        self.current_progress.read().unwrap().clone()
    }

    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<ModeEvent> {
        self.events.subscribe()
    }

    /// Atomic Steady→Seeding. `Err(current)` if not allowed (single-flight:
    /// `Seeding`, or operator `Paused`).
    pub async fn begin_seed(&self) -> Result<(), Mode> {
        let allowed = {
            let mut m = self.mode.lock().unwrap();
            if *m == Mode::Steady {
                *m = Mode::Seeding;
                true
            } else {
                false
            }
        };
        if !allowed {
            return Err(self.mode());
        }
        self.persist(Mode::Seeding).await;
        Ok(())
    }

    /// Seeding→Steady (run finished, success or failure).
    pub async fn end_seed(&self) {
        self.persist(Mode::Steady).await;
    }

    /// Atomic Steady→Crawl. `Err(current)` if not allowed (single-flight: a
    /// second `start-crawl` while Crawl, or operator `Paused`).
    pub async fn begin_crawl(&self) -> Result<(), Mode> {
        let allowed = {
            let mut m = self.mode.lock().unwrap();
            if *m == Mode::Steady {
                *m = Mode::Crawl;
                true
            } else {
                false
            }
        };
        if !allowed {
            return Err(self.mode());
        }
        self.persist(Mode::Crawl).await;
        Ok(())
    }

    /// Crawl→Steady (run finished, success or failure).
    pub async fn end_crawl(&self) {
        *self.current_progress.write().unwrap() = None;
        self.persist(Mode::Steady).await;
    }

    /// One full TMDB crawl: validate key → plan unfetched ids (popularity,
    /// `limit`) → run the pool → record the `tmdb_runs` row + `app_state`
    /// rollups. The caller must have called `begin_crawl` first; this returns
    /// the daemon to `Steady` on every path. `limit` (per-run) takes
    /// precedence over the config `crawl_limit`.
    pub async fn run_crawl(
        &self,
        limit: Option<u64>,
        cache: Option<CacheMode>,
    ) -> Result<CrawlReport, CrawlRunError> {
        let started = Timestamp::now();
        let effective_limit = limit.or(self.crawl.crawl_limit);
        let effective_cache = cache.unwrap_or(self.crawl.cache_mode);

        // Shared per-window cache hit/miss tally — the ticker reports the hit-rate.
        let cache_stats = Arc::new(CacheStats::new());
        // Build the fetch source (live client, or a caching decorator). In
        // `only` mode there is no API, so `validate_key` is a no-op.
        let source = match self
            .build_source(effective_cache, cache_stats.clone())
            .await
        {
            Ok(s) => s,
            Err(e) => {
                self.finish_failed(started, self.crawl.cache_mode).await;
                return Err(e);
            }
        };

        // (1) Fail fast on a bad key — no crawl without a valid key. A failed
        // key still records a run row (status 'failed').
        if let Err(e) = source.validate_key().await {
            self.finish_failed(started, effective_cache).await;
            return Err(CrawlRunError::Key(e.to_string()));
        }

        // (3) Plan the unfetched ids (popularity-ordered, capped by `limit`).
        let mut opts = planner::PlanOptions::new();
        if let Some(n) = effective_limit {
            opts = opts.with_limit(n as usize);
        }
        let plan = match planner::plan(&self.store.pool(), opts).await {
            Ok(p) => p,
            Err(e) => {
                self.finish_failed(started, effective_cache).await;
                return Err(CrawlRunError::Plan(e.to_string()));
            }
        };

        let progress = Arc::new(CrawlProgress::new(plan.total as u64));
        *self.current_progress.write().unwrap() = Some(progress.clone());

        // Log ticker (time-based, `progress_interval`; off when zero).
        let ticker = self.spawn_ticker(progress.clone(), cache_stats.clone());

        // (4) Run the pool over the id list.
        let res = pool::run(
            plan.ids,
            &source,
            &self.store.writer_tx(),
            &progress,
            &pool::PoolConfig {
                workers: self.crawl.workers,
                retries: self.crawl.retries,
                backoff_base: Duration::from_secs(1),
            },
            &self.cancel,
        )
        .await;

        // Aborted when the run errored *or* was cancelled mid-run (SIGINT
        // returns `Ok` from the pool — it's a clean early stop, not a failure).
        let aborted = res.is_err() || self.cancel.is_cancelled();
        let report = CrawlReport {
            ids: plan.total as i64,
            upserts: progress.ok() as i64,
            not_found: progress.not_found() as i64,
            failures: progress.failed() as i64,
            duration_ms: (Timestamp::now() - started).as_millis() as i64,
            aborted,
        };
        let run_err = res.map_err(CrawlRunError::Run);

        // Final progress line + stop the ticker.
        tracing::info!(
            done = progress.done(),
            total = progress.total(),
            ok = progress.ok(),
            not_found = progress.not_found(),
            failed = progress.failed(),
            rate_limited = progress.rate_limited(),
            cache = effective_cache.as_str(),
            duration = crate::util::humanize_secs(report.duration_ms as f64 / 1000.0),
            "crawl complete"
        );
        ticker.abort();

        // (5) Record the run (always) and the rollups (only on success).
        let failed = run_err.is_err();
        self.record_crawl(started, &report, failed, effective_cache)
            .await;
        self.end_crawl().await;

        run_err.map(|()| report)
    }

    /// Build the fetch source for a run: the live client in `off` mode, or a
    /// `CachingSource` in front of it (auto/only). In `auto`/`only` the cache
    /// must be reachable (bounded `ValkeyCache::connect`).
    async fn build_source(
        &self,
        mode: CacheMode,
        stats: Arc<CacheStats>,
    ) -> Result<CachingSource<ValkeyCache>, CrawlRunError> {
        let cache: Option<Arc<ValkeyCache>> = match mode {
            CacheMode::Off => None,
            _ => Some(Arc::new(
                ValkeyCache::connect(&self.crawl.cache_url)
                    .await
                    .map_err(|e| CrawlRunError::Cache(e.to_string()))?,
            )),
        };
        Ok(CachingSource::new(self.tmdb.clone(), cache, mode).with_stats(stats))
    }

    /// Record a zeroed, failed run row and return to Steady (early-failure
    /// paths: bad key, plan error).
    async fn finish_failed(&self, started: Timestamp, cache: CacheMode) {
        let report = CrawlReport {
            ids: 0,
            upserts: 0,
            not_found: 0,
            failures: 0,
            duration_ms: (Timestamp::now() - started).as_millis() as i64,
            aborted: false,
        };
        self.record_crawl(started, &report, true, cache).await;
        self.end_crawl().await;
    }

    /// Record a `tmdb_runs` row (always) and, on success, refresh the
    /// `app_state` rollups (`crawl_started_at`, `crawl_finished_at`,
    /// `movies_ok`). A failed run leaves the rollups at their last good values.
    async fn record_crawl(
        &self,
        started: Timestamp,
        report: &CrawlReport,
        failed: bool,
        cache: CacheMode,
    ) {
        let status = if failed { "failed" } else { "ok" };
        let detail = serde_json::json!({
            "status": status,
            "rate": self.crawl.rps,
            "workers": self.crawl.workers,
            "cache": cache.as_str(),
            "aborted": report.aborted,
        })
        .to_string();
        let fin = Timestamp::now();
        let movie_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies")
            .fetch_one(&self.store.pool())
            .await
            .unwrap_or(0);
        if let Err(e) = sqlx::query(
            "INSERT INTO tmdb_runs (kind, detail, ids, upserts, not_found, failures, duration_ms, started_at, finished_at) VALUES ('crawl', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .bind(&detail)
        .bind(report.ids)
        .bind(report.upserts)
        .bind(report.not_found)
        .bind(report.failures)
        .bind(report.duration_ms)
        .bind(started.to_string())
        .bind(fin.to_string())
        .execute(&self.store.pool())
        .await
        {
            tracing::error!(%e, "failed to record crawl run");
        }
        if !failed {
            match sqlx::query(
                "UPDATE app_state SET crawl_started_at = ?1, crawl_finished_at = ?2, movies_ok = ?3 WHERE id = 1",
            )
            .bind(started.to_string())
            .bind(fin.to_string())
            .bind(movie_count)
            .execute(&self.store.pool())
            .await
            {
                Ok(_) => {}
                Err(e) => tracing::error!(%e, "failed to update crawl rollups"),
            }
        }
    }

    /// A time-based ticker: sample the progress every `progress_interval` and
    /// log a line; stops when the run is done. `None` when the interval is 0.
    fn spawn_ticker(
        &self,
        progress: Arc<CrawlProgress>,
        cache_stats: Arc<CacheStats>,
    ) -> tokio::task::JoinHandle<()> {
        let interval = self.crawl.progress_interval;
        let progress2 = progress.clone();
        let batch_stats = self.store.batch_stats();
        tokio::spawn(async move {
            if interval == Duration::ZERO {
                return;
            }
            let mut t = tokio::time::interval(interval);
            t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            t.tick().await; // first tick is immediate; skip it
            // Rate is measured over the most recent interval (the ticker cadence),
            // not as a cumulative average — so the line reflects the current crawl
            // speed rather than decaying toward it.
            let mut prev_done = progress2.done();
            let mut prev_time = Timestamp::now();
            loop {
                t.tick().await;
                let now = Timestamp::now();
                let done = progress2.done();
                let window = (now - prev_time).as_millis() as f64 / 1000.0;
                let rate = if window > 0.0 {
                    (done - prev_done) as f64 / window
                } else {
                    0.0
                };
                prev_done = done;
                prev_time = now;
                if done >= progress2.total() {
                    break;
                }
                let avg_batch = batch_stats.take_avg();
                let cache_hit = cache_stats.take_hit_rate();
                tracing::info!(
                    "{}",
                    pool::progress_line(&progress2, rate, avg_batch, cache_hit)
                );
            }
        })
    }

    /// Operator pause: no new seed runs are accepted until resume.
    pub async fn pause(&self) {
        self.persist(Mode::Paused).await;
    }

    /// Operator resume: back to steady (does not start a seed run).
    pub async fn resume(&self) {
        self.persist(Mode::Steady).await;
    }

    /// One full streaming seed run (resolve → stream → load → diff), with
    /// failure recording. The caller must have called `begin_seed` first;
    /// this returns the daemon to `Steady` on every path.
    pub async fn run_seed(&self, requested: Option<Date>) -> Result<IngestReport, SeedRunError> {
        let started = Timestamp::now();
        let today = Timestamp::now().to_zoned_datetime(TimeZone::UTC).date();

        let report = stream::run(
            &seed::acquire::client(),
            &self.store,
            &self.seed_base,
            requested,
            today,
            &DownloadOpts::production(),
            self.store.max_seed_records(),
            &self.cancel,
        )
        .await;

        match report {
            Ok(report) => {
                self.end_seed().await;
                Ok(report)
            }
            Err(e) => {
                self.record_fail(started, &e.to_string()).await;
                self.end_seed().await;
                Err(SeedRunError::Run(e))
            }
        }
    }

    /// Startup hook: auto-seed when no seed has ever been ingested.
    pub async fn startup(self: Arc<Self>) {
        let seeded: Option<String> =
            sqlx::query_scalar("SELECT seed_date FROM app_state WHERE id = 1")
                .fetch_one(&self.store.pool())
                .await
                .ok()
                .flatten();
        match seeded {
            Some(d) => tracing::info!(%d, "seed already ingested — steady"),
            None => {
                tracing::info!("no seed ingested yet — auto-seed starting");
                if self.begin_seed().await.is_err() {
                    tracing::debug!("auto-seed skipped: not in steady mode");
                    return;
                }
                match self.run_seed(None).await {
                    Ok(r) => {
                        tracing::info!(date = %r.date_used, rows = r.row_count, "auto-seed complete")
                    }
                    Err(e) => tracing::error!(%e, "auto-seed failed"),
                }
            }
        }

        // Cancelled mid-seed (SIGINT): don't kick off the auto-crawl.
        if self.cancel.is_cancelled() {
            tracing::info!("cancelled — skipping auto-crawl");
            return;
        }

        // Auto-crawl on first startup: after the seed, if the corpus has no
        // `tmdb_movies` rows yet (empty), run a crawl to completion. An
        // already-partial corpus does NOT auto-crawl (resume is an explicit
        // action).
        let movies: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies")
            .fetch_one(&self.store.pool())
            .await
            .unwrap_or(0);
        if movies == 0 {
            tracing::info!("corpus empty — auto-crawl starting");
            if self.begin_crawl().await.is_ok() {
                self.spawn_crawl(None, None, "auto-crawl");
            }
        } else {
            tracing::info!(movies, "corpus present — no auto-crawl");
        }
    }

    async fn record_fail(&self, started: Timestamp, detail: &str) {
        if let Err(e) = stream::record_failure(&self.store, started, detail).await {
            tracing::error!(%e, "failed to record seed failure");
        }
    }

    async fn persist(&self, mode: Mode) {
        let at = writer::now_utc_str();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let sent = self
            .store
            .writer_tx()
            .send(WriteJob::SetMode {
                mode: mode.as_str().to_string(),
                at: at.clone(),
                reply: tx,
            })
            .await;
        let ok = sent.is_ok() && rx.await.ok().is_some_and(|r| r.is_ok());
        if !ok {
            tracing::error!("failed to persist mode change");
        }
        *self.mode.lock().unwrap() = mode;
        tracing::info!(mode = mode.as_str(), "mode change");
        let _ = self.events.send(ModeEvent { mode, at });
    }
}

#[cfg(test)]
mod tests {
    use crate::util::humanize_secs;

    #[test]
    fn humanize_secs_formats() {
        assert_eq!(humanize_secs(0.0), "0s");
        assert_eq!(humanize_secs(30.0), "30s");
        assert_eq!(humanize_secs(1485.0), "24m45s");
        assert_eq!(humanize_secs(600.0), "10m");
        assert_eq!(humanize_secs(11061.0), "3h4m21s");
        assert_eq!(humanize_secs(3600.0), "1h");
        assert_eq!(humanize_secs(3661.0), "1h1m1s");
    }
}
