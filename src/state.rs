//! Daemon state machine: `Mode { Steady, Seeding, Crawl, Cdc }`.
//!
//! Transitions are the only mutators: each one logs, persists
//! `app_state.last_mode_change_at` via a writer job, and broadcasts the
//! new mode. Seeding is single-flight — `begin_seed` is an atomic
//! Steady→Seeding transition; anything else returns the current mode.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use jiff::Span;
use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use serde::Serialize;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cache::valkey::ValkeyCache;
use crate::cache::{CacheMode, CacheStats, CachingSource};
use crate::cdc;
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
    /// A CDC increment run is in progress (single-flight).
    Cdc,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Steady => "steady",
            Mode::Seeding => "seeding",
            Mode::Crawl => "crawl",
            Mode::Cdc => "cdc",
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
    /// Valkey URL for the response cache. **Presence** turns the cache on
    /// (`readwrite` for the crawl, `refresh` for CDC); `None` = off.
    pub cache_url: Option<String>,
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

/// Failure of a full CDC run.
#[derive(Debug, thiserror::Error)]
pub enum CdcRunError {
    /// No processed-through cursor set (run a crawl first).
    #[error("no processed-through cursor — run a crawl before cdc")]
    NoCursor,
    #[error("TMDB key validation failed: {0}")]
    Key(String),
    #[error("enumeration failed: {0}")]
    Enum(String),
    #[error("cache unavailable: {0}")]
    Cache(String),
    #[error("cdc run failed: {0}")]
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
    /// The daily CDC fire time: UTC midnight + this delay. The re-fetch reuses
    /// `self.tmdb` + `crawl` (single-flight, so they share the rate limiter).
    cdc_delay: Duration,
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
        cdc_delay: Duration,
    ) -> Arc<Self> {
        let (events, _) = tokio::sync::broadcast::channel(16);
        Arc::new(Self {
            store,
            mode: Arc::new(Mutex::new(Mode::Steady)),
            events,
            seed_base,
            tmdb,
            crawl,
            cdc_delay,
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
    pub fn spawn_crawl(self: Arc<Self>, limit: Option<u64>, label: &'static str) {
        let label = label.to_string();
        let daemon = self.clone();
        let child = tokio::spawn(async move {
            let res = daemon.run_crawl(limit).await;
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

    /// Launch a CDC run as a tracked background task (the caller must have
    /// called `begin_cdc` first). Runs `run_cdc`, then `end_cdc` (returns to
    /// Steady). Fire-and-forget.
    pub fn spawn_cdc(self: Arc<Self>, limit: Option<u64>, label: &'static str) {
        let label = label.to_string();
        let daemon = self.clone();
        let child = tokio::spawn(async move {
            let res = daemon.run_cdc(limit).await;
            match &res {
                Ok(r) => tracing::info!(
                    ids = r.ids,
                    upserts = r.upserts,
                    deletions = r.deletions,
                    failures = r.failures,
                    "{label} complete"
                ),
                Err(e) => tracing::error!(%e, "{label} failed"),
            }
            // Reclaim all freelist pages (the CDC is the only steady-state
            // deletion source, and no more writes are expected until the next
            // run). A no-op when `auto_vacuum` isn't applied or the freelist
            // is empty.
            daemon.vacuum().await;
            daemon.end_cdc().await;
            *daemon.crawl_task.lock().unwrap() = None; // clear on completion
        });
        *self.crawl_task.lock().unwrap() = Some(child);
    }

    /// Incremental vacuum (all freelist pages) through the writer. A no-op
    /// when `auto_vacuum` isn't applied or the freelist is empty. Logs the
    /// pages reclaimed and the elapsed time.
    async fn vacuum(&self) {
        let t = std::time::Instant::now();
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self
            .store
            .writer_tx()
            .send(WriteJob::Vacuum { reply: tx })
            .await
            .is_ok()
        {
            match rx.await {
                Ok(Ok(pages)) => tracing::info!(
                    pages_reclaimed = pages,
                    elapsed_ms = t.elapsed().as_millis(),
                    "cdc vacuum complete"
                ),
                Ok(Err(e)) => tracing::error!(%e, "cdc vacuum failed"),
                Err(_) => tracing::error!("cdc vacuum reply dropped"),
            }
        }
    }

    /// Spawn a backfill of one past day (`YYYY-MM-DD`). Single-flight via
    /// `begin_cdc`/`end_cdc` (the caller must have called `begin_cdc` first).
    pub fn spawn_backfill(self: Arc<Self>, day: String, label: &'static str) {
        let label = label.to_string();
        let daemon = self.clone();
        let child = tokio::spawn(async move {
            let res = daemon.run_backfill(&day).await;
            match &res {
                Ok(r) => tracing::info!(
                    ids = r.ids,
                    upserts = r.upserts,
                    deletions = r.deletions,
                    failures = r.failures,
                    "{label} complete"
                ),
                Err(e) => tracing::error!(%e, "{label} failed"),
            }
            daemon.end_cdc().await;
            *daemon.crawl_task.lock().unwrap() = None; // clear on completion
        });
        *self.crawl_task.lock().unwrap() = Some(child);
    }

    /// Spawn the daily CDC scheduler (always on). Each fire lands at UTC
    /// midnight + `cdc_delay` and attempts `begin_cdc` → `run_cdc` → `end_cdc`
    /// (a fire that can't acquire `Steady` is skipped; a pre-crawl fire is a
    /// `NoCursor` no-op). A missed fire is not special-cased — the next fire's
    /// enumerator just widens the `(cursor, yesterday]` catch-up window.
    /// Returns the handle so shutdown can abort it (it's a long-lived sleep
    /// loop, not a short run to join).
    pub fn spawn_scheduler(self: Arc<Self>) -> JoinHandle<()> {
        let delay = self.cdc_delay;
        let daemon = self.clone();
        tokio::spawn(async move {
            loop {
                let now = Timestamp::now();
                let tz = TimeZone::UTC;
                let today = now.to_zoned_datetime(tz.clone()).date();
                let fire_today = (today.to_zoned_datetime(tz.clone()).unwrap() + delay).timestamp();
                let fire_tomorrow = ((today + Span::new().days(1)).to_zoned_datetime(tz).unwrap()
                    + delay)
                    .timestamp();
                // Today's fire if it's still ahead, else tomorrow's.
                let next_fire = if fire_today > now {
                    fire_today
                } else {
                    fire_tomorrow
                };
                let sleep_for = (next_fire - now).as_secs_f64();
                tracing::info!(
                    next_fire = %next_fire.to_string(),
                    in = crate::util::humanize_secs(sleep_for),
                    "cdc scheduler armed"
                );
                tokio::time::sleep(Duration::from_secs_f64(sleep_for)).await;

                if daemon.begin_cdc().await.is_ok() {
                    match daemon.run_cdc(None).await {
                        Ok(r) => tracing::info!(
                            ids = r.ids,
                            upserts = r.upserts,
                            deletions = r.deletions,
                            failures = r.failures,
                            "scheduled cdc complete"
                        ),
                        Err(e) => tracing::error!(%e, "scheduled cdc failed"),
                    }
                    daemon.end_cdc().await;
                } else {
                    tracing::info!("scheduled cdc skipped (not in steady mode)");
                }
            }
        })
    }

    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<ModeEvent> {
        self.events.subscribe()
    }

    /// Atomic Steady→Seeding. `Err(current)` if not allowed (single-flight:
    /// a second `force-seed` while Seeding).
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
    /// second `start-crawl` while Crawl).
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

    /// Atomic Steady→Cdc. `Err(current)` if not allowed (single-flight: a
    /// second `force-cdc` while Cdc, a scheduler fire while Cdc).
    pub async fn begin_cdc(&self) -> Result<(), Mode> {
        let allowed = {
            let mut m = self.mode.lock().unwrap();
            if *m == Mode::Steady {
                *m = Mode::Cdc;
                true
            } else {
                false
            }
        };
        if !allowed {
            return Err(self.mode());
        }
        self.persist(Mode::Cdc).await;
        Ok(())
    }

    /// Cdc→Steady (run finished, success or failure).
    pub async fn end_cdc(&self) {
        *self.current_progress.write().unwrap() = None;
        self.persist(Mode::Steady).await;
    }

    /// One full TMDB crawl: validate key → plan unfetched ids (popularity,
    /// `limit`) → run the pool → record the `tmdb_runs` row + `app_state`
    /// rollups. The caller must have called `begin_crawl` first; this returns
    /// the daemon to `Steady` on every path. `limit` (per-run) takes
    /// precedence over the config `crawl_limit`.
    pub async fn run_crawl(&self, limit: Option<u64>) -> Result<CrawlReport, CrawlRunError> {
        let started = Timestamp::now();
        let effective_limit = limit.or(self.crawl.crawl_limit);

        // Shared per-window cache hit/miss tally — the ticker reports the hit-rate.
        let cache_stats = Arc::new(CacheStats::new());
        // Build the fetch source. The crawl always uses `readwrite`; the cache
        // is attached only when a URL is configured.
        let source = match self
            .build_source(CacheMode::ReadWrite, cache_stats.clone())
            .await
        {
            Ok(s) => s,
            Err(e) => {
                self.finish_failed(started).await;
                return Err(e);
            }
        };

        // (1) Fail fast on a bad key — no crawl without a valid key. A failed
        // key still records a run row (status 'failed').
        if let Err(e) = source.validate_key().await {
            self.finish_failed(started).await;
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
                self.finish_failed(started).await;
                return Err(CrawlRunError::Plan(e.to_string()));
            }
        };

        let progress = Arc::new(CrawlProgress::new(plan.total as u64));
        *self.current_progress.write().unwrap() = Some(progress.clone());

        // Log ticker (time-based, `progress_interval`; off when zero).
        let ticker = self.spawn_ticker(progress.clone(), cache_stats.clone(), "crawl");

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
                delete_on_404: false, // the crawl: a 404 writes nothing
                updated_by: "crawl",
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
            cache_on = self.crawl.cache_url.is_some(),
            duration = crate::util::humanize_secs(report.duration_ms as f64 / 1000.0),
            "crawl complete"
        );
        ticker.abort();

        // (5) Record the run (always) and the rollups (only on success).
        let failed = run_err.is_err();
        self.record_crawl(started, &report, failed).await;
        self.end_crawl().await;

        run_err.map(|()| report)
    }

    /// Run a CDC pass: enumerate the window, re-fetch every id through a
    /// `Refresh` source (200 → upsert `'cdc'`, 404 → delete), then — only on a
    /// non-aborted run — atomically advance the cursor + record the run. `limit`
    /// caps the enumerated ids (trial runs). The caller manages the mode
    /// (I4: `begin_cdc`/`end_cdc`); this is the pipeline itself.
    pub async fn run_cdc(&self, limit: Option<u64>) -> Result<cdc::CdcReport, CdcRunError> {
        let started = Timestamp::now();
        let cache_stats = Arc::new(CacheStats::new());

        // (1) Read the cursor; `NULL` means "no bootstrap/crawl yet".
        let cdc_processed_through = match cdc::read_processed_through(&self.store.pool()).await {
            Ok(c) => c,
            Err(cdc::EnumError::NoCursor) => return Err(CdcRunError::NoCursor),
            Err(e) => return Err(CdcRunError::Run(e.to_string())),
        };

        // (2) Build the `Refresh` source (the CDC mode is fixed; a `readwrite`
        // hit-serve would be stale). A cache-connect failure fails the run.
        let source = match self
            .build_source(CacheMode::Refresh, cache_stats.clone())
            .await
        {
            Ok(s) => s,
            Err(e) => {
                self.finish_cdc_failed(started).await;
                return Err(CdcRunError::Cache(e.to_string()));
            }
        };

        // (3) Fail fast on a bad key.
        if let Err(e) = source.validate_key().await {
            self.finish_cdc_failed(started).await;
            return Err(CdcRunError::Key(e.to_string()));
        }

        // (4) Enumerate `(cursor, yesterday_utc]` (complete UTC days only).
        let today = Timestamp::now().to_zoned_datetime(TimeZone::UTC).date();
        let end_day_utc = (today - Span::new().days(1)).to_string();
        let opts = match limit {
            Some(n) => cdc::EnumOpts::new().with_limit(n as usize),
            None => cdc::EnumOpts::new(),
        };
        let enum_res =
            match cdc::enumerate(&self.tmdb, &cdc_processed_through, &end_day_utc, opts).await {
                Ok(r) => r,
                Err(e) => {
                    // Log the full TMDB request/response (if it's an HTTP error)
                    // so the failure is self-diagnosing, then summarize.
                    if let cdc::EnumError::Tmdb(t) = &e {
                        t.log_error("cdc enumeration");
                    }
                    self.finish_cdc_failed(started).await;
                    return Err(CdcRunError::Enum(e.to_string()));
                }
            };

        // A day that hit TMDB's page cap dropped its tail (data loss). Log it at
        // ERROR with gory detail — right after enumeration (before the long
        // crawl) so it's visible immediately. The cursor still advances.
        for t in &enum_res.truncated_days {
            tracing::error!(
                day = %t.day,
                total_results = t.total_results,
                pages_fetched = t.pages_fetched,
                items_fetched = t.items_fetched,
                est_lost = t.est_lost,
                unique_ids_got = t.unique_ids_got,
                "cdc data loss: TMDB /movie/changes page cap hit — changes past the cap are dropped until a re-crawl"
            );
        }

        let progress = Arc::new(CrawlProgress::new(enum_res.total as u64));
        *self.current_progress.write().unwrap() = Some(progress.clone());
        let ticker = self.spawn_ticker(progress.clone(), cache_stats.clone(), "cdc");

        // (5) Re-fetch every id: 200 → upsert ('cdc'), 404 → delete.
        let res = pool::run(
            enum_res.ids,
            &source,
            &self.store.writer_tx(),
            &progress,
            &pool::PoolConfig {
                workers: self.crawl.workers,
                retries: self.crawl.retries,
                backoff_base: Duration::from_secs(1),
                delete_on_404: true,
                updated_by: "cdc",
            },
            &self.cancel,
        )
        .await;

        let aborted = res.is_err() || self.cancel.is_cancelled();
        let report = cdc::CdcReport {
            window_start_utc: enum_res.window_start_utc,
            window_end_utc: enum_res.window_end_utc,
            pages: enum_res.pages,
            ids: enum_res.total as i64,
            upserts: progress.ok() as i64,
            deletions: progress.deletions() as i64,
            deleted_sample: progress.deleted_sample(),
            not_found: progress.not_found() as i64,
            failures: progress.failed() as i64,
            duration_ms: (Timestamp::now() - started).as_millis() as i64,
            aborted,
            truncated_days: enum_res.truncated_days.clone(),
        };
        let run_err = res.map_err(CdcRunError::Run);

        tracing::info!(
            done = progress.done(),
            total = progress.total(),
            upserts = progress.ok(),
            deletions = progress.deletions(),
            failed = progress.failed(),
            window = format!("({}/{})", report.window_start_utc, report.window_end_utc),
            duration = crate::util::humanize_secs(report.duration_ms as f64 / 1000.0),
            "cdc complete"
        );
        ticker.abort();

        // (6) Record the run (always) + advance the cursor (only on success).
        self.record_cdc(started, &report, run_err.is_err()).await;
        *self.current_progress.write().unwrap() = None;

        run_err.map(|()| report)
    }

    /// Re-enumerate one past day (`YYYY-MM-DD`) and re-fetch the changed
    /// movies, without advancing the CDC cursor (the day is already
    /// processed). Recovers changes dropped by a truncated enumeration.
    /// The caller must have called `begin_cdc` first; this returns the
    /// daemon to `Steady` via `end_cdc` in `spawn_backfill`.
    pub async fn run_backfill(&self, day: &str) -> Result<cdc::CdcReport, CdcRunError> {
        let started = Timestamp::now();
        let cache_stats = Arc::new(CacheStats::new());

        // Build the `Refresh` source + validate the key (same as run_cdc).
        let source = match self
            .build_source(CacheMode::Refresh, cache_stats.clone())
            .await
        {
            Ok(s) => s,
            Err(e) => return Err(CdcRunError::Cache(e.to_string())),
        };
        if let Err(e) = source.validate_key().await {
            return Err(CdcRunError::Key(e.to_string()));
        }

        // Enumerate the single day (all pages; retry on the intermittent 400).
        let day_changes = match self.tmdb.changed_ids_for_day(day).await {
            Ok(r) => r,
            Err(e) => {
                e.log_error("backfill enumeration");
                return Err(CdcRunError::Enum(e.to_string()));
            }
        };

        let truncated_days = if day_changes.truncated {
            let items_fetched = day_changes.pages * 100;
            let t = cdc::DayTruncation {
                day: day.to_string(),
                total_results: day_changes.total_results,
                pages_fetched: day_changes.pages,
                items_fetched,
                est_lost: day_changes.total_results.saturating_sub(items_fetched),
                unique_ids_got: day_changes.ids.len() as u32,
            };
            tracing::error!(
                day = %t.day,
                total_results = t.total_results,
                pages_fetched = t.pages_fetched,
                items_fetched = t.items_fetched,
                est_lost = t.est_lost,
                unique_ids_got = t.unique_ids_got,
                "backfill data loss: TMDB /movie/changes page cap hit — changes past the cap are dropped"
            );
            vec![t]
        } else {
            Vec::new()
        };

        let id_count = day_changes.ids.len();
        let progress = Arc::new(CrawlProgress::new(id_count as u64));
        *self.current_progress.write().unwrap() = Some(progress.clone());
        let ticker = self.spawn_ticker(progress.clone(), cache_stats.clone(), "backfill");

        let res = pool::run(
            day_changes.ids,
            &source,
            &self.store.writer_tx(),
            &progress,
            &pool::PoolConfig {
                workers: self.crawl.workers,
                retries: self.crawl.retries,
                backoff_base: Duration::from_secs(1),
                delete_on_404: true,
                updated_by: "cdc",
            },
            &self.cancel,
        )
        .await;

        ticker.abort();
        *self.current_progress.write().unwrap() = None;

        let aborted = res.is_err() || self.cancel.is_cancelled();
        let report = cdc::CdcReport {
            window_start_utc: day.to_string(),
            window_end_utc: day.to_string(),
            pages: day_changes.pages,
            ids: id_count as i64,
            upserts: progress.ok() as i64,
            deletions: progress.deletions() as i64,
            deleted_sample: progress.deleted_sample(),
            not_found: progress.not_found() as i64,
            failures: progress.failed() as i64,
            duration_ms: (Timestamp::now() - started).as_millis() as i64,
            aborted,
            truncated_days,
        };
        tracing::info!(
            done = progress.done(),
            total = progress.total(),
            upserts = progress.ok(),
            deletions = progress.deletions(),
            failed = progress.failed(),
            day = %day,
            duration = crate::util::humanize_secs(report.duration_ms as f64 / 1000.0),
            "backfill complete"
        );
        self.record_backfill(started, &report, res.is_err()).await;
        res.map_err(CdcRunError::Run).map(|()| report)
    }

    /// Record a backfill `tmdb_runs` row (kind `'backfill'`). Unlike
    /// `record_cdc`, a backfill re-fetches a past day and does NOT advance
    /// the CDC cursor.
    async fn record_backfill(&self, started: Timestamp, report: &cdc::CdcReport, failed: bool) {
        let status = if failed { "failed" } else { "ok" };
        let detail = serde_json::json!({
            "status": status,
            "window_start": report.window_start_utc,
            "window_end": report.window_end_utc,
            "workers": self.crawl.workers,
            "cache_on": self.crawl.cache_url.is_some(),
            "aborted": report.aborted,
            "truncated_days": report.truncated_days,
            "backfill": true,
        })
        .to_string();
        let fin = Timestamp::now();
        let pool = self.store.pool();
        let deleted_ids = serde_json::json!(report.deleted_sample).to_string();
        let started_s = started.to_string();
        let fin_s = fin.to_string();
        if let Err(e) = sqlx::query(
            "INSERT INTO tmdb_runs (kind, detail, window_start, window_end, pages, ids, upserts, deletions, deleted_ids, not_found, failures, duration_ms, started_at, finished_at) \
             VALUES ('backfill', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        )
        .bind(&detail)
        .bind(&report.window_start_utc)
        .bind(&report.window_end_utc)
        .bind(report.pages as i64)
        .bind(report.ids)
        .bind(report.upserts)
        .bind(report.deletions)
        .bind(&deleted_ids)
        .bind(report.not_found)
        .bind(report.failures)
        .bind(report.duration_ms)
        .bind(&started_s)
        .bind(&fin_s)
        .execute(&pool)
        .await
        {
            tracing::error!(%e, "failed to record backfill run");
        }
    }

    /// Record a `tmdb_runs` row (always) and — on a non-aborted run — advance
    /// the cursor (`cdc_processed_through`) + the `app_state.cdc_*` rollups in
    /// ONE transaction. An aborted run records `status='failed'` and leaves the
    /// cursor (the next run re-does the window — idempotent upserts + deletes).
    async fn record_cdc(&self, started: Timestamp, report: &cdc::CdcReport, failed: bool) {
        let status = if failed { "failed" } else { "ok" };
        // `window_empty`: the `[cursor+1, yesterday]` window spans no complete UTC
        // day (start > end) — a 0-id run that's a no-op by design (e.g. the day
        // of a fresh crawl), not a failure. Dates are `YYYY-MM-DD`, so the
        // lexicographic compare is correct. `finish_cdc_failed` leaves the window
        // empty-string, so this stays `false` on early-failure paths.
        let window_empty =
            !report.window_start_utc.is_empty() && report.window_start_utc > report.window_end_utc;
        let detail = serde_json::json!({
            "status": status,
            "window_start": report.window_start_utc,
            "window_end": report.window_end_utc,
            "window_empty": window_empty,
            "workers": self.crawl.workers,
            "cache_on": self.crawl.cache_url.is_some(),
            "aborted": report.aborted,
            "truncated_days": report.truncated_days,
        })
        .to_string();
        let fin = Timestamp::now();
        let pool = self.store.pool();
        let deleted_ids = serde_json::json!(report.deleted_sample).to_string();
        let started_s = started.to_string();
        let fin_s = fin.to_string();

        const INSERT: &str = "INSERT INTO tmdb_runs (kind, detail, window_start, window_end, pages, ids, upserts, deletions, deleted_ids, not_found, failures, duration_ms, started_at, finished_at) \
            VALUES ('cdc', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)";
        let q = || {
            sqlx::query(INSERT)
                .bind(&detail)
                .bind(&report.window_start_utc)
                .bind(&report.window_end_utc)
                .bind(report.pages as i64)
                .bind(report.ids)
                .bind(report.upserts)
                .bind(report.deletions)
                .bind(&deleted_ids)
                .bind(report.not_found)
                .bind(report.failures)
                .bind(report.duration_ms)
                .bind(&started_s)
                .bind(&fin_s)
        };

        if failed {
            // Aborted: record the run row only; leave the cursor.
            if let Err(e) = q().execute(&pool).await {
                tracing::error!(%e, "failed to record cdc run");
            }
            return;
        }

        // Success: cursor advance + rollups + run row, one commit.
        let res: Result<(), String> = async {
            let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
            sqlx::query(
                "UPDATE app_state SET cdc_processed_through = ?1, cdc_last_run_at = ?2, cdc_last_run_status = ?3, cdc_last_run_ids = ?4, cdc_last_run_deletions = ?5 WHERE id = 1",
            )
            .bind(&report.window_end_utc)
            .bind(&fin_s)
            .bind(status)
            .bind(report.ids)
            .bind(report.deletions)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
            q().execute(&mut *tx).await.map_err(|e| e.to_string())?;
            tx.commit().await.map_err(|e| e.to_string())
        }
        .await;
        if let Err(e) = res {
            tracing::error!(%e, "failed to advance cdc cursor + record run");
        }
    }

    /// Record a zeroed, failed CDC run row (early-failure paths: bad key, cache
    /// connect, enumeration) and leave the cursor.
    async fn finish_cdc_failed(&self, started: Timestamp) {
        let report = cdc::CdcReport {
            window_start_utc: String::new(),
            window_end_utc: String::new(),
            pages: 0,
            ids: 0,
            upserts: 0,
            deletions: 0,
            deleted_sample: Vec::new(),
            not_found: 0,
            failures: 0,
            duration_ms: (Timestamp::now() - started).as_millis() as i64,
            aborted: true,
            truncated_days: Vec::new(),
        };
        self.record_cdc(started, &report, true).await;
    }

    /// Build the fetch source for a run: a `CachingSource` in the given mode
    /// (crawl `readwrite`, CDC `refresh`). The cache is attached only when a
    /// URL is configured (`self.crawl.cache_url`); otherwise both modes make
    /// plain API calls. When attached, the cache must be reachable (bounded
    /// `ValkeyCache::connect`).
    async fn build_source(
        &self,
        mode: CacheMode,
        stats: Arc<CacheStats>,
    ) -> Result<CachingSource<ValkeyCache>, CrawlRunError> {
        let cache: Option<Arc<ValkeyCache>> = match &self.crawl.cache_url {
            Some(url) => Some(Arc::new(
                ValkeyCache::connect(url)
                    .await
                    .map_err(|e| CrawlRunError::Cache(e.to_string()))?,
            )),
            None => None,
        };
        Ok(CachingSource::new(self.tmdb.clone(), cache, mode).with_stats(stats))
    }

    /// Record a zeroed, failed run row and return to Steady (early-failure
    /// paths: bad key, plan error).
    async fn finish_failed(&self, started: Timestamp) {
        let report = CrawlReport {
            ids: 0,
            upserts: 0,
            not_found: 0,
            failures: 0,
            duration_ms: (Timestamp::now() - started).as_millis() as i64,
            aborted: false,
        };
        self.record_crawl(started, &report, true).await;
        self.end_crawl().await;
    }

    /// Record a `tmdb_runs` row (always) and, on success, refresh the
    /// `app_state` rollups (`crawl_started_at`, `crawl_finished_at`,
    /// `movies_ok`). A failed run leaves the rollups at their last good values.
    async fn record_crawl(&self, started: Timestamp, report: &CrawlReport, failed: bool) {
        let status = if failed { "failed" } else { "ok" };
        let detail = serde_json::json!({
            "status": status,
            "rate": self.crawl.rps,
            "workers": self.crawl.workers,
            "cache_on": self.crawl.cache_url.is_some(),
            "aborted": report.aborted,
        })
        .to_string();
        let fin = Timestamp::now();
        let movie_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies")
            .fetch_one(&self.store.pool())
            .await
            .unwrap_or(0);
        // The run row and the app_state rollups (incl. the CDC cursor bootstrap)
        // commit atomically, so a reader that sees the run row also sees the
        // cursor — no window where the run is recorded but the cursor is unset.
        let Ok(mut tx) = self.store.pool().begin().await else {
            tracing::error!("failed to begin the crawl-run transaction");
            return;
        };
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
        .execute(&mut *tx)
        .await
        {
            tracing::error!(%e, "failed to record crawl run");
        }
        if !failed {
            // Bootstrap the CDC cursor: a completed crawl is a full snapshot as
            // of now, so CDC takes over from the last complete UTC day (yesterday).
            // `COALESCE` keeps it unset-only — a re-crawl never rewinds a cursor
            // that a CDC run has already advanced.
            let today = Timestamp::now().to_zoned_datetime(TimeZone::UTC).date();
            let yesterday_utc = (today - Span::new().days(1)).to_string();
            if let Err(e) = sqlx::query(
                "UPDATE app_state SET crawl_started_at = ?1, crawl_finished_at = ?2, movies_ok = ?3, cdc_processed_through = COALESCE(cdc_processed_through, ?4) WHERE id = 1",
            )
            .bind(started.to_string())
            .bind(fin.to_string())
            .bind(movie_count)
            .bind(&yesterday_utc)
            .execute(&mut *tx)
            .await
            {
                tracing::error!(%e, "failed to update crawl rollups");
            }
        }
        if let Err(e) = tx.commit().await {
            tracing::error!(%e, "failed to commit the crawl-run transaction");
        }
    }

    /// A time-based ticker: sample the progress every `progress_interval` and
    /// log a line; stops when the run is done. `None` when the interval is 0.
    fn spawn_ticker(
        &self,
        progress: Arc<CrawlProgress>,
        cache_stats: Arc<CacheStats>,
        label: &'static str,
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
                    pool::progress_line(&progress2, rate, avg_batch, cache_hit, label)
                );
            }
        })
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
                self.spawn_crawl(None, "auto-crawl");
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
