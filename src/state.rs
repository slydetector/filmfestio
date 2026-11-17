//! Daemon state machine (I5): `Mode { Steady, Seeding, Paused }`.
//!
//! Transitions are the only mutators: each one logs, persists
//! `app_state.last_mode_change_at` via a writer job, and broadcasts the
//! new mode. Seeding is single-flight — `begin_seed` is an atomic
//! Steady→Seeding transition; anything else returns the current mode.

use std::sync::{Arc, Mutex};

use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use serde::Serialize;

use crate::seed;
use crate::seed::acquire::DownloadOpts;
use crate::seed::stream::{self, IngestReport, SeedStreamError};
use crate::store::Store;
use crate::store::writer::{self, WriteJob};

/// Daemon operating mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Normal operation.
    Steady,
    /// A seed run is in progress (single-flight).
    Seeding,
    /// Operator-paused: no new seed runs are accepted.
    Paused,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Steady => "steady",
            Mode::Seeding => "seeding",
            Mode::Paused => "paused",
        }
    }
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
}

impl Daemon {
    pub fn new(store: Arc<Store>, seed_base: String) -> Arc<Self> {
        let (events, _) = tokio::sync::broadcast::channel(16);
        Arc::new(Self {
            store,
            mode: Arc::new(Mutex::new(Mode::Steady)),
            events,
            seed_base,
        })
    }

    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    pub fn mode(&self) -> Mode {
        *self.mode.lock().unwrap()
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
