//! SQLite store (sqlx): process lock + one async pool + writer task.
//! Reads and the writer share the pool; WAL gives concurrent readers and
//! a serialized writer. See `init`, `writer`, `schema`.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fs2::FileExt;
use sqlx::pool::PoolOptions;
use sqlx::sqlite::{
    SqliteAutoVacuum, SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqliteSynchronous,
};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::store::writer::{BatchStats, Progress, WriteJob};

pub mod schema;
pub mod writer;

#[derive(Debug)]
pub enum StoreError {
    /// Another process holds the data-dir lock.
    Lock {
        path: PathBuf,
        source: std::io::Error,
    },
    Open(String),
    Migrate(String),
    /// A write job failed (the writer replied with an error, or the channel /
    /// reply was dropped).
    Write(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Lock { path, source } => write!(
                f,
                "another instance holds the data lock ({}); it may still be running — {source}",
                path.display()
            ),
            StoreError::Open(e) => write!(f, "failed to open database: {e}"),
            StoreError::Migrate(e) => write!(f, "migrations failed: {e}"),
            StoreError::Write(e) => write!(f, "save failed: {e}"),
        }
    }
}

/// Max pool size: 1 pinned writer + headroom for concurrent reads.
const POOL_MAX: u32 = 8;

pub struct Store {
    data_dir: PathBuf,
    pool: SqlitePool,
    /// `FILMFESTIO_MAX_SEED_RECORDS` cap, applied by the writer on each seed
    /// load (None = no cap). The seed pipeline also stops pulling once hit.
    max_seed_records: Option<u64>,
    /// Held for the process lifetime; dropping it (or exiting) releases
    /// the flock. Never read — that's the point.
    #[allow(dead_code)]
    lock: File,
    /// The progress UI subscribes to this; unused until then.
    #[allow(dead_code)]
    pub progress_tx: broadcast::Sender<Progress>,
    writer_tx: Mutex<Option<mpsc::Sender<WriteJob>>>,
    writer_join: Mutex<Option<JoinHandle<()>>>,
    /// Average upsert-batch size, for the crawl progress ticker.
    batch_stats: Arc<BatchStats>,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("data_dir", &self.data_dir)
            .finish_non_exhaustive()
    }
}

impl Store {
    /// Init sequence: lock → pool → migrations → schema gate → writer.
    pub async fn init(cfg: &Config, max_seed_records: Option<u64>) -> Result<Self, StoreError> {
        fs::create_dir_all(&cfg.data_dir).map_err(|e| StoreError::Open(e.to_string()))?;
        let db_path = cfg.data_dir.join("filmfestio.db");

        // 1. Non-blocking flock on the data-dir lock file (sync call, once
        // at boot — microseconds).
        let lock_path = cfg.data_dir.join("filmfestio.db.lock");
        let lock = File::options()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|e| StoreError::Open(e.to_string()))?;
        lock.try_lock_exclusive().map_err(|e| StoreError::Lock {
            path: lock_path.clone(),
            source: e,
        })?;
        tracing::debug!(path = %lock_path.display(), "lock acquired");

        // 2. Pool (WAL, busy_timeout, FKs, incremental auto_vacuum).
        let options = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true)
            .auto_vacuum(SqliteAutoVacuum::Incremental)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let pool = PoolOptions::<sqlx::Sqlite>::new()
            .max_connections(POOL_MAX)
            .min_connections(1)
            .connect_with(options)
            .await
            .map_err(|e| StoreError::Open(e.to_string()))?;

        // 2b. One-time migration: `PRAGMA auto_vacuum = INCREMENTAL` on an
        // existing DB does not take effect until a full `VACUUM` runs (the
        // pragma is pending in the connection, not written to the header).
        // A fresh DB already reports `2` (INCREMENTAL) and skips this. The
        // DB is idle here (no requests served yet), so the exclusive lock a
        // full `VACUUM` takes is safe; it also reclaims any freelist the
        // pre-vacuum era accumulated.
        let auto_vacuum: i64 = sqlx::query_scalar("PRAGMA auto_vacuum")
            .fetch_one(&pool)
            .await
            .unwrap_or(0);
        if auto_vacuum != 2 {
            let freelist_before: i64 = sqlx::query_scalar("PRAGMA freelist_count")
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
            let pages_before: i64 = sqlx::query_scalar("PRAGMA page_count")
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
            let t = std::time::Instant::now();
            sqlx::query("VACUUM")
                .execute(&pool)
                .await
                .map_err(|e| StoreError::Open(e.to_string()))?;
            let freelist_after: i64 = sqlx::query_scalar("PRAGMA freelist_count")
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
            let pages_after: i64 = sqlx::query_scalar("PRAGMA page_count")
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
            tracing::info!(
                elapsed_ms = t.elapsed().as_millis(),
                freelist_before,
                freelist_after,
                page_count_before = pages_before,
                page_count_after = pages_after,
                "one-time VACUUM applied incremental auto_vacuum (migration)"
            );
        }

        // 3. Migrations (sqlx) + a readable schema-state line on every
        // startup. `Migrator::run` returns no count, so measure
        // `_sqlx_migrations` rows before/after (0 on a fresh DB, where the
        // table doesn't exist yet) to know how many new ones just ran.
        let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&pool)
            .await
            .unwrap_or(0);
        schema::MIGRATOR
            .run(&pool)
            .await
            .map_err(|e| StoreError::Migrate(e.to_string()))?;
        // After a successful run, every migration the binary knows is applied,
        // so the DB row count is the total. `new_applied` is how many just ran.
        let applied_migrations: Vec<(i64, String)> =
            sqlx::query_as("SELECT version, description FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .map_err(|e| StoreError::Migrate(e.to_string()))?;
        let new_applied = applied_migrations.len() as i64 - before;
        // Reconstruct the migration file name from `version` + `description`
        // (sqlx stores the description as the filename minus the `NNNN_` prefix
        // and `.sql` extension, with underscores converted to spaces).
        let latest = applied_migrations
            .last()
            .map(|(v, d)| format!("{:04}_{}.sql", v, d.replace(' ', "_")))
            .unwrap_or_else(|| "<none>".to_string());
        if new_applied > 0 {
            tracing::info!(
                applied = applied_migrations.len(),
                new = new_applied,
                latest,
                "schema migrated: applied new migration(s)"
            );
        } else {
            tracing::info!(
                applied = applied_migrations.len(),
                latest,
                "schema up to date: all migrations applied"
            );
        }

        // Stamp daemon start (daemon section of app_state).
        sqlx::query("UPDATE app_state SET daemon_started_at = ?1 WHERE id = 1")
            .bind(writer::now_utc_str())
            .execute(&pool)
            .await
            .map_err(|e| StoreError::Open(e.to_string()))?;

        // 4. Writer task.
        let (progress_tx, _progress_rx) = broadcast::channel(64);
        let (writer_tx, batch_stats, writer_join) = writer::spawn(
            pool.clone(),
            progress_tx.clone(),
            max_seed_records,
            cfg.write_batch,
            cfg.write_batch_idle_ms,
        );

        Ok(Self {
            data_dir: cfg.data_dir.clone(),
            pool,
            max_seed_records,
            lock,
            progress_tx,
            writer_tx: Mutex::new(Some(writer_tx)),
            writer_join: Mutex::new(Some(writer_join)),
            batch_stats,
        })
    }

    /// The `FILMFESTIO_MAX_SEED_RECORDS` cap (None = no cap).
    pub fn max_seed_records(&self) -> Option<u64> {
        self.max_seed_records
    }

    /// Clone of the pool (cheap — Arc inside). Web handlers + seed jobs.
    #[allow(dead_code)]
    pub fn pool(&self) -> SqlitePool {
        self.pool.clone()
    }

    /// A clone of the job sender (short-lived, per job). The seed pipeline uses it.
    /// Once the store is closed the sender has been taken out; we then hand back
    /// a *disconnected* sender so a late `send` from a still-running pipeline fails
    /// cleanly (`Channel` error) instead of panicking on a closed store.
    #[allow(dead_code)]
    pub fn writer_tx(&self) -> mpsc::Sender<WriteJob> {
        self.writer_tx.lock().unwrap().clone().unwrap_or_else(|| {
            let (tx, _rx) = mpsc::channel(1);
            drop(_rx);
            tx
        })
    }

    /// The writer's batch-stats handle (for the crawl progress ticker).
    pub fn batch_stats(&self) -> Arc<BatchStats> {
        self.batch_stats.clone()
    }

    /// Progress UI.
    #[allow(dead_code)]
    pub fn progress_subscriber(&self) -> broadcast::Receiver<Progress> {
        self.progress_tx.subscribe()
    }

    #[allow(dead_code)]
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Read a user config's raw JSON by its token (the `user_configs` PK).
    /// `None` if the token is unknown. The web layer parses the JSON into a
    /// `UserConfig` (the store stays decoupled from the web types).
    pub async fn get_user_config_json(&self, token: &str) -> Option<String> {
        let pool = self.pool();
        sqlx::query_scalar("SELECT config_json FROM user_configs WHERE token = ?")
            .bind(token)
            .fetch_optional(&pool)
            .await
            .ok()
            .flatten()
    }

    /// Save a user config (create if `token` is `None`, else update in place —
    /// stable token → stable install URL). Goes through the single writer task.
    /// Returns the token.
    pub async fn save_user_config(
        &self,
        token: Option<String>,
        config_json: &str,
    ) -> Result<String, StoreError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.writer_tx()
            .send(WriteJob::SaveUserConfig {
                token,
                config_json: config_json.to_string(),
                reply: tx,
            })
            .await
            .map_err(|_| StoreError::Write("writer channel closed".to_string()))?;
        rx.await
            .map_err(|_| StoreError::Write("writer reply dropped".to_string()))?
            .map_err(StoreError::Write)
    }

    /// Clean shutdown: drain the writer, checkpoint WAL (TRUNCATE), close
    /// the pool. The flock is released when `self` drops / the process
    /// exits.
    pub async fn close(&self) -> Result<(), StoreError> {
        let t0 = std::time::Instant::now();

        // (1) Stop accepting new jobs: drop the writer's main sender so nothing
        // new is queued. (Crawls are cancelled first, so workers stop sending.)
        self.writer_tx.lock().unwrap().take();
        tracing::info!(
            elapsed_ms = t0.elapsed().as_millis(),
            "shutdown: writer sender closed"
        );

        // (2) Await the writer task to drain the bounded queue and exit.
        let t1 = std::time::Instant::now();
        let handle = {
            let mut g = self.writer_join.lock().unwrap();
            g.take()
        };
        if let Some(handle) = handle {
            handle.await.map_err(|e| StoreError::Open(e.to_string()))?;
        }
        tracing::info!(
            elapsed_ms = t1.elapsed().as_millis(),
            "shutdown: writer drained, task exited"
        );

        // (3) Checkpoint the WAL into the main DB file.
        let t2 = std::time::Instant::now();
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE);")
            .execute(&self.pool)
            .await
            .map_err(|e| StoreError::Open(e.to_string()))?;
        tracing::info!(
            elapsed_ms = t2.elapsed().as_millis(),
            "shutdown: WAL checkpointed (TRUNCATE)"
        );

        // (4) Close the pool.
        let t3 = std::time::Instant::now();
        self.pool.close().await;
        tracing::info!(
            elapsed_ms = t3.elapsed().as_millis(),
            "shutdown: pool closed"
        );

        tracing::info!(
            elapsed_ms = t0.elapsed().as_millis(),
            "shutdown: complete (clean)"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::writer::{DiffResult, SeedRow, upsert_movies};
    use crate::tmdb::{MovieCols, MoviePayload, ReleaseRow};

    fn test_cfg(dir: &Path) -> Config {
        Config {
            tmdb_api_key: "k".into(),
            port: 0,
            host: "0.0.0.0".into(),
            base_url: None,
            data_dir: dir.to_path_buf(),
            catalog_page_size: crate::web::catalog::PAGE_SIZE,
            max_seed_records: None,
            tmdb_rps_limit: 38.0,
            tmdb_workers: 24,
            tmdb_retries: 5,
            tmdb_progress_interval_secs: 10,
            tmdb_crawl_limit: None,
            write_batch: 1,
            write_batch_idle_ms: 0,
            tmdb_cache_url: None,
            cdc_delay: std::time::Duration::ZERO,
        }
    }

    fn seed_rows(n: usize) -> Vec<SeedRow> {
        (1..=n as i64)
            .map(|i| SeedRow {
                id: i,
                original_title: format!("T{i}"),
                popularity: i as f64,
            })
            .collect()
    }

    async fn send_seed(
        s: &Store,
        rows: Vec<SeedRow>,
        max: Option<u64>,
    ) -> tokio::sync::oneshot::Receiver<Result<u64, String>> {
        let (btx, brx) = tokio::sync::mpsc::channel::<Vec<SeedRow>>(4);
        let (tx, rx) = tokio::sync::oneshot::channel();
        s.writer_tx()
            .send(WriteJob::LoadSeedStream {
                batches: brx,
                max,
                reply: tx,
            })
            .await
            .unwrap();
        // Stream rows in 5 000-row batches, then drop the sender (EOF).
        for chunk in rows.chunks(5_000) {
            btx.send(chunk.to_vec()).await.unwrap();
        }
        drop(btx);
        rx
    }

    #[tokio::test]
    async fn init_migrates_and_closes() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        // All tables present.
        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='tmdb_seed_ids'",
        )
        .fetch_one(&s.pool())
        .await
        .unwrap();
        assert_eq!(tables, 1);
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn init_migrates_legacy_db_to_incremental_auto_vacuum() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("filmfestio.db");
        // Pre-create a legacy DB: `auto_vacuum = NONE` (default) + a freelist
        // from deletions (the pre-vacuum era).
        let legacy_opts = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let legacy = SqlitePool::connect_with(legacy_opts).await.unwrap();
        sqlx::query("CREATE TABLE legacy_probe (id INTEGER PRIMARY KEY, blob BLOB)")
            .execute(&legacy)
            .await
            .unwrap();
        for i in 0..2000 {
            sqlx::query("INSERT INTO legacy_probe VALUES (?1, ?2)")
                .bind(i)
                .bind(vec![0u8; 1024])
                .execute(&legacy)
                .await
                .unwrap();
        }
        sqlx::query("DELETE FROM legacy_probe WHERE id % 2 = 0")
            .execute(&legacy)
            .await
            .unwrap();
        let before: i64 = sqlx::query_scalar("PRAGMA freelist_count")
            .fetch_one(&legacy)
            .await
            .unwrap();
        assert!(
            before > 0,
            "legacy DB should have freelist pages, got {before}"
        );
        legacy.close().await;

        // Store::init must run the one-time VACUUM: applies
        // `auto_vacuum = INCREMENTAL` and reclaims the freelist.
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        let auto_vacuum: i64 = sqlx::query_scalar("PRAGMA auto_vacuum")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(
            auto_vacuum, 2,
            "expected incremental auto_vacuum after migration"
        );
        let after: i64 = sqlx::query_scalar("PRAGMA freelist_count")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(after, 0, "migration VACUUM should reclaim the freelist");
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn vacuum_job_runs_without_error() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        s.writer_tx()
            .send(WriteJob::Vacuum { reply: tx })
            .await
            .unwrap();
        assert!(rx.await.unwrap().is_ok());
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn lock_contention_fails_second_instance() {
        let dir = tempfile::tempdir().unwrap();
        let _first = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        let err = Store::init(&test_cfg(dir.path()), None).await.unwrap_err();
        assert!(matches!(err, StoreError::Lock { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn load_seed_rows() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        let rx = send_seed(&s, seed_rows(7), None).await;
        assert_eq!(rx.await.unwrap().unwrap(), 7);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_seed_ids")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(n, 7);
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn load_seed_respects_max_records() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = test_cfg(dir.path());
        let s = Store::init(&cfg, Some(3)).await.unwrap();
        let rx = send_seed(&s, seed_rows(10), Some(3)).await;
        assert_eq!(rx.await.unwrap().unwrap(), 3);
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn load_seed_replaces_previous() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        let rx = send_seed(&s, seed_rows(5), None).await;
        assert_eq!(rx.await.unwrap().unwrap(), 5);
        let rx = send_seed(&s, seed_rows(2), None).await;
        assert_eq!(rx.await.unwrap().unwrap(), 2);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_seed_ids")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(n, 2);
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn seed_diff_deletes_vanished_movies() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        // Pre-existing movies: 1, 2, 3.
        for id in 1..=3i64 {
            sqlx::query(
                "INSERT INTO tmdb_movies (id, title, updated_at, updated_by) VALUES (?1, ?2, '2026-01-01T00:00:00Z', 'crawl')",
            )
            .bind(id)
            .bind(format!("T{id}"))
            .execute(&s.pool())
            .await
            .unwrap();
        }
        // New seed contains only movie 2.
        let rx = send_seed(
            &s,
            vec![SeedRow {
                id: 2,
                original_title: "T2".into(),
                popularity: 0.5,
            }],
            None,
        )
        .await;
        rx.await.unwrap().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        s.writer_tx()
            .send(WriteJob::ApplySeedDiff {
                seed_date: "2026-02-09".into(),
                seed_file: "kaggle_v11".into(),
                row_count: 1,
                run_started: jiff::Timestamp::now(),
                detail: "{\"status\":\"ok\"}".into(),
                reply: tx,
            })
            .await
            .unwrap();
        let diff: DiffResult = rx.await.unwrap().unwrap();
        assert_eq!(diff.deletions, 2);
        // app_state updated + tmdb_runs row written.
        let (file, count): (String, i64) =
            sqlx::query_as("SELECT seed_file, seed_row_count FROM app_state WHERE id = 1")
                .fetch_one(&s.pool())
                .await
                .unwrap();
        assert_eq!((file, count), ("kaggle_v11".to_string(), 1));
        let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_runs WHERE kind='seed'")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(runs, 1);
        // Only movie 2 survives.
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM tmdb_movies ORDER BY id")
            .fetch_all(&s.pool())
            .await
            .unwrap();
        assert_eq!(ids, vec![2]);
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_reads_share_pool() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let pool = s.pool();
                tokio::spawn(async move {
                    let v: i64 = sqlx::query_scalar("SELECT id FROM app_state WHERE id = 1")
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                    (i, v)
                })
            })
            .collect();
        for h in handles {
            let (i, v) = h.await.unwrap();
            assert_eq!(v, 1, "task {i}");
        }
        s.close().await.unwrap();
    }

    // --- UpsertMovie (one movie, one committed transaction) ---

    fn movie_payload(id: i64, title: &str) -> MoviePayload {
        MoviePayload {
            movie: MovieCols {
                id,
                title: Some(title.to_string()),
                original_title: Some(format!("orig-{title}")),
                original_language: Some("fr".into()),
                movie_status: Some("Released".into()),
                release_date: Some("2022-01-15".into()),
                runtime: Some(110),
                video: false,
                imdb_id: Some(format!("tt{id}")),
                vote_average: Some(7.5),
                vote_count: Some(42),
                popularity: Some(3.2),
                overview: Some("about".into()),
                tagline: None,
                genres: "Drama".into(),
                production_companies: "".into(),
                production_countries: "FR".into(),
                spoken_languages: "fr".into(),
                budget: Some(1_000_000),
                revenue: None,
                homepage: None,
                poster_path: Some("/p.jpg".into()),
                backdrop_path: None,
            },
            releases: vec![
                ReleaseRow {
                    country: "FR".into(),
                    release_date: "2022-01-10".into(),
                    release_type: 1,
                    certification: "".into(),
                    note: "premiere".into(),
                },
                ReleaseRow {
                    country: "US".into(),
                    release_date: "2022-02-01".into(),
                    release_type: 3,
                    certification: "R".into(),
                    note: "".into(),
                },
            ],
        }
    }

    async fn upsert(
        s: &Store,
        payload: MoviePayload,
    ) -> tokio::sync::oneshot::Receiver<Result<(), String>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        s.writer_tx()
            .send(WriteJob::UpsertMovie {
                payload: Box::new(payload),
                updated_by: "crawl",
                reply: tx,
            })
            .await
            .unwrap();
        rx
    }

    #[tokio::test]
    async fn upsert_new_inserts_movie_and_releases() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        upsert(&s, movie_payload(100, "Minotaure"))
            .await
            .await
            .unwrap()
            .unwrap();

        let title: Option<String> =
            sqlx::query_scalar("SELECT title FROM tmdb_movies WHERE id=100")
                .fetch_one(&s.pool())
                .await
                .unwrap();
        assert_eq!(title.as_deref(), Some("Minotaure"));
        let updated_by: String =
            sqlx::query_scalar("SELECT updated_by FROM tmdb_movies WHERE id=100")
                .fetch_one(&s.pool())
                .await
                .unwrap();
        assert_eq!(updated_by, "crawl");
        let updated_at: String =
            sqlx::query_scalar("SELECT updated_at FROM tmdb_movies WHERE id=100")
                .fetch_one(&s.pool())
                .await
                .unwrap();
        assert!(!updated_at.is_empty());
        let nrel: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_releases WHERE movie_id=100")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(nrel, 2);
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn upsert_update_replaces_row_not_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        upsert(&s, movie_payload(200, "First"))
            .await
            .await
            .unwrap()
            .unwrap();

        let mut p2 = movie_payload(200, "Second");
        p2.releases = vec![ReleaseRow {
            country: "US".into(),
            release_date: "2022-05-05".into(),
            release_type: 1,
            certification: "".into(),
            note: "".into(),
        }];
        upsert(&s, p2).await.await.unwrap().unwrap();

        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies WHERE id=200")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(n, 1, "one row, not duplicated");
        let title: Option<String> =
            sqlx::query_scalar("SELECT title FROM tmdb_movies WHERE id=200")
                .fetch_one(&s.pool())
                .await
                .unwrap();
        assert_eq!(title.as_deref(), Some("Second"), "row updated");
        let nrel: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_releases WHERE movie_id=200")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(nrel, 1, "releases fully replaced");
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn upsert_removes_releases_deleted_between_fetches() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();
        upsert(&s, movie_payload(300, "M"))
            .await
            .await
            .unwrap()
            .unwrap();

        // Second fetch drops the FR premiere row (delete-then-insert).
        let mut p2 = movie_payload(300, "M");
        p2.releases = vec![ReleaseRow {
            country: "US".into(),
            release_date: "2022-02-01".into(),
            release_type: 3,
            certification: "R".into(),
            note: "".into(),
        }];
        upsert(&s, p2).await.await.unwrap().unwrap();

        let gone: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tmdb_releases WHERE movie_id=300 AND country='FR'",
        )
        .fetch_one(&s.pool())
        .await
        .unwrap();
        assert_eq!(gone, 0, "removed release row is gone");
        let kept: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tmdb_releases WHERE movie_id=300 AND country='US' AND type=3",
        )
        .fetch_one(&s.pool())
        .await
        .unwrap();
        assert_eq!(kept, 1, "kept release row remains");
        s.close().await.unwrap();
    }

    #[tokio::test]
    async fn upsert_error_rolls_back_only_that_movie() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();

        // 400: two identical release rows -> PK conflict mid-transaction ->
        // the whole movie rolls back (no partial row/releases).
        let mut bad = movie_payload(400, "Bad");
        let r = ReleaseRow {
            country: "FR".into(),
            release_date: "2022-01-10".into(),
            release_type: 1,
            certification: "".into(),
            note: "".into(),
        };
        bad.releases = vec![r.clone(), r];
        assert!(upsert(&s, bad).await.await.unwrap().is_err());

        // 401: a normal upsert after the failure still commits (the writer
        // actor survived the error).
        upsert(&s, movie_payload(401, "Good"))
            .await
            .await
            .unwrap()
            .unwrap();

        let n400: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies WHERE id=400")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(n400, 0, "failed upsert rolled back");
        let rel400: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_releases WHERE movie_id=400")
                .fetch_one(&s.pool())
                .await
                .unwrap();
        assert_eq!(rel400, 0, "no partial release rows");
        let n401: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies WHERE id=401")
            .fetch_one(&s.pool())
            .await
            .unwrap();
        assert_eq!(n401, 1, "following upsert committed");
        s.close().await.unwrap();
    }

    /// `upsert_movies` commits the whole batch on success, and rolls back the
    /// whole batch (every movie) when any one movie fails mid-batch.
    #[tokio::test]
    async fn upsert_movies_is_all_or_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::init(&test_cfg(dir.path()), None).await.unwrap();

        // Success: both movies commit, both replies Ok.
        let (t1, r1) = tokio::sync::oneshot::channel();
        let (t2, r2) = tokio::sync::oneshot::channel();
        let ok_batch = vec![
            (movie_payload(101, "A"), "crawl", t1),
            (movie_payload(102, "B"), "crawl", t2),
        ];
        assert!(upsert_movies(&s.pool(), ok_batch).await.is_ok());
        assert!(r1.await.unwrap().is_ok());
        assert!(r2.await.unwrap().is_ok());

        // Failure: the second movie has a duplicate release (PK conflict) → the
        // whole batch rolls back → neither movie is present, both replies Err.
        let (t3, r3) = tokio::sync::oneshot::channel();
        let (t4, r4) = tokio::sync::oneshot::channel();
        let mut bad = movie_payload(104, "D");
        let dup = ReleaseRow {
            country: "FR".into(),
            release_date: "2022-01-10".into(),
            release_type: 1,
            certification: "".into(),
            note: "".into(),
        };
        bad.releases = vec![dup.clone(), dup];
        let bad_batch = vec![(movie_payload(103, "C"), "crawl", t3), (bad, "crawl", t4)];
        assert!(upsert_movies(&s.pool(), bad_batch).await.is_err());
        assert!(r3.await.unwrap().is_err());
        assert!(r4.await.unwrap().is_err());

        for id in [101i64, 102, 103, 104] {
            let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies WHERE id = ?1")
                .bind(id)
                .fetch_one(&s.pool())
                .await
                .unwrap();
            if id == 101 || id == 102 {
                assert_eq!(n, 1, "movie {id} should be present");
            } else {
                assert_eq!(n, 0, "movie {id} should be rolled back");
            }
        }
        s.close().await.unwrap();
    }
}
