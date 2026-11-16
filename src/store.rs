//! SQLite store: r2d2 pool (WAL, 4 connections) + embedded migration runner.
//! Migrations live in `migrations/` and are embedded at compile time.

use std::fs;
use std::path::Path;

use r2d2::{CustomizeConnection, Pool};
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::Connection;

pub struct Store {
    pool: Pool<SqliteConnectionManager>,
}

#[derive(Debug)]
struct PragmaCustomizer;

impl CustomizeConnection<Connection, rusqlite::Error> for PragmaCustomizer {
    fn on_acquire(&self, conn: &mut Connection) -> Result<(), rusqlite::Error> {
        // busy_timeout first so the (briefly exclusive) journal_mode switch
        // tolerates sibling connections opening in parallel.
        conn.execute_batch(
            "PRAGMA busy_timeout=5000;\nPRAGMA journal_mode=WAL;\nPRAGMA synchronous=NORMAL;\nPRAGMA foreign_keys=ON;",
        )
    }
}

/// (version, filename, sql) — embedded, applied in version order.
const MIGRATIONS: &[(&str, &str)] =
    &[("0001_init.sql", include_str!("../migrations/0001_init.sql"))];

impl Store {
    pub fn open(data_dir: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        fs::create_dir_all(data_dir)?;
        let db_path = data_dir.join("filmfest.db");

        let manager = SqliteConnectionManager::file(&db_path).with_flags(
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE,
        );
        let pool = Pool::<SqliteConnectionManager>::builder()
            .max_size(4)
            // Establish one connection up front (it flips the db to WAL);
            // the rest are created lazily, avoiding WAL-switch lock noise.
            .min_idle(Some(1))
            .connection_customizer(Box::new(PragmaCustomizer))
            .build(manager)?;

        Ok(Self { pool })
    }

    /// Apply pending migrations. Returns the schema version after running.
    pub fn migrate(&self) -> Result<u32, Box<dyn std::error::Error>> {
        let mut conn = self.pool.get()?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                applied_at TEXT NOT NULL DEFAULT (datetime('now'))
             );",
        )?;

        let current: u32 = conn
            .query_row(
                "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);

        let mut version = current;
        for (name, sql) in MIGRATIONS {
            // Derive version from the filename prefix (0001 -> 1).
            let v: u32 = name
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .parse()?;
            if v <= current && {
                let applied: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM schema_migrations WHERE version = ?1",
                    [v as i64],
                    |r| r.get(0),
                )?;
                applied > 0
            } {
                continue;
            }
            let tx = conn.transaction()?;
            tx.execute_batch(sql)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name) VALUES (?1, ?2)",
                rusqlite::params![v as i64, name],
            )?;
            tx.commit()?;
            tracing::info!(version = v, file = name, "applied migration");
            version = version.max(v);
        }
        Ok(version)
    }

    // Used from I3 (TMDB crawler); unused in I1.
    #[allow(dead_code)]
    pub fn pool(&self) -> &Pool<SqliteConnectionManager> {
        &self.pool
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::params;

    fn temp_store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    #[test]
    fn migrates_to_version_1() {
        let (_d, s) = temp_store();
        assert_eq!(s.migrate().unwrap(), 1);
    }

    #[test]
    fn migrate_is_idempotent() {
        let (_d, s) = temp_store();
        s.migrate().unwrap();
        assert_eq!(s.migrate().unwrap(), 1);
        let conn = s.pool.get().unwrap();
        let n: i64 = conn
            .query_row("SELECT COUNT(*) FROM schema_migrations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn creates_all_tables() {
        let (_d, s) = temp_store();
        s.migrate().unwrap();
        let conn = s.pool.get().unwrap();
        let names: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
                .unwrap();
            stmt.query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        for t in [
            "tmdb_seed_ids",
            "app_state",
            "tmdb_movies",
            "tmdb_releases",
            "tmdb_fetch_failures",
            "tmdb_runs",
            "meta_cache",
            "schema_migrations",
        ] {
            assert!(names.contains(&t.to_string()), "missing {t}: {names:?}");
        }
    }

    #[test]
    fn app_state_single_row_seeded() {
        let (_d, s) = temp_store();
        s.migrate().unwrap();
        let conn = s.pool.get().unwrap();
        let (rows, version): (i64, i64) = conn
            .query_row("SELECT COUNT(*), schema_version FROM app_state", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(rows, 1);
        assert_eq!(version, 1);
    }

    #[test]
    fn movies_roundtrip() {
        let (_d, s) = temp_store();
        s.migrate().unwrap();
        let conn = s.pool.get().unwrap();
        conn.execute(
            "INSERT INTO tmdb_movies (id, title, details_json, fetch_status)\
             VALUES (?1, ?2, '{}', 'ok')",
            params![848700, "Minotaure"],
        )
        .unwrap();
        let title: String = conn
            .query_row("SELECT title FROM tmdb_movies WHERE id = 848700", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(title, "Minotaure");
    }

    #[test]
    fn wal_mode_enabled() {
        let (_d, s) = temp_store();
        s.migrate().unwrap();
        let conn = s.pool.get().unwrap();
        let mode: String = conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
    }
}
