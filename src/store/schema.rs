//! Migration setup: sqlx's embedded migrator over `migrations/`.
//!
//! sqlx tracks applied files in `_sqlx_migrations` (with checksums —
//! editing an applied migration panics at boot). Our *schema gate*
//! (`app_state.schema_version`) is separate and lives in `store::init`.

/// Schema version this binary expects (gate in `init`).
pub const SCHEMA_VERSION: i64 = 1;

/// Embedded at compile time; applied in version order by `run`.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// True if migrations were already applied (for the boot log line).
pub async fn already_applied(pool: &sqlx::Pool<sqlx::Sqlite>) -> bool {
    let Ok(count) = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='_sqlx_migrations'",
    )
    .fetch_one(pool)
    .await
    else {
        return false;
    };
    count > 0
}
