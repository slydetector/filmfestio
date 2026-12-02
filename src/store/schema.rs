//! Migration setup: sqlx's embedded migrator over `migrations/`.
//!
//! sqlx tracks applied files in `_sqlx_migrations` (with checksums — editing
//! an applied migration panics at boot). There is no separate app-level schema
//! gate: sqlx's migrations are the single source of truth, and `store::init`
//! logs the schema state on every startup.

/// Embedded at compile time; applied in version order by `run`.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");
