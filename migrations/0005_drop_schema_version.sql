-- Drop the app-level schema gate column. We rely on sqlx's `_sqlx_migrations`
-- as the single source of truth for schema state; there is no plan for
-- backward-incompatible schemas, so the `schema_version` gate served no
-- purpose. `store::init` now logs the sqlx migration state on every startup.
ALTER TABLE app_state DROP COLUMN schema_version;
