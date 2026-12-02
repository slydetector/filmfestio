-- M4.I2: per-user shelf configs (stateful). The install URL carries a short
-- token (this table's PK), not the config — the config lives here. See
-- 11_m4_increments.md I2. Stable token on edit: updating a config keeps its
-- token, so the install URL is stable for the life of the config.
CREATE TABLE user_configs (
  token       TEXT PRIMARY KEY,   -- short random URL-safe token (the URL segment)
  config_json TEXT NOT NULL,      -- { "shelves": [ {id, name, search}, ... ] }
  created_at  TEXT NOT NULL,      -- ISO-8601 UTC
  updated_at  TEXT NOT NULL       -- ISO-8601 UTC
);
