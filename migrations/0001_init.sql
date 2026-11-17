-- I1: initial schema.
-- Canonical sources: P1 §7.2 (04_phase1_bootstrap_design.md) for the
-- tmdb_* tables + app_state; 06_daemon_architecture.md §9 for tmdb_runs +
-- meta_cache. Later increments append new files; this file is frozen.

-- diff workspace: ids of the most recently ingested seed (P1 §3.4, §4)
CREATE TABLE tmdb_seed_ids (
  id             INTEGER PRIMARY KEY,   -- TMDB movie id
  popularity     REAL,                  -- as in the seed file; job ordering
  original_title TEXT                   -- as in the seed file; inspection/debug
);

-- application state: exactly one row (id = 1), Postgres-portable
CREATE TABLE app_state (
  id                      INTEGER PRIMARY KEY CHECK (id = 1),
  schema_version          INTEGER NOT NULL DEFAULT 1,  -- migration gate
  -- last ingested seed (P1 §3)
  seed_date               TEXT,
  seed_file               TEXT,
  seed_row_count          INTEGER,
  seed_ingested_at        TEXT,
  -- crawl rollups (refreshed at crawl end)
  crawl_started_at        TEXT,
  crawl_finished_at       TEXT,
  movies_ok               INTEGER NOT NULL DEFAULT 0,
  movies_not_found        INTEGER NOT NULL DEFAULT 0,
  -- CDC (P2 §4, §7)
  cdc_cursor              TEXT,
  cdc_last_run_at         TEXT,
  cdc_last_run_status     TEXT,
  cdc_last_run_ids        INTEGER,
  cdc_last_run_deletions  INTEGER,
  -- daemon (06_daemon_architecture.md §9)
  daemon_started_at       TEXT,
  last_mode_change_at     TEXT
);
INSERT INTO app_state (id) VALUES (1);

CREATE TABLE tmdb_movies (
  id                   INTEGER PRIMARY KEY,      -- TMDB movie id
  title                TEXT,
  original_title       TEXT,
  original_language    TEXT,
  movie_status         TEXT,
  release_date         TEXT,
  runtime              INTEGER,                  -- minutes
  video                INTEGER NOT NULL DEFAULT 0,
  imdb_id              TEXT,
  vote_average         REAL,
  vote_count           INTEGER,
  popularity           REAL,
  overview             TEXT,
  tagline              TEXT,
  genres               TEXT,
  production_companies TEXT,
  production_countries TEXT,
  spoken_languages     TEXT,
  budget               INTEGER,
  revenue              INTEGER,
  homepage             TEXT,
  poster_path          TEXT,
  backdrop_path        TEXT,
  details_json         TEXT NOT NULL,
  present_in_seed      INTEGER NOT NULL DEFAULT 0,
  fetch_status         TEXT NOT NULL,
  fetch_attempts       INTEGER NOT NULL DEFAULT 0,
  last_fetched_at      TEXT
);
CREATE INDEX idx_tmdb_movies_present ON tmdb_movies(present_in_seed);
CREATE INDEX idx_tmdb_movies_fetched ON tmdb_movies(last_fetched_at);

CREATE TABLE tmdb_releases (
  movie_id      INTEGER NOT NULL REFERENCES tmdb_movies(id) ON DELETE CASCADE,
  country       TEXT NOT NULL,
  release_date  TEXT NOT NULL,
  type          INTEGER NOT NULL,
  certification TEXT NOT NULL DEFAULT '',
  note          TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (movie_id, release_date, country, type, certification, note)
);
-- partial index for the catalog's core query: festival premieres by date
CREATE INDEX idx_tmdb_releases_premiere
  ON tmdb_releases(release_date, type) WHERE type = 1;

CREATE TABLE tmdb_fetch_failures (
  movie_id   INTEGER NOT NULL PRIMARY KEY REFERENCES tmdb_movies(id) ON DELETE CASCADE,
  last_error TEXT NOT NULL,
  attempts   INTEGER NOT NULL,
  updated_at TEXT NOT NULL
);

-- one row per pipeline execution (06 §9: cdc_log generalized)
CREATE TABLE tmdb_runs (
  id           INTEGER PRIMARY KEY,
  kind         TEXT NOT NULL,                -- 'bootstrap' | 'cdc' | 'repair' | 'seed'
  started_at   TEXT NOT NULL,
  finished_at  TEXT,
  window_start TEXT,
  window_end   TEXT,
  pages        INTEGER NOT NULL DEFAULT 0,
  ids          INTEGER NOT NULL DEFAULT 0,
  upserts      INTEGER NOT NULL DEFAULT 0,
  deletions    INTEGER NOT NULL DEFAULT 0,
  deleted_ids  TEXT,                          -- JSON array, capped 100
  not_found    INTEGER NOT NULL DEFAULT 0,
  failures     INTEGER NOT NULL DEFAULT 0,
  duration_ms  INTEGER,
  detail       TEXT
);
CREATE INDEX idx_tmdb_runs_kind ON tmdb_runs(kind);

-- lazy meta enrichment (credits etc.), 06 §9
CREATE TABLE meta_cache (
  id         INTEGER PRIMARY KEY,
  kind       TEXT,
  payload    TEXT,
  fetched_at TEXT,
  ttl        TEXT
);
