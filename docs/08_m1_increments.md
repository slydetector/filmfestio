# M1 Increments — Daemon shell + seed ingestion

M1 is split into five reviewable increments. Each is independently
buildable and testable, ends in a shippable state, and lists its own
acceptance criteria (ACs). Increment ACs cite the milestone criteria
(M1.1–M1.16, below) by number — the detail lives only here, not in
`07_plan.md` (see the duplication rule there).

Shared: crate `filmfest` (lib + thin `main`), latest stable Rust toolchain
with edition `2024` (set in `Cargo.toml`; `rust-version` pinned to the
toolchain we develop on), deps from the
daemon doc §8 (P1 set + `axum`, `flock`). No TMDB API key needed
anywhere in M1.

**Crate-version rule (applies to all increments):** when adding a
dependency, resolve its version **live from crates.io at implementation
time** — never from model memory (training data is stale by definition).
Concretely: `cargo add <crate>` picks the current latest stable and writes
it to `Cargo.toml`; if a crate looks missing/renamed/consolidated in the
docs, re-check its current name and status on crates.io before adopting it.

## M1 contract (milestone-level)

**Goal:** a running `filmfestd` that owns a SQLite database with the full
final schema, acquires and records the official dated seed, performs the
seed diff (including deletions), and reports all of it over HTTP —
end-to-end verifiable without a TMDB API key (key validation starts in M2).

**Scope = the union of I1–I5.** Module map: `config` + `log` (I1),
`store` (I2), `seed` (I3–I4), `web` + `state` (I5). Behavior details live
only in the increment designs — this section is a map, not a spec.

**Out of scope (later milestones):** TMDB API calls of any kind, fetch
workers, token bucket, CDC/scheduler, addon routes, `filmfest-cli`, Docker
image, TLS.

**Milestone acceptance criteria (the contract).** Coarse statements only —
operational detail (exact exit codes, commands, fixtures) lives in the
increment ACs, which cite these by number.

- M1.1 Build clean: release build, `cargo fmt --check`, clippy `-D
  warnings`, all tests pass.
- M1.2 Starts with zero configuration (defaults: port 7000,
  `filmfest-data/`);
  `/healthz` → 200 with state + `db:"ok"` within 1 s.
- M1.3 A second instance on the same data dir is rejected (message names
  the lock file); restart after killing the first succeeds.
- M1.4 SIGTERM → exit 0 in < 5 s with WAL checkpoint; restart re-opens the
  DB without schema re-creation (gated by `app_state.schema_version`).
- M1.5 First startup (empty data dir) auto-ingests the newest available
  seed (streamed); `app_state` seed columns and the `tmdb_seed_ids` row
  count match the streamed body exactly.
- M1.6 `force-seed` accepts an explicit date; unavailable dates fall back
  and the response reports the *actually used* date.
- M1.7 Re-running the same seed is idempotent: zero deletions, new `tmdb_runs`
  row.
- M1.8 Deletion path: an id that vanishes from the seed is deleted with
  its children (proven by fixture test).
- M1.9 Malformed seed lines are counted, never fatal; a failed download
  leaves `app_state` at the last good seed.
- M1.10 Download retries: 500/500/200 → success, attempts recorded.
- M1.11 `GET /api/status` returns the documented single JSON document.
- M1.12 `GET /` renders status + log tail with zero external assets.
- M1.13 `pause`/`resume` transitions appear in the API and UI within one
  poll interval.
- M1.14 No `unwrap()`/`expect()` outside tests; doc comments on all public
  lib items.
- M1.15 Tests cover date fallback, NDJSON parsing (incl. malformed),
  seed-diff transitions, config validation — unit + integration with
  stubbed HTTP.
- M1.16 README documents build/run/exercise with the exact command per
  criterion.

---

## I1 — Skeleton: config, logging, startup

**Purpose:** the binary exists, loads/validates configuration from env
vars, sets up logging with the ring buffer, opens the database (running
embedded migrations), and serves the addon manifest + `/healthz`.

**Files:** `src/main.rs`, `src/cli.rs`, `src/config.rs`, `src/log.rs`,
`src/store.rs`, `src/server.rs`, `migrations/0001_init.sql`,
`Cargo.toml`, `Makefile`, `.gitignore`.

**Design**

- *Config model* — `Config { tmdb_api_key: String (required),
  port: u16 (7000), host: String (0.0.0.0), data_dir: PathBuf
  (filmfest-data/) }`.
  Env vars only — no config file, no TOML (if one is added later, env
  vars and CLI flags still beat it). Precedence, lowest to highest:
  built-in defaults → env vars → CLI flags (`--port`, `--host` only).
  Env mapping: `TMDB_API_KEY` (required — the daemon is useless without
  it; a clear error names the variable), `FILMFEST_PORT`,
  `FILMFEST_HOST`, `FILMFEST_DATA_DIR`.
  Validation reports the first problem with a clear message → exit 2.
  The API key is never logged or echoed in status output (the startup
  debug line prints port/host only).
- *Logging* — `tracing` + `tracing-subscriber`, **human-readable** lines
  to stdout (the fmt layer's pretty/compact format: timestamp, level,
  target, message — colored in a TTY, no JSON). Level via `RUST_LOG` only,
  default filter `filmfest=debug` (this crate at debug; dependency crates
  silent — their per-query debug lines would drown workload logs). A
  custom `Layer` mirrors
  the same human-readable lines into a `Mutex<VecDeque<String>>` capped at
  1000 entries (the ring buffer consumed by `/api/log` in I5, so the UI
  shows exactly what the terminal shows).
  - **Level discipline** (repo-wide policy, see AGENTS.md): `trace` =
    per-item detail, only for very large item counts (the seed file's
    1.3M lines, the M2 crawl's 1.28M requests); `debug` = periodic
    progress for large workloads (one line per ~1000 items) and per-item
    for bounded ones, plus state transitions; `info` = run lifecycle
    events (completion — seed loaded/ingested —, run started/finished,
    mode changes). The seed is ONE streaming pipeline (fetch → gzip →
    parse → load); it logs an `info` start line, one `debug` progress
    line every 100 000 rows in the shape `… in progress: {N} rows` (no
    percentage — the streamed length is unknown up front), and a bare
    `info` completion line `… done`; the writer's load logs `seed load
    starting` / `seed load done rows={N}`. The default level (`debug`)
    must never emit per-item volume for large workloads.
  The config summary logged at startup shows the effective config without
  the key.
- *Store* — `sqlx` (sqlite, bundled) async pool (max 8, min 1). Connect
  options carry the pragmas: `journal_mode=WAL`, `synchronous=NORMAL`,
  `foreign_keys=ON`, `busy_timeout=5000`. Migrations use sqlx's built-in
  runner (`migrate!`) over `migrations/`, tracked in `_sqlx_migrations`
  (with checksums — editing an applied file panics at boot); re-running
  is a no-op. `0001_init.sql` creates the full canonical schema:
  `tmdb_seed_ids`, `app_state` (single row, seeded, `schema_version=1`),
  `tmdb_movies`, `tmdb_releases`, `tmdb_fetch_failures` (P1 §7.2) +
  `tmdb_runs`, `meta_cache` (06 §9), with indexes. Later increments add
  files — the runner needs no changes.
- *Server* — axum on `host:port`: `GET /` → the addon manifest (id
  `community.filmfest`, type `movie`, catalog
  `community.filmfest.festival`); `GET /healthz` →
  `{status, uptime_secs, pid, version}`. I5 adds catalog/search/log
  routes to the same router.
- *main* — parse args (clap; `serve` is the default subcommand) →
  load+validate config → init logging (ring buffer) → open store →
  migrate → serve. A flat sequence; each increment appends one step.
- *Makefile* — the standard entry point for common actions (no cargo
  incantations to remember). Requirements:
  - `help` is the **first target** in the file and the default goal
    (`.DEFAULT_GOAL := help`); it is self-documenting — help text is
    extracted at runtime from the `target: ## description` comment on
    each target (classic awk one-liner), so adding a target with a
    comment is the only way to update the help.
  - Targets: `help`, `build` (release), `run` (debug `cargo run` — the
    daemon), `test`, `fmt`, `clippy` (`-D warnings`), `check` (fmt
    check + clippy + test in one — the increment gate), `clean`.
  - The Makefile is a thin wrapper: every target delegates to the exact
    cargo invocations in the acceptance criteria below; no logic lives
    in the Makefile.

**Acceptance criteria**

- I1.1 `cargo build --release`, `cargo fmt --check`,
  `cargo clippy -- -D warnings`, `cargo test` all clean. *(M1.1 partial)*
- I1.2 `TMDB_API_KEY=x filmfestd` starts: creates `filmfest-data/`,
  applies migrations (idempotent on restart), logs a key-free config
  summary at debug, serves manifest + healthz. With no env at all it
  exits 2 with a message naming `TMDB_API_KEY`.
- I1.3 Precedence proven by tests: env vars override defaults
  (`config` unit tests); CLI `--port`/`--host` override env (applied in
  `main`; smoke-verified).
- I1.4 A bad port value produces a clear, named error and exit 2
  (tested).
- I1.5 With `TMDB_API_KEY=secret123` set, no log line or status text
  contains `secret123` (the startup line logs port/host only).
- I1.6 Bare `make` and `make help` print the target list with the
  descriptions extracted from the embedded `##` comments (help is the
  first target in the file); the printed list matches the targets that
  actually exist. `make test`, `make run`, `make build`, `make fmt`,
  `make clippy`, `make check`, `make clean` all work and delegate to the
  cargo invocations specified here (verified by `make check` passing).

---

## I2 — Store: lock, writer, pool, shutdown

**Purpose:** the process lock, the single writer task, and clean
shutdown work on top of the store from I1 (pool + full schema +
migrations already exist). All writes go through one writer task; reads
run directly on the shared sqlx pool (native async).

**Files:** `src/store/{mod,schema,writer}.rs`, `src/shutdown.rs`.

**Design**

- *Init sequence* (`store::init(&Config) -> Store`, async):
  1. `flock` on `{data_dir}/filmfest.db.lock`, non-blocking; failure →
     error naming the lock path (exit 3).
  2. Build the sqlx pool (`filmfest.db`; `SqliteConnectOptions` with
     `journal_mode=WAL`, `synchronous=NORMAL`, `foreign_keys=ON`,
     `busy_timeout=5000`; `max_connections=8`, `min_connections=1`).
  3. Schema gate: sqlx's migrator applies `migrations/` in order
     (`0001_init.sql` = full P1 §7.2 + 06 §9 DDL, incl. the seeded
     `app_state` row). `app_state.schema_version > 1` → exit "newer
     schema, rebuild binary". Future increments add migration files.
- *Writer* — one tokio task, `mpsc::Receiver<WriteJob>`; each job is
  native async sqlx work (transactions via `pool.begin()`); jobs (M1 set):
  - `LoadSeedStream { batches, max }` → one held tx: `DELETE FROM
    tmdb_seed_ids` + streamed insert (5k-row batches over a bounded
    channel, `max` = FILMFEST_MAX_SEED_RECORDS cap) → commit on
    end-of-stream (the sender drops).
  - `ApplySeedDiff { seed_date, seed_file, row_count, run_started_at }`
    → tx A: `present_in_seed` flip both directions;
    tx B: `DELETE FROM tmdb_movies WHERE present_in_seed=0` (cascade);
    collect `deletions` count + id sample (≤100) **before** deleting;
    tx C: `app_state` seed columns + `tmdb_runs` row (`kind='seed'`).
    Each tx independent → crash leaves a consistent state (re-run is
    idempotent).
  - `SetMode { mode, at }` → `app_state.last_mode_change_at`.
  Job results flow back over a `oneshot`; a `broadcast<Progress>` channel
  carries `{done, total, phase}` (consumed by the UI in I5).
- *Reads* — axum handlers use the shared pool directly (`query_*`
  `.fetch_one(&pool).await`); no separate read pool, no
  `spawn_blocking`. WAL guarantees consistent snapshots concurrent with
  the writer. (Postgres exit path: the writer actor is the only
  SQLite-forced piece — on PG concurrent writers are allowed, so the
  actor becomes optional; jobs stay data-carrying to keep that swap a
  dialect change.)
- *Shutdown* (`shutdown.rs`) — tokio signal listener (SIGTERM/SIGINT) →
  `Store::close()`: sender dropped, writer drains queue,
  `PRAGMA wal_checkpoint(TRUNCATE)`, close connections, release flock →
  exit 0. Whole sequence bounded by 5 s, then hard exit 130.

**Acceptance criteria**

- I2.1 First run creates the DB with all 7 tables, indexes, and the
  `app_state` row (`schema_version=1`) — verified via `sqlite3` dump in
  the test. *(M1.4 partial)*
- I2.2 Second instance on the same data dir exits 3 with the lock file
  path in the message; after killing the first, restart succeeds. *(M1.3)*
- I2.3 SIGTERM → exit 0 < 5 s, `-wal` file truncated, restart re-opens
  without re-running DDL (log line `schema-v1-present`). *(M1.4)*
- I2.4 Unit tests: writer rolls back the tx when a deliberate error is
  injected mid-batch (no partial rows); 8 concurrent readers share the
  pool while the writer commits (WAL smoke test).
- I2.5 A read of `app_state` during an active seed diff returns a
  consistent snapshot (test: start diff, read mid-run, no SQLITE_BUSY
  after busy_timeout).

---

## I3 — Seed: date planning, download, parse

**Purpose:** the seed is acquired (with date fallback and retries) and
streamed into rows — pure input stage, no DB writes yet, so it is
testable in isolation against fixtures and the live export. There is no
on-disk seed file: the body is consumed exactly once, top to bottom.

**Files:** `src/seed/{dates,acquire,stream}.rs`.

**Design**

- *Dates* — `plan_dates(requested: Option<Date>) -> Vec<Date>`:
  `requested` (or today, UTC) first, then each prior day up to 85
  candidates (TMDB retains exports for 3 months — 04 §13; not
  configurable). Deterministic; unit-tested including the boundary.
- *Acquire* — for each date: `GET {base}/movie_ids_{MM}_{DD}_{YYYY}.
  json.gz` (unauthenticated reqwest, 60 s timeout). On 200 the **live
  response is kept to stream from — nothing is written to disk** (the
  body is piped straight into the pipeline, §I4). Status handling:
  403/404 (any 4xx) → next date; 5xx/network → retry ×3 with 5 s/15 s/45 s
  + jitter **for that date**, then next date; every date exhausted →
  `AcquireError { tried: [(date, status), …] }`. Result:
  `ResolvedSeed { date, url, response, attempts, tried }`. **Decision
  (2026-11-16):** the `tried` status records the bare HTTP status code
  (e.g. `"404"`), not the reason phrase ("404 Not Found") — the code is
  the stable contract; tests assert on the code only.
- *Stream (parse)* — the response body is piped in one pass:
  `bytes_stream → StreamReader → async-compression GzipDecoder →
  FramedRead(LinesCodec) → serde per line into SeedRow { id,
  original_title, popularity }` (`adult`/`video` dropped — unused
  downstream; `original_title` kept for inspection/debugging; the main
  non-adult file is the seed — adult content is not supported, project
  decision). Malformed line → counted, skipped, first 3 samples kept. Empty
  stream → clear error (not a valid seed). A truncated body (gzip
  mid-stream) → clear error. The full pipeline (parse → 5k-row batches →
  writer load) is I4.

**Acceptance criteria**

- I3.1 Unit tests: date planning (explicit date, default-today via
  injected clock, boundary); stream-parse over fixtures — valid lines,
  mixed malformed (count + samples), empty body, truncated gzip.
- I3.2 Stub-HTTP integration: date N → 403, N−1 → 200 →
  `ResolvedSeed.date` is N−1 and `tried` records both; 500, 500, 200 on
  one date → success with `attempts=3` recorded.
- I3.3 Live check (scripted, in README): against the real
  `files.tmdb.org` export, `row_count == zcat file | wc -l` and id
  uniqueness holds (`SELECT COUNT(DISTINCT id)`). *(M1.5 partial)*
- I3.4 A truncated body (stub writes half the file, full Content-Length)
  surfaces a clear gzip/EOF error, not a silent partial load (exercised
  end-to-end in I4.6).

---

## I4 — Seed ingest: diff, deletions, state

**Purpose:** the parsed seed meets the database: workspace load,
`present_in_seed` flip, deletion of vanished movies, `app_state` + `tmdb_runs`
recorded. End-to-end seed is now real; the daemon's core loop (minus HTTP)
works.

**Files:** `src/seed/stream.rs`, tests in `tests/seed_stream.rs`.

**Design**

- *Pipeline* — `run(client, store, base, requested, today, opts, max) ->
  IngestReport`: resolve a date (§I3), then stream the body through parse
  into 5k-row batches sent to the writer's `LoadSeedStream` job (bounded
  channel → backpressure; the held transaction commits on end-of-stream),
  then `ApplySeedDiff` — one transaction per stage, each awaited over its
  oneshot. The `IngestReport { date_used, url, row_count, total_lines,
  malformed, samples, deletions, deleted_sample, duration_ms }` is the
  single source for the UI response (I5), logs, and the `tmdb_runs.detail`
  JSON (`{tried_dates, attempts, malformed, samples}`).
- *Deletion semantics* (exactly P1 §4): flip marks all current rows 0,
  then re-marks ids present in `tmdb_seed_ids`; ids left at 0 are deleted
  by the cascade (removes `tmdb_releases` + `tmdb_fetch_failures` rows with
  them). The deleted-id sample (≤100, with titles) is collected before the
  DELETE. `--keep-deleted`-style behavior is out of scope for M1.
- *Failure semantics*: any failure before tx C commits → `app_state` seed
  columns untouched (last good seed retained); the `tmdb_runs` row is still
  written with status `failed` + error in `detail` (a fourth writer job
  `RecordRunFailure`). A re-run after failure must converge.

**Acceptance criteria**

- I4.1 Fixture proof (the deletion test, M1.8): fixture seed A
  `{1,2,3}` with pre-seeded `tmdb_movies` rows 1,2,3 (row 1 has
  `tmdb_releases` children) → ingest seed B `{2,3,4}` → movie 1 and its
  releases are gone; rows 2,3 data intact; `tmdb_runs` row: `kind='seed'`,
  `ids=4`, `deletions=1`, `deleted_ids=[1]`; `app_state.seed_date` = B.
- I4.2 Real ingest (M1.5): after ingest, `app_state` holds
  `seed_date`/`seed_file`/`seed_row_count`/`seed_ingested_at` matching the
  streamed body, and `SELECT COUNT(*) FROM tmdb_seed_ids` equals the row
  count.
- I4.3 Idempotent re-run (M1.7): second ingest of the same seed →
  zero deletions, same counts, second `tmdb_runs` row present.
- I4.4 Date fallback visible (M1.6): ingest with an unavailable requested
  date reports the *actually used* date in `IngestReport`, `tmdb_runs.detail`,
  and (via I5) the API response.
- I4.5 Malformed tolerance (M1.9 partial): seed with 5 bad lines ingests,
  `malformed=5` + samples in `tmdb_runs.detail`, row count = good lines.
- I4.6 Truncated/failed stream (M1.9 partial): run fails with a clear
  error, `app_state` unchanged from the last good seed, `tmdb_runs` row
  `failed`.
- I4.7 Retry recorded (M1.10): stub 500/500/200 → ingest completes,
  `tmdb_runs.detail.attempts=3`.

---

## I5 — Web surface: healthz, status API, actions, UI, state machine

**Purpose:** the daemon is observable and steerable: the state machine
drives auto-seed on first startup, the HTTP surface reports everything,
and the embedded UI renders it. M1 complete.

**Files:** `src/state.rs`, `src/web/{router,api,ui.rs}`, `assets/index.html`.

**Design**

- *State machine* — `enum Mode { Steady, Seeding, Paused }` in
  `Arc<Mutex<Mode>>` + `broadcast<ModeEvent>`; transitions are the only
  mutators, each logs and (via writer job `SetMode`) persists
  `app_state.last_mode_change_at`. Startup: `app_state.seed_date IS NULL`
  → auto-trigger the I4 ingest (mode → Seeding → Steady on completion);
  otherwise Steady. **Single-flight**: at most one ingest at a time — a
  second `force-seed` while Seeding gets 409.
- *HTTP* (axum, one router):
  - `GET /healthz` → 200 `{ state, db: "ok" }` (`SELECT 1` on the read
    pool; 503 if the DB is unreachable). *(M1.2)*
  - `GET /api/status` → one JSON: `state`, `daemon_started_at`, `uptime_s`,
    `seed { date, file, row_count, ingested_at }`,
    `corpus { movies_ok, movies_not_found, failures, seed_ids, db_size_bytes }`,
    `last_runs` (10, from `tmdb_runs`), `progress` (when Seeding: phase/done/
    total from the writer's broadcast). *(M1.11)*
  - `GET /api/runs?limit=`, `GET /api/log?lines=` (ring buffer tail).
  - `POST /api/actions/force-seed` body `{ date? }` → 202 `{ run }`;
    validates date, rejects while Seeding (409) or Paused (409). *(M1.6)*
  - `POST /api/actions/pause` / `resume` → transition + 200 new state.
    Paused blocks the startup auto-seed and force-seed; the UI reflects
    transitions within one poll. *(M1.13)*
- *UI* — one embedded (`include_str!`) HTML page, vanilla JS: polls
  `/api/status` every 5 s and `/api/log` every 10 s; renders state badge,
  seed block, corpus block, runs table, log tail; buttons for force-seed
  (optional date input), pause, resume → POST the actions. Zero external
  assets (no CDN/fonts). *(M1.12)*
- *main* — wire state + store + router → `axum::serve`; shutdown hook
  from I2 drains the server before `Store::close()`.

**Acceptance criteria**

- I5.1 `GET /healthz` returns 200 with state + `db:"ok"` (the probe is
  `SELECT 1` on the read pool); 503 is unit-tested by injecting a pool
  failure — not simulated by unlinking the DB file (an open fd survives
  `rm` on Linux, so that would not fail the probe). *(M1.2)*
- I5.2 `/api/status` payload matches the documented shape exactly (schema
  test: fixture JSON compared field-by-field after a real ingest).
- I5.3 Browser check (README procedure): open `/` with no network beyond
  localhost → dashboard renders state/seed/corpus/runs/log from the live
  daemon; DevTools shows no external requests.
- I5.4 First-startup flow: fresh data dir → daemon auto-seeds → UI shows
  Seeding with progress → Steady with seed populated. Force-seed with
  `date=2026-11-15` works; concurrent second force-seed → 409; force-seed
  while Paused → 409; pause/resume reflected in `/api/status` < 6 s.
- I5.5 Full M1 pass: with the daemon running, every criterion of M1 in
  `07_plan.md` is re-verified end-to-end (the README lists the exact command
  per criterion).

---

## Definition of done (applies to every increment)

- `make check` (fmt check + clippy `-D warnings` + all tests) passes at
  each increment's merge; no `unwrap()`/`expect()` outside tests.
- Public items in the lib carry doc comments; new errors are `thiserror`
  types with a human-readable message (the ones users see in UI/CLI).
- Every AC above has a corresponding automated test, or is explicitly a
  manual check recorded in the README with the exact commands.
- The increment's README section: how to run it, how to prove each AC.
- No dead code carried forward (each increment's surface is used by a
  later increment or by tests).
