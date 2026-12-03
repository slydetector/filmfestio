# M3 Increments — Steady-State CDC

M3 is split into four reviewable increments. Each is independently buildable
and testable, ends in a shippable state, and lists its own acceptance criteria
(ACs). Increment ACs cite the milestone criteria (M3.1–M3.11, below) by number —
the detail lives only here, not in `07_plan.md` (see the duplication rule there).
The design is `05_phase2_cdc_design.md` (rewritten 2026-11-18): **Option B —
unconditional full re-fetch** of every changed id.

Shared: crate `filmfestio`, edition `2024`, deps already present (M2). **No new
crates** — CDC reuses `reqwest`, `sqlx`, `jiff`, `tokio`, `governor`, `redis`.
**No schema change** — `app_state.cdc_*` and `tmdb_runs` (`window_start/end`,
`deletions`, `deleted_ids`) are already in `migrations/0001_init.sql`.

## M3 contract (milestone-level)

**Goal:** `filmfestio` keeps the mirror current between re-seeds, using TMDB's
change-data-capture endpoints. Daily, idempotent, self-healing (day-by-day
catch-up works for years — verified retention ≥ 4 years), catches deletions
(404 → delete), and needs **no full re-seed**. Built entirely on Phase 1/2
machinery (token bucket, worker pool, writer, Valkey cache).

**Strategy = Option B.** For every id in the enumerated window: one
`detail + release_dates` call (the Phase 1 fetch path). `200 → upsert`,
`404 → delete`. No per-movie-diff parsing, no key classification, no row
materializer. (Rationale + the rejected alternatives: `05` §3.)

**Scope = the union of I1–I4.** Module map: `cdc/enumerator` (I1), cache
on/off cleanup (I2.0) + `Refresh` mode + `DeleteMovie` writer job + pool
`delete_on_404` (I2), `cdc` pipeline + `state`/cursor (I3), scheduler +
`Mode::Cdc` + config + web (I4).

**Deletion model.** A deletion is a change event (TMDB emits
`general/destroyed`), so a removed id appears in the changes stream and **404s
on re-fetch**. The 404 is the single, authoritative deletion signal — no
seed-diff, no official-export dependency. `tmdb_releases.movie_id … ON DELETE
CASCADE`, so deleting a `tmdb_movies` row removes its release rows.

**Processed-through (the correctness core) — all day dates are UTC.** `app_state.cdc_processed_through`
(Rust: `cdc_processed_through_utc`, a `YYYY-MM-DD` **UTC** calendar date) is the last UTC day
fully processed. Each run enumerates `(cdc_processed_through_utc, yesterday_utc]` — **complete
UTC days only**, never the partial current day — oldest first, re-fetches every
id, and advances `cdc_processed_through_utc` to `yesterday_utc` **only when the run completes
without aborting**. **Every date-typed field/variable in the CDC is suffixed
`_utc`** (`start_date_utc`, `end_date_utc`, `today_utc`, `yesterday_utc`,
`end_day_utc`, `window_start_utc`, `window_end_utc`, `cdc_processed_through_utc`) so a UTC date
is obvious at the call site. **Why "yesterday," in UTC:** "today" (UTC) is a
*partial* day until it rolls over, so we process the last *complete* UTC day
(`yesterday_utc = today_utc − 1`) — a by-design **1-day lag**, no duplicated work
(a day is fetched exactly once, when it is complete). **All day math uses the
UTC clock — the host's timezone is deliberately ignored** (the endpoint's
`start_date`/`end_date` are UTC calendar days — verified live). UTC midnight ≠
local midnight (e.g. US/Central: UTC midnight = 18:00 CST; so the 00:30 UTC
fire is 18:30 CST). Per-id `5xx` failures are counted + logged and do **not**
block the advance (a rare transient miss; the movie re-fetches on its next
change). A `401/403` (bad key) aborts the run → cursor untouched → the next run
re-does the window (idempotent).

**Milestone acceptance criteria (the contract).** Coarse statements only —
operational detail lives in the increment ACs, which cite these by number.

- M3.1 Build clean: release build, `cargo fmt --check`, clippy `-D warnings`,
  all tests pass.
- M3.2 Enumerator: a 1-day window pages `/3/movie/changes` to completion and
  returns a deduped id list; a `(cursor, yesterday]` range (complete days only)
  is the oldest-first concatenation of per-day lists, deduped; `limit` bounds; a `422` (> 14 days) is a clear error, not a silent
  empty.
- M3.3 Cache `Refresh` mode: a 200 overwrites the entry (write-through); a 404
  `DEL`s the entry (subsequent read is a miss). Crawl's `readwrite` behavior is
  unchanged (regression).
- M3.4 A 404 in a CDC run deletes the `tmdb_movies` row (cascades to
  `tmdb_releases`) and removes the cache entry; deleting an absent id is a
  no-op (idempotent).
- M3.5 A CDC run re-fetches every enumerated id unconditionally: `200 → upsert`
  (`updated_by='cdc'`), `404 → delete`, `429/5xx → backoff`, `401/403 → abort`.
- M3.6 The cursor advances to `yesterday` (the last complete day) only on a
  completed (non-aborted) run; a failed/aborted run leaves it untouched (the
  next run re-does the window).
- M3.7 A CDC run records a `tmdb_runs` row (`kind='cdc'`) with
  `window_start`/`window_end`, `ids`, `upserts`, `deletions`, `deleted_ids`,
  `not_found`, `failures`, `duration_ms`, `detail`; `app_state.cdc_*` rollups
  set on success.
- M3.8 The scheduler fires daily at `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY`
  (default `30m`) — a delay after UTC midnight (18:00 CST). A missed fire just
  widens the catch-up window (day-by-day); firing more often is safe
  (idempotent).
- M3.9 `Mode::Cdc` is single-flight (a second `force-cdc` while Cdc → 409;
  Paused blocks it); `POST /api/actions/force-cdc` (`limit`);
  `/api/status` exposes the cdc cursor + days of lag + last-run summary;
  `/api/runs?kind=cdc`.
- M3.10 Catch-up: an N-day gap (old cursor) is processed as N sequential 1-day
  windows (complete days only), oldest first, and converges (all ids
  upserted/deleted, cursor advances to yesterday).
- M3.11 Full M3 pass: every M3 criterion in `07_plan.md` re-verified
  end-to-end (the README lists the exact command per criterion).

---

## I1 — CDC enumerator (the changes stream)

**Purpose:** the CDC "planner" — but it reads the **API**, not the DB. Page
`/3/movie/changes?start_date={utc_day}&end_date={utc_day}` for each **UTC day** in
`(cdc_processed_through_utc, yesterday_utc]` (oldest first), return a deduped id list + the window
bounds (`window_start_utc`/`window_end_utc`). No writer or pool changes. Pure API
paging + a day loop, testable against a stub.

**Files:** `src/tmdb.rs` (a `TmdbClient::changes_day` method), `src/cdc/mod.rs`
(the `enumerate` day-loop), tests in `tests/cdc_enumerator.rs` (stub HTTP, reuse
the shared `Stub`).

**Design**

- *UTC day model (module doc comment in `src/cdc/mod.rs`)* — the module carries
  a short doc comment stating the model (see the Cursor section): all day dates
  are **UTC calendar days** (host TZ deliberately ignored); TMDB's list-endpoint
  `start_date`/`end_date` are UTC days (verified); we process the last *complete*
  UTC day (`yesterday_utc`), a 1-day lag by design; UTC midnight ≠ local midnight
  (e.g. US/Central: UTC midnight = 18:00 CST). This is the "simple explanation"
  a reader needs before touching the dates.
- *Client* — `TmdbClient::changed_ids_for_day(utc_day: &str) -> Result<ChangedIdsForDay, TmdbError>`
  (`ChangedIdsForDay { ids, pages }`): `utc_day` is a `YYYY-MM-DD` **UTC** calendar date; page
  `GET /movie/changes?language=en-US&include_image_language=null&start_date={utc_day}&end_date={utc_day}&page=N`
  (TMDB's param names are fixed; the `_utc` suffix is on our variable) until
  `page == total_pages`, collecting `results[].id` in order. **No within-day dedup** — a
  single day's list is already unique (TMDB returns one entry per changed movie per day,
  verified across 5 days); cross-day dedup lives in the day loop. Each page is an API call
  → paced through the shared token bucket (~100 pages/day).
  A non-2xx other than the handled set classifies as `TmdbError` (a `422` → a
  clear `InvalidRange` variant, not a silent empty).
- *Day loop* — `enumerate(client, cdc_processed_through_utc: &str, end_day_utc: &str, opts)
  -> Result<EnumResult, …>`: for `utc_day in cdc_processed_through_utc+1 ..= end_day_utc`
  (oldest first), `changes_day(utc_day)`; concatenate (preserving day order) +
  dedupe across days (an id changed on two days is fetched once). `end_day_utc`
  is the last **complete** UTC day — the caller passes
  `yesterday_utc = today_utc − 1`; the partial current day is excluded by
  construction (its changes land the next day). `opts.limit` caps the final
  list. `EnumResult { ids, total, pages, window_start_utc, window_end_utc }`
  with `window_end_utc = end_day_utc`.
- *Processed-through read* — `cdc_processed_through_utc` comes from `app_state.cdc_processed_through`; if `NULL` (no
  bootstrap/crawl yet) → a clear error ("run a crawl before cdc"), the day loop
  never starts.
- The id list is the CDC's `total` (for progress/ETA), materialized like M2's
  plan list (a `Vec<i64>`, ~10k entries ≈ a few MB).

**Acceptance criteria**

- I1.1 Stub `changes_day` for a day spanning 2.5 pages (250 ids) → all 250
  deduped ids, pages fetched until `total_pages`. *(M3.2)*
- I1.2 Stub a 3-day gap (`cdc_processed_through_utc = D-3`, `end_day_utc = D-1`) → the concat of
  `D-2`, `D-1` (the complete days), deduped, oldest-first (`D-2`'s ids before
  `D-1`'s); the partial current day `D` is **not** included. *(M3.2, M3.10)*
- I1.3 Stub `422` (a > 14-day single window) → a clear `TmdbError::InvalidRange`,
  not an empty list. *(M3.2)*
- I1.4 `limit 50` → 50 ids; the enumerator only calls `/movie/changes` (never
  a detail endpoint). *(M3.2)*
- I1.5 `cdc_processed_through` is `NULL` → a clear "run a crawl before cdc" error; the day
  loop does not start. *(M3.6)*

---

## I2.0 — Pre-I2 cleanup: cache on/off (drop the mode knob)

**Purpose:** the cache is a *performance* layer (a write-through speedup of
TMDB fetches), not the *data store* (that's SQLite). So the only behavior that
matters for the crawl is `readwrite`; `Refresh` (CDC) is added in I2.
`readonly` and `airgapped` map to no lifecycle step and go. A small M2-touching
refactor that I2 builds on. Done *before* I2.

**The new model** (the mode is **derived** — pipeline + URL presence — not
configured):

| `FILMFESTIO_TMDB_CACHE_URL` | Crawl | CDC |
|---|---|---|
| **absent** | API directly | API directly (no self-heal) |
| **present** | `readwrite` | `Refresh` (I2) |

**Files:** `src/cache/mod.rs` (`CacheMode` → `readwrite` only), `src/config.rs`
(drop `FILMFESTIO_TMDB_CACHE`/`cache_mode`; `cache_url` is the toggle),
`src/state.rs` (`build_source` derives the mode + connects the cache only when
the URL is set), `src/tmdb.rs` (drop `NotCached`), `src/crawl/pool.rs` (drop the
`NotCached`→`not_found` mapping).

**Design**

- *`CacheMode` → `readwrite` only* — drop `Off`/`ReadOnly`/`Airgapped`. "Off"
is no longer an enum value — it's `cache: None`. When `cache` is `None`,
`readwrite` degenerates to plain API (no read/store). `parse` accepts only
`readwrite` (the default); `refresh` is added in I2.
- *Config* — drop `FILMFESTIO_TMDB_CACHE` and `cache_mode`. The presence of
  `FILMFESTIO_TMDB_CACHE_URL` is the on/off toggle (`cache_url: Option<String>`).
- *`build_source`* — derives the mode from the pipeline (crawl→`readwrite`;
cdc→`refresh`, once I2 lands) and connects the cache only when the URL is set.
- *`NotCached`* — removed (it was `airgapped`-only); the crawl's `not_found`
counter counts real 404s only.
- *Offline note* — with `airgapped` gone, an offline run (no API) with the
  cache on gets failed fetches (not `NotCached` skips). Acceptable: offline
  means don't crawl/CDC; the existing corpus (SQLite + cache) remains.

**Acceptance criteria**

- I2.0.1 `FILMFESTIO_TMDB_CACHE` removed; `cache_url` is the toggle; a run with
  the URL absent uses no cache (plain API). *(M3.1)*
- I2.0.2 `readwrite` regression: a hit serves from the cache (zero API call),
  a miss fetches + stores. *(M3.3)*
- I2.0.3 `readonly`/`airgapped` gone from `CacheMode`/`parse`; no `NotCached`
  path remains. *(M3.1)*

---

## I2 — Cache `Refresh` mode + `DeleteMovie` writer job + pool `delete_on_404`

**Purpose:** the write-path changes for CDC. (1) A `Refresh` cache mode
(bypass the read; on 200 overwrite, on 404 `DEL`) so a CDC re-fetch self-heals
the cache. (2) A `DeleteMovie` writer job (a 404 deletes the row). (3) The pool
learns `delete_on_404` (CDC: 404 → delete; crawl: 404 → no write, unchanged).
No pipeline wiring yet.

**Files:** `src/cache/mod.rs` (`CacheMode::Refresh` + its `movie` branch,
`MovieCache::delete`), `src/cache/valkey.rs` (`delete` impl),
`src/store/writer.rs`
(`WriteJob::DeleteMovie` + handler), `src/crawl/pool.rs` (`PoolConfig.delete_on_404`
+ a `deletions` counter on `CrawlProgress`), tests in `tests/tmdb_cache.rs` and
`tests/crawl_pool.rs`.

**Design**

- *`CacheMode::Refresh`* — a new variant (the I2.0 cleanup leaves only
  `readwrite`; this adds `refresh`). In `CachingSource::movie`, **skip the
  read** (a hit would be stale — the id changed), then `inner.movie_body(id)`:
  on `Ok(body)` → `cache.put(id, body)` (overwrite, best-effort) →
  `parse_movie(&body)`; on `Err(NotFound{id})` → `cache.delete(id)` (best-effort)
  → return `NotFound{id}` (so the pool deletes). Pacing is unchanged (the origin
  is paced; there is never a cache read to skip). The mode is the fixed CDC
  mode (not a per-run choice).
- *`MovieCache::delete`* — `async fn delete(&self, id: i64) -> Result<(),
  CacheError>`; the Valkey impl is `DEL filmfestio:movie:{id}` (the existing key
  scheme). A `DEL` of an absent key is a no-op.
- *`WriteJob::DeleteMovie { id, reply }`* + handler: `DELETE FROM tmdb_movies
  WHERE id=?` (cascades to `tmdb_releases`); reply the rows deleted (0 or 1).
  One committed transaction (or a single statement; the writer stays the only
  write path).
- *Pool `delete_on_404`* — a `PoolConfig` field (default `false`, so the crawl
  is unchanged). When `true` (CDC), a 404 sends `DeleteMovie{id}` to the
  writer and counts a **deletion** (a new `CrawlProgress` counter), not a
  `not_found`. When `false` (crawl), a 404 writes nothing and counts
  `not_found` (existing behavior — regression). A 404 never retries in either
  mode.

**Acceptance criteria**

- I2.1 `Refresh`: a 200 stores the fresh body, **overwriting** a prior entry; a
  following `get` returns the new body (asserted by counting stub hits: the
  stored value is the latest response, and the read was bypassed on the
  refresh). *(M3.3)*
- I2.2 `Refresh`: a 404 `DEL`s the entry; a following `get` is `None`. *(M3.3)*
- I2.3 `readwrite` (crawl) regression: a hit serves from the cache (zero stub
  hit), a miss fetches + stores. *(M3.3)*
- I2.4 `DeleteMovie`: deleting a present id removes the `tmdb_movies` row **and**
  its `tmdb_releases` rows (cascade); deleting an absent id → 0 rows (idempotent).
  *(M3.4)*
- I2.5 Pool `delete_on_404=true`: stub 404 → a `DeleteMovie` reaches the writer
  (row gone), counted as a deletion, no retry. `delete_on_404=false`: stub 404 →
  no write, counted `not_found` (regression). *(M3.5, M3.4)*

---

## I3 — CDC pipeline: enumerate → re-fetch → upsert/delete → advance cursor

**Purpose:** wire I1 + I2 into a `run_cdc` that mirrors `run_crawl`. This is the
core: enumerate the window, re-fetch every id through a `Refresh` source,
upsert/delete, then advance the cursor + record the run — atomically, only on a
completed (non-aborted) run. M3's correctness core.

**Files:** `src/cdc/mod.rs` (the `run` orchestration + `CdcReport`),
`src/state.rs` (`run_cdc` + `record_cdc` + a `finish_cdc_failed`),
`src/store/mod.rs` (`get_cdc_processed_through` / `set_cdc_processed_through`), tests in
`tests/cdc_pipeline.rs` (stub HTTP + a real writer over temp SQLite).

**Design**

- *Report* — `CdcReport { window_start_utc, window_end_utc, ids, upserts, deletions,
  deleted_sample, not_found, failures, duration_ms, aborted }` — the single
  source for the run row, logs, and the API response (mirrors `CrawlReport`).
- *`run_cdc(limit)`* (caller has called `begin_cdc`): (1) read `cdc_processed_through`
  (`NULL` → `CdcRunError::NoCursor`); (2) `validate_key` (fail fast); (3)
  compute `end_day_utc = yesterday_utc = today_utc − 1` (the last complete UTC
  day) and `enumerate` (I1) → id list + `window_start_utc`/`window_end_utc`
  (with `window_end_utc = end_day_utc`); (4)
  build the source in **`Refresh`** mode (the CDC cache mode is fixed —
  `Refresh` — not a per-run choice; a `Readwrite`-style hit-serve would be
  stale); (5) run the pool (I5-style) over the list with `delete_on_404=true`;
  (6) build the `CdcReport`; (7) if the run **completed without aborting**,
  atomically `set_cdc_processed_through_utc(window_end_utc)` + the `tmdb_runs` row +
  `app_state.cdc_*` rollups; on an abort (bad key, run error), record the run
  row `status='failed'` and leave the cursor; (8) return to `Steady`.
- *Cursor advance* — `UPDATE app_state SET cdc_processed_through=? … WHERE id=1` in the
  **same transaction** as the `tmdb_runs` insert + `cdc_last_run_*` rollups
  (one commit). Advanced only when `!aborted`. A crash/kill before the commit →
  cursor unchanged → the next run re-enumerates the same window (idempotent
  upserts + idempotent deletes).
- *Progress* — the pool's `CrawlProgress` now carries `deletions`; the time-based
  log ticker (reused from M2, `FILMFESTIO_TMDB_PROGRESS_INTERVAL_SECS`) samples
  `done/total (pct) rate eta upserts=N deletions=N failed=N` and a final summary
  line. `not_found` is unused in CDC (a 404 is a deletion); it stays in the
  struct for the crawl.
**Acceptance criteria**

- I3.1 Stub 3 ids (2 return 200, 1 returns 404) → 2 upserted
  (`updated_by='cdc'`), 1 deleted, a `tmdb_runs` row `kind='cdc'` with the right
  `ids/upserts/deletions`, `app_state.cdc_processed_through` advanced to `yesterday_utc`
  (`window_end_utc`). *(M3.5, M3.7)*
- I3.2 Stub 401 on the first request → the run aborts; the run row
  `status='failed'`; `cdc_processed_through` **unchanged** (a restart re-runs the window).
  *(M3.6, M3.7)*
- I3.3 Cursor 3 days old → the run processes the complete days up to yesterday,
  upserts/deletes all, cursor → yesterday. *(M3.10)*
- I3.4 With the progress interval short, the run logs a
  `cdc in progress: done/total (pct) rate eta upserts=… deletions=… failed=…`
  line per tick + a final summary; `0` disables the ticker. *(M3.7)*

---

## I4 — Scheduler, `Mode::Cdc`, config, and web surface

**Purpose:** the daemon integration: the daily scheduler, the `Mode::Cdc` state
(single-flight), the `FILMFESTIO_CDC_*` config keys, and the API/UI surface. M3
complete.

**Files:** `src/state.rs` (`Mode::Cdc` + `begin_cdc`/`end_cdc` + `spawn_cdc` +
the scheduler task), `src/config.rs` (the
`FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` env key), `src/web/api.rs`
(`force-cdc` + the cdc block in `/api/status`), `src/web/ui.rs` (the cdc block in the
dashboard), `src/main.rs` (spawn the always-on scheduler).

**Design**

- *`Mode::Cdc`* — a new variant (distinct from `Crawl`). Transitions:
  Steady→Cdc→Steady; single-flight (a second `force-cdc` while Cdc, or a
  scheduler fire while Cdc, → 409 / skipped). Paused blocks a new cdc.
  `begin_cdc` is the atomic Steady→Cdc (mirrors `begin_crawl`).
- *Config* — `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` (default `30m` — human-friendly
  duration: `30m`, `2h30m`, …; `0 ≤ d < 24h`), parsed + validated in
  `Config::from_env`. The re-fetch reuses the crawl's TMDB client + workers
  (single-flight, so they share `FILMFESTIO_TMDB_RPS_LIMIT` / `FILMFESTIO_TMDB_WORKERS`)
  — no separate CDC rate/workers.
- *Scheduler* — `main` always spawns a `tokio` task (a sleep loop to the next
  UTC-midnight + `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` fire) that attempts a cdc run:
  `begin_cdc` → on `Err(current)` skip the fire (already Cdc/Paused) → on `Ok`,
  `run_cdc` (I3) → `end_cdc`. A pre-crawl fire is a `NoCursor` no-op. A missed
  fire is not special-cased — the next fire's enumerator just widens the
  `(cursor, yesterday]` window (catch-up). Firing more often is safe (idempotent).
  The scheduler task is aborted on shutdown (it's a long-lived sleep loop, not
  a short run to join).
- *Web* — `POST /api/actions/force-cdc` (body `{ "limit": N? }`);
  409 while Cdc/Paused. `GET /api/status` gains a `cdc` block
  (`{ processed_through, days_of_lag, last_run: { at, status, ids, upserts, deletions, failures } }`);
  `days_of_lag = today - processed_through` (a date diff; `null` `processed_through` → `null`). In
  steady state the cursor sits at `yesterday`, so **`days_of_lag = 1` is the
  normal, healthy value** (the by-design 1-day lag); a value > 1 signals a
  missed scheduler fire (catch-up in progress). `GET /api/runs?kind=cdc` returns
  cdc run rows (the existing `runs` handler already filters by `kind`).

**Acceptance criteria**

- I4.1 A near fire time → a fire starts a
  `Mode::Cdc` run, completes, returns to Steady; a second concurrent fire is
  skipped (single-flight). *(M3.8)*
- I4.2 `force-cdc` while Cdc → 409; while Paused → 409; while Steady → starts a
  run. *(M3.9)*
- I4.3 `/api/status` reports the cdc `processed_through`, `days_of_lag` (steady state = 1),
  and the last cdc run summary (at/status/ids/upserts/deletions). *(M3.9)*
- I4.4 `/api/runs?kind=cdc` returns the cdc run rows (and excludes crawl/seed
  rows). *(M3.9)*
- I4.5 Config: all four `FILMFESTIO_CDC_*` keys parse with their defaults; a bad
  value (e.g. `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY=25h0m`) → a clear parse
  error. *(M3.1)*
- I4.6 Full M3 pass: every M3 criterion in `07_plan.md` re-verified end-to-end
  (README lists the exact command per criterion). *(M3.11)*

---

## Definition of done (applies to every increment)

- `make check` (fmt check + clippy `-D warnings` + all tests) passes at each
  increment's merge; no `unwrap()`/`expect()` outside tests (except the
  established `Mutex::lock()` and closed-store `expect`, per M1/M2).
- Public items in the lib carry doc comments; new errors are `thiserror` types
  with a human-readable message (the ones users see in UI/logs).
- Every AC above has a corresponding automated test, or is explicitly a manual
  check recorded in the README with the exact commands.
- The increment's README section: how to run it, how to prove each AC.
- No dead code carried forward (each increment's surface is used by a later
  increment or by tests).
- The M2 streaming invariant (M2.12) still holds: no new full-corpus
  materialization; the only unbounded growth is the id list per window (~10k
  i64s) + one bounded write queue + a bounded number of in-flight responses.
