# M2 Increments — Crawl

M2 is split into seven reviewable increments. Each is independently
buildable and testable, ends in a shippable state, and lists its own
acceptance criteria (ACs). Increment ACs cite the milestone criteria
(M2.1–M2.16, below) by number — the detail lives only here, not in
`07_plan.md` (see the duplication rule there).

Shared: crate `filmfestio` (lib + thin `main`), edition `2024`, deps from the
daemon doc §8 (`reqwest`, `sqlx`, `jiff`, `serde`, `thiserror`, `tracing`,
`tokio` + `tokio-util`) plus `governor` (I2 — the shared rate limiter),
`redis` (I7 — the async client for the Valkey response-cache sidecar), and
`flate2` promoted to a normal dep (I7 — zlib-compressed cache values; it is
already a dev-dep).
**A `TMDB_API_KEY` is required and validated in
M2** (M1 ran without one; validation starts here, M2.2).

**Crate-version rule (applies to all increments):** when adding a
dependency, resolve its version **live from crates.io at implementation
time** — never from model memory. Concretely: `cargo add <crate>` picks the
current latest stable; if a crate looks missing/renamed/consolidated in the
docs, re-check its current name and status on crates.io before adopting it.

## M2 contract (milestone-level)

**Goal:** `filmfestio` fetches the full TMDB movie corpus (detail +
`release_dates` for every seed id) at a bounded rate, upserts it into
SQLite with per-movie durability, records each run, and reports progress —
a one-off ~8 h crawl that is resumable from the DB and, on first
startup (empty DB), runs automatically after the M1 seed.

**Scope = the union of I1–I7.** Module map: `tmdb` (I1), `ratelimit` (I2),
`crawl/planner` (I3), writer `UpsertMovie` (I4), `crawl/pool` (I5),
`crawl` orchestration + `state`/`config`/`web` wiring (I6), `cache` (I7 —
the Valkey response cache). Behavior details live only in the increment
designs — this section is a map, not a spec.

**Streaming model (the M2 analog of M1's).** M1 streamed one HTTP body
(seed file) with no disk and no full buffer. M2 streams a *sequence of
~1.28M small HTTP responses*; the invariant is the same — consume each
response, transform it, write it, drop it; never hold the corpus. The three
buffering points and their decisions:

- **Job list** — materialized `Vec<i64>` (~10 MB), *not* streamed. It is
  the crawl's `total` (for progress/ETA) and lets the planner filter +
  order in SQL. (Deliberately the opposite of M1: M1's file was 28 MB →
  1.3M lines we refused to buffer; M2's list is 10 MB of i64s.)
- **Each response** — buffered whole via `resp.json::<T>()` (1–200 KB),
  parsed, serialized to a compact write payload, then dropped. One body
  per worker in flight.
- **Parse** — fused into the fetch worker (P1 §8: "all parsing in workers;
  the writer does only SQLite work"). No separate parse queue.

The **write path is per-movie**: one `UpsertMovie` job = one movie = one
committed transaction. This is the *key difference* from M1, whose seed
load was one large atomic transaction. Per-movie commits make the crawl
**resumable** (the DB is the checkpoint; a killed run re-plans and only
unfetched ids remain — P1 §8, §10). Bounded mpsc queues (jobs + writes)
give backpressure: a slow writer stalls workers, not memory.

**Peak working set** (the streaming payoff): job list ~10 MB + 24 in-flight
responses ~5 MB + bounded write queue (1000 payloads) ~3 MB ≈ **20–30 MB**
to build a 4–8 GB corpus that is never fully in memory. This is asserted by
M2.12.

**Out of scope (later milestones):** daily CDC + scheduler (M3), REPAIR
mode + gap repair (M3), addon catalog/meta routes (M4), `filmfestio-cli`,
Docker image (M5), lazy credits in `meta_cache` (M4). M2 writes the corpus
only; it does not serve catalogs.

**Milestone acceptance criteria (the contract).** Coarse statements only —
operational detail (exact commands, fixtures, stubs) lives in the increment
ACs, which cite these by number.

- M2.1 Build clean: release build, `cargo fmt --check`, clippy `-D
  warnings`, all tests pass.
- M2.2 API key validated at startup with one `GET /3/configuration` call;
  a bad/empty key → clear error and **no crawl is started** (the daemon
  still serves the M1 surface).
- M2.3 One movie fetch parses `detail` + `release_dates` into the flat
  write payload; a real response fixture (Minotaur, 848700) yields the
  expected flat columns and its full set of `type=1` release rows.
- M2.4 Fetches are paced to the configured rate (default 38 rps, measured);
  a `429` is honored via its `Retry-After` (header, then body `retry_after`),
  falling back to exponential backoff when that is absent.
- M2.5 Planner: first run lists all seed ids; a re-seed lists only the
  unfetched (ids with no `tmdb_movies` row); ordering is new-ids-first then
  popularity-descending; `limit` bounds the list; `dry-run` reports the
  count without fetching.
- M2.6 `UpsertMovie`: inserts a new movie, updates an existing one
  (`updated_at`/`updated_by` set); `tmdb_releases` is replaced via
  delete-then-insert (handles rows added *and* removed between fetches);
  a 404 and a failed fetch both write no row (left unfetched, retried next
  run).
- M2.7 Crawl pool per-request lifecycle: 200 → upsert the movie row; 404 →
  no write (no retry); 429 → honor `Retry-After` (else backoff) then
  success, 5xx/network → backoff; 401/403 → abort the run;
  exhausted retries → leave unfetched (no row, retried next run); the
  worker→writer queue is bounded (backpressure).
- M2.8 A crawl run records a `tmdb_runs` row (`kind='crawl'`) and
  refreshes `app_state` rollups (`crawl_started_at`/`crawl_finished_at`,
  `movies_ok`).
- M2.9 First startup (empty DB) auto-runs: M1 seed → the full crawl to
  completion; the UI shows progress (done/total, rate, ETA) the whole time.
- M2.10 Resumability: a crawl killed mid-way is resumed on restart —
  the planner re-derives the remaining ids and the run converges (no
  re-fetch of already-fetched ids).
- M2.11 `/api/status` reflects the active crawl (state, progress) and
  reports it accurately.
- M2.12 Streaming invariant: peak memory is bounded (no full-corpus
  materialization); a full crawl holds no more than one job list + one
  bounded write queue + a bounded number of in-flight responses.
- M2.13 A time-based progress log line is emitted on a fixed interval
  (default 10 s, `FILMFESTIO_TMDB_PROGRESS_INTERVAL_SECS`; `0` disables it), summarizing
  done/total, percentage, current rate, ETA, and the `ok` / `not_found` /
  `failed` counts; a final summary line is logged at run completion.
- M2.14 Full M2 pass: with the daemon running, every M2 criterion in
  `07_plan.md` is re-verified end-to-end (the README lists the exact command
  per criterion).
- M2.15 A crawl runs against a persistent TMDB response cache (an out-of-
  band Valkey sidecar), selectable per run: `off` (default, no cache),
  `readwrite` (writethrough — serve cached, fetch + store on miss),
  `readonly` (serve cached, fetch on miss but do **not** store),
  `airgapped` (fully offline — serve cached, skip on miss). The cache is
  external to
  `filmfestio.db` and to the process (the M2.12 streaming invariant is
  unchanged).
- M2.16 A fully-warm cache yields a full crawl with **zero** TMDB API calls
  at local, unpaced speed — the offline/lightning testing use case.

---

## I1 — TMDB API client: request, parse, key validation

**Purpose:** the TMDB boundary, in isolation: one request per movie, a
typed parse of `detail` + `release_dates` into our flat write payload,
error classification, and up-front key validation. No crawl, no writer
changes — pure client + types, testable against fixtures and a stub.

**Files:** `src/tmdb.rs`, tests in `tests/tmdb.rs` (+ fixture
`tests/fixtures/minotaur_848700.json`).

**Design**

- *Client* — one `reqwest::Client` (rustls, `gzip`/`json`), base
  `https://api.themoviedb.org/3`, `Authorization: Bearer <key>` on every
  call, 30 s timeout. Owned by the crawl; not the seed (the seed host is
  separate, I5/I6).
- *Request* — `GET /movie/{id}?language=en-US&append_to_response=release_dates`
  (P1 §6 — one call returns the detail object **plus** `release_dates`;
  no second endpoint).
- *Parse* — serde into `MovieDetail` (flat fields) + nested
  `release_dates.countries[]`; emit a `MoviePayload { movie: MovieCols,
  releases: Vec<ReleaseRow>, details_json: String }`. Boundary rules
  (P1 §6): `release_date` ISO ts → `YYYY-MM-DD`; `NULL` → `''` for
  `certification`/`note`/`tagline`/`homepage`/`overview`;
  `genres`/`production_companies`/`production_countries`/`spoken_languages`
  → comma-joined names (as returned); `details_json` = the full detail
  object re-serialized compactly. Duplicate release rows dedupe on the
  `tmdb_releases` PK at insert (I4), not here.
- *Errors* — typed `TmdbError`: `NotFound` (404), `Auth` (401/403),
  `RateLimited` (429), `Server` (5xx), `Network`, `BadBody`. Classify from
  the response status; the crawl pool (I5) acts on the variant.
- *Key validation* — `validate_key()`: one `GET /configuration`; 200 → ok,
  401/403 → `Auth` (bad key). Called once at startup (I6), before any crawl.
  The key is never persisted.

**Acceptance criteria**

- I1.1 Parse the Minotaur fixture (`append_to_response=release_dates`
  response): flat columns match expectations (title, runtime, `movie_status`,
  `imdb_id`, comma-joined genres, …) and the `type=1` release-row count
  matches the fixture (94 rows; the doc's §13 verified figure). *(M2.3)*
- I1.2 Each `release_dates` entry → one `ReleaseRow { country, release_date
  (YYYY-MM-DD), type, certification ('' if null), note ('' if null) }`; a
  `NULL` `note` becomes `''`, not a null. *(M2.3)*
- I1.3 Status classification: 200→Ok, 404→NotFound, 401/403→Auth, 429→
  RateLimited, 500→Server, connection reset→Network (unit, stub responses).
- I1.4 `validate_key()`: stub 200 → Ok; stub 401 → `Auth` with a clear
  "bad TMDB key" message. *(M2.2)*

---

## I2 — Rate limiter (token bucket)

**Purpose:** a shared, `Arc`-held token bucket that paces all fetch workers
to the configured rate (38 rps default). The bucket — not the worker count —
is the pacing mechanism (P1 §6). 429 handling lives in I5 (honor
`Retry-After`, fall back to backoff); this increment is pure pacing.

**Files:** `src/ratelimit.rs`.

**Design**

- **`governor`** (live `cargo add governor`, current stable): a direct token
  bucket, capacity 50, refill `rate` tokens/sec (default **38**,
  `FILMFESTIO_TMDB_RPS_LIMIT`), shared across workers via `Arc`. Workers call
  `limiter.until_ready().await` before each request. Chosen over a
  hand-rolled bucket because the P1 429-nudge (a runtime refill change) is
  **dropped**: honoring `Retry-After` per request (I5) is sufficient for
  correctness, so a fixed-rate bucket is all we need. *(Decision, 2026-11-17:
  governor, no nudge; 38 sits just under TMDB's ~40 rps free ceiling.)*
- Shared across workers via `Arc<RateLimiter>`; every worker `acquire()`s
  one token before each request.
- The seed download (M1) is on a different host and does **not** draw from
  this bucket (P1 §6).

**Acceptance criteria**

- I2.1 Steady state: N concurrent acquirers sustain ~`rate` acquisitions/s
  over a measured window (tolerance ±10%), with an initial burst up to
  capacity. *(M2.4)*
- I2.2 The bucket holds steady at `rate` under sustained load (no drift, no
  per-request bookkeeping) — a long soak stays within ±10% of 38/s. *(M2.4)*
- I2.3 No global lock contention: acquisition is fast-path when tokens are
  available (a burst completes without sleeping).

---

## I3 — Job planner

**Purpose:** decide *which* ids to fetch and *in what order*, from the DB —
the resumability primitive. Re-seeds fetch only what's missing; the ordering
lands high-value coverage early.

**Files:** `src/crawl/planner.rs`, tests in `tests/planner.rs` (sqlite
fixtures via `tests/common`).

**Design**

- *Mode* — a single mode: `tmdb_seed_ids LEFT JOIN tmdb_movies WHERE
  m.id IS NULL` → every seed id with **no fetched row**. A 404 and a failed
  fetch both write no row, so both re-fetch on the next run (accepted until
  proven a problem — see M2.6). First run and re-seed are the same query.
  *(P1 §5 also defined `refetch-all` / `refetch-stale` / `retry-failures`;
  dropped — a festival catalog's premiere data is historical and stable.)*
- *Ordering* — popularity descending: `ORDER BY s.popularity DESC` (the
  `tmdb_seed_ids` popularity is the ordering key; `original_title` is not
  used). Every returned id has no row, so there is no new-vs-existing tier.
- *Bounds* — `limit N` appends `LIMIT N`; `dry-run` returns the count only
  (no fetch).
- *Output* — a **materialized** `Vec<i64>` (the streaming-model decision,
  M2 contract). The planner also returns the count for progress/`dry-run`.
  The list is the crawl's `total`.

**Acceptance criteria**

- I3.1 First run (empty `tmdb_movies`): planner returns every seed id —
  count == seed row count. *(M2.5)*
- I3.2 Partial corpus: pre-seed `tmdb_movies` with some fetched rows →
  planner returns only the ids with no row. *(M2.5, M2.10)*
- I3.3 Ordering: a fixture with varied popularity is returned strictly in
  popularity-desc order. *(M2.5)*
- I3.4 `limit 10` returns 10; `dry-run` returns the full count without a
  fetch. *(M2.5)*

---

## I4 — Writer: `UpsertMovie`

**Purpose:** the per-movie write path. One job = one movie = one committed
transaction: upsert `tmdb_movies` (content + `updated_at`/`updated_by`),
replace its `tmdb_releases`. This is the durability/resumability unit
(P1 §7.2).

**Files:** `src/store/writer.rs` (extend the `WriteJob` enum + a handler).

**Design**

- *Job* — `WriteJob::UpsertMovie { payload: MoviePayload, reply }`.
  `payload` carries the flat `MovieCols`, the `Vec<ReleaseRow>`, and the
  compacted `details_json` — produced by I1/I5 from a **200** only. A 404
  and a failed fetch never reach the writer (the pool writes nothing for
  them — the id stays unfetched). The writer does no parsing.
- *Transaction* (one, per movie — P1 §7.2):
  1. `INSERT INTO tmdb_movies (…) ON CONFLICT(id) DO UPDATE SET …` — all
     denormalized cols, `details_json`, `updated_at = now`, `updated_by =
     'crawl'`.
  2. `DELETE FROM tmdb_releases WHERE movie_id=?` then batch
     `INSERT … INTO tmdb_releases …` — delete-then-insert handles both added
     *and* removed festival rows between fetches.
  3. `COMMIT`.
- *Progress* — the writer stays generic: it replies per job; the crawl's
  progress is owned by the pool (I5). The writer remains the **only** write
  path.

**Acceptance criteria**

- I4.1 New movie (200): upsert inserts a `tmdb_movies` row (content +
  `updated_at`/`updated_by`) + its `tmdb_releases` rows. *(M2.6)*
- I4.2 Update: re-upsert the same id with changed data → the row is
  updated (not duplicated) and `tmdb_releases` fully replaced. *(M2.6)*
- I4.3 Release replacement: upsert with a release row *removed* from a prior
  fetch → that row is gone after the upsert (delete-then-insert). *(M2.6)*
- I4.4 One transaction per movie: an error mid-transaction rolls back only
  that movie (a following movie's upsert still commits). *(M2.6, M2.10)*

---

## I5 — Crawl pool: workers + per-request lifecycle

**Purpose:** N concurrent fetchers that turn the planner's id list into
writer jobs, applying the P1 per-request lifecycle (retries, `Retry-After`/
backoff on 429, 401/403 abort, dead-letter) and bounded-queue backpressure.

**Files:** `src/crawl/pool.rs`, tests in `tests/crawl_pool.rs` (stub HTTP +
a real writer over temp SQLite).

**Design**

- *Workers* — `--workers`/`FILMFESTIO_TMDB_WORKERS` (default 24) `tokio` **async
  tasks** (not OS threads — tokio multiplexes them over the core-count
  thread pool; a worker mostly parks awaiting I/O). 24 is tuned to saturate
  38 rps: at ~200 ms/response, sustaining 38 rps needs ~8 in flight
  (`rate × latency`), and 24 leaves headroom for latency variance. The
  bucket sets the pace; the workers provide the concurrency to keep up.
  They pull movie ids from a bounded job channel (fed by the planner, I6).
- *Per-request lifecycle* (P1 §6.1–6.7):
  1. `acquire()` a token (I2) → `GET` the movie (I1).
  2. `200` → parse → `MoviePayload` → `UpsertMovie{payload}` (full) to the
     **bounded** writer queue (1000). A full queue blocks the worker
     (backpressure — no unbounded memory).
  3. `404` → **no write** (the id stays unfetched); **no retry**; counted
     as `not_found` in the run log.
  4. `429` → honor the wait the server gives: read `Retry-After` (header:
     seconds, capped ~60 s; else the body's `retry_after`), sleep it, retry.
     No `Retry-After` present → fall back to exponential backoff
     1s,2s,4s,8s,16s (+25% jitter). `5xx` → same exponential backoff, up to
     `--retries`/`FILMFESTIO_TMDB_RETRIES` (default 5).
  5. Exhausted retries → **no write** (the id is left unfetched, so it
     re-plans next run); counted as a failure; crawl continues.
  6. `401`/`403` → **abort the whole run** (bad key — signal the run task,
     stop pulling jobs). *(M2.2, M2.7)*
  7. Network/timeout (30 s) → same backoff path as 5xx.
- *Abort* — a shared `CancellationToken`/oneshot: on 401/403 (or a run
  error) workers stop pulling and in-flight requests finish; the run
  surfaces the failure (I6 records it).
- *Progress* — the pool owns an `Arc<CrawlProgress>` snapshot (atomic
  `done`, `total`, `ok`, `not_found`, `failed`, `started_at`), updated in
  memory as each request settles. This is the single source for the UI poll
  and the time-based log ticker (I6) — no separate per-1000 broadcast for
  the crawl.

**Acceptance criteria**

- I5.1 Stub 200 → a `tmdb_movies` row (`updated_at` set) with releases.
  *(M2.7)*
- I5.2 Stub 404 → no row written, no retry (exactly one request), counted
  as `not_found`. *(M2.7)*
- I5.3 Stub 500, 500, 200 → the movie is fetched (row written) after 3
  attempts. *(M2.7)*
- I5.4 Stub 401 on the first request → the run aborts (no further ids
  fetched), error propagates to I6. *(M2.7, M2.2)*
- I5.5 Stub 5xx on every attempt (retries exhausted) → no row written (left
  unfetched), counted as a failure; the crawl continues to the next id.
  *(M2.7)*
- I5.6 A 429 carrying `Retry-After: 10` sleeps ~10 s (the measured wait
  matches the header) then retries; a 429 with **no** `Retry-After` falls
  back to exponential backoff. *(M2.7, M2.4)*
- I5.7 Backpressure: with the writer artificially stalled, the bounded
  write queue fills and a worker blocks on `send()` (memory does not grow
  unboundedly). *(M2.12)*

---

## I6 — Crawl orchestration, run recording, progress, state

**Purpose:** wire I1–I5 into the daemon: run the crawl end-to-end,
record it, expose it, and make first-startup (empty DB) auto-crawl. M2
complete.

**Files:** `src/crawl/mod.rs`, `src/state.rs`, `src/config.rs`,
`src/web/api.rs`, `src/web/ui.rs` (progress block), `src/main.rs`.

**Design**

- *Config* — add `FILMFESTIO_TMDB_RPS_LIMIT` (38), `FILMFESTIO_TMDB_WORKERS` (24),
  `FILMFESTIO_TMDB_RETRIES` (5), `FILMFESTIO_TMDB_PROGRESS_INTERVAL_SECS` (10; `0` = off),
  and `FILMFESTIO_TMDB_CRAWL_LIMIT` (unset = all) — a dev/testing cap on items
  crawled per run. A per-run `limit` (from the `start-crawl` action) takes
  precedence when present. `TMDB_API_KEY` already required (M1 config).
- *Orchestration* — `crawl(store, client, key, cfg, requested, limit)
  -> CrawlReport`: (1) `validate_key` (I1) — fail fast, no crawl on a bad
  key; (2) ensure the M1 seed is loaded (reuse the existing seed
  pipeline); (3) `plan` (I3) → materialized id list + total; (4) run the
  `pool` (I5) over the list; (5) record the run (below). A `CrawlReport {
  ids, upserts, not_found, failures, duration_ms, aborted }` is the single
  source for the run row, logs, and the API response.
- *Run recording* — a `tmdb_runs` row `kind='crawl'` (ids, upserts,
  not_found, failures, duration_ms, `detail` = `{rate, workers,
  aborted, reason?}`) and `app_state` rollups: `crawl_started_at`,
  `crawl_finished_at`, `movies_ok` (P1 §3.5). A failed
  run (bad key, 401/403 abort, run error) writes `detail.status='failed'`
  and leaves the rollups at their last good values.
- *State machine* — add `Mode::Crawl` (distinct from `Seeding`:
  Seeding = seed-only, M1; Crawl = seed + crawl). Transitions:
  Steady→Crawl→Steady; single-flight (a second `start-crawl` while
  Crawl → 409). Paused blocks a new crawl.
- *Actions* — `POST /api/actions/start-crawl` (body
  `{ limit?, date? }`) — the single mode is the re-seed-delta, so there is
  no `mode` field. 409 while Crawl/Paused. *(M2.11)*
- *Auto-crawl* — startup: after the M1 auto-seed, if the DB has **no
  `tmdb_movies` rows yet** (empty corpus), enter Crawl and run
  to completion (UI shows progress from second zero). An already-partial
  corpus does **not** auto-crawl (resume is an explicit action, M2.10).
- *Progress* — the pool's `CrawlProgress` snapshot (I5) is surfaced in
  `/api/status` as `progress { done, total, rate, eta, failures }` (the UI
  polls it; reads are WAL-safe). A **time-based log ticker** (a `tokio`
  interval, `FILMFESTIO_TMDB_PROGRESS_INTERVAL_SECS`, default 10 s, `0` = off) samples
  the snapshot on each tick and logs
  `crawl in progress: done/total (pct) rate eta ok=N not_found=N failed=N`;
  it stops when the run ends and emits a final summary line at completion.
  *(M2.9, M2.11, M2.13)*

**Acceptance criteria**

- I6.1 A full `start-crawl` (stub corpus) ends with a `tmdb_runs` row
  `kind='crawl'` carrying the correct ids/upserts/not_found/failures
  and `app_state` rollups set. *(M2.8)*
- I6.2 First startup, empty data dir → auto-seed (M1) → auto-crawl runs
  to completion; `/api/status` shows `state=crawl` with live progress
  (done/total) during the run. *(M2.9, M2.11)*
- I6.3 Bad key: `start-crawl` with a failing `/configuration` → no
  crawl, run row `status='failed'`, rollups unchanged. *(M2.2, M2.8)*
- I6.4 `start-crawl` while Crawl → 409; while Paused → 409. *(M2.11)*
- I6.5 Resumability: a crawl killed mid-way (SIGTERM) → restart
  re-plans → only unfetched ids are fetched → the corpus
  converges (no re-fetch of already-fetched ids). *(M2.10)*
- I6.6 Memory: a crawl of a large fixture keeps peak RSS bounded (no
  full-corpus materialization) — the job list + one write queue + N
  in-flight responses only. *(M2.12)*
- I6.7 With the progress interval set to a short value, the crawl logs a
  `crawl in progress: done/total (pct) rate eta ok=… not_found=… failed=…`
  line on each tick and a final summary line at completion; `0` disables the
  ticker. *(M2.13)*
- I6.8 Full M2 pass: every M2 criterion in `07_plan.md` re-verified
  end-to-end (README lists the exact command per criterion). *(M2.14)*

---

## I7 — TMDB response cache (Valkey sidecar)

**Purpose:** a persistent, O(1) cache of raw TMDB movie-detail responses, held
in an **out-of-band Valkey** (Linux-Foundation Redis fork) sidecar, that a
crawl can use **on/off per run**. Two goals: (1) a fully-warm corpus re-crawls
with **zero TMDB API calls** (deterministic, offline, no key/quota) for
  testing; (2) a warm crawl runs at **local, unpaced speed** (minutes, not
~9 h). The cache is external to `filmfestio.db` and to the process — it does not
change the M2.12 streaming invariant (the daemon's peak memory is unchanged;
the corpus lives in Valkey).

**Files:** `src/cache/mod.rs` (the `MovieCache` trait + `CacheMode`),
`src/cache/valkey.rs` (the Valkey impl), `src/tmdb.rs` (a `TmdbSource` trait +
`TmdbClient::movie_body`), `src/crawl/pool.rs` (generic over `TmdbSource`),
`src/state.rs` (build the source from mode + limiter), `src/config.rs`
(`FILMFESTIO_TMDB_CACHE`, `FILMFESTIO_TMDB_CACHE_URL`), `src/web/api.rs` (per-run
`cache` on `start-crawl`), `Makefile` (Valkey sidecar targets), tests in
`tests/tmdb_cache.rs` (reuses the Minotaur fixture + the shared `Stub`).

**Design**

- *Backend* — **Valkey**, run as a `docker run` sidecar, managed by make
  targets (below). O(1) string `GET`/`SET` keyed by `movie_id`. Persistence:
  AOF (`appendfsync everysec`) + RDB snapshots (`save`),
  `maxmemory-policy noeviction` (the corpus must stay **complete** for offline
  crawls — never evict). Chosen over file-per-movie (no ~1.27 M inodes; one
  compact, compressible store) and over SQLite (a purpose-built O(1) cache,
  out-of-band, no schema in the main DB).
- *What is cached* — the **raw 200 response body** (the JSON string), keyed by
  `movie_id`. A hit re-runs the existing pure `parse_movie(&body)` → an
  identical `MoviePayload` (lossless, decoupled from the struct —
  `MoviePayload` is not `Serialize`). Only **200s** are cached;
  `429`/`5xx`/`Network` are never cached (transient). **404s are not cached**
  in v1 (a miss in `airgapped` mode is a `not_cached` skip). Values are
  **zlib-compressed** before `SET` (Valkey stores opaque bytes) → ~3–4×
  smaller RAM + RDB (directly fixes the “uncompressed / huge” objection to
  file-per-movie).
- *Interface* — `MovieCache` trait: `async get(&self, id) ->
  Result<Option<Vec<u8>>, CacheError>` (the compressed body), `async put(&self,
  id, body: &str)` (the raw body, compressed before storing).
  Backend-swappable (Valkey now; file/`redb` later). `CacheError` is a
  `thiserror` type.
- *Source abstraction* — new `TmdbSource { async movie(id) ->
  Result<MoviePayload, TmdbError>; async validate_key() ->
  Result<(), TmdbError> }`. `TmdbClient` impls it (behavior unchanged). Add
  `TmdbClient::movie_body(id) -> Result<String, TmdbError>` (the HTTP call +
  the raw 200 body, same status classification); `movie()` =
  `parse_movie(&movie_body(id)?)`. The pool's `client: &TmdbClient` →
  `&impl TmdbSource` (or `&dyn`). The shared `Arc<RateLimiter>` moves into the
  real `TmdbClient` (it paces its own `movie_body`); the pool's
  `fetch_with_retry` **drops its `acquire()`** and just calls
  `client.movie(id)` (the same `TmdbError` variants still drive the existing
  retry/backoff/abort logic).
- *Decorator* — `CachingSource { inner: Arc<TmdbClient>, cache:
  Arc<dyn MovieCache>, mode: CacheMode }` impls `TmdbSource`:
  - **hit** → `parse_movie(&decompress(cache.get(id)?))` — no API call.
  - **miss + `readwrite`** → `inner.movie_body(id)` → `cache.put(id,
    compress(body))` → `parse_movie(&body)`. (Populates the cache; a
    `NotFound` is returned as-is.)
  - **miss + `readonly`** → `inner.movie_body(id)` → `parse_movie(&body)` —
    fetched from the API but **not** stored.
  - **miss + `airgapped`** → `Err(TmdbError::NotCached { id })` — a variant the
    pool treats like `NotFound`: no write, no retry, counted `not_cached`.
- *Modes* — `FILMFESTIO_TMDB_CACHE` = `off` (default) | `readwrite` |
  `readonly` | `airgapped`. Per-run
  override: `start-crawl { "cache": "…" }` takes precedence when present
  (mirrors the existing per-run `limit`). The auto-crawl (first startup) uses
  the env default.
- *Rate limiter* — “rate-limit the origin, not the cache.” The limiter lives
  in the real `TmdbClient` and fires **only on an actual HTTP fetch**
  (`movie_body`). **Cache hits never acquire a token** → unlimited (bounded
  only by `workers` concurrency) in **both `auto` and `only`**. In `auto` a
  **miss** goes through the real client → paced (38 rps). In `only` there are
  **no API calls** → nothing is paced (all reads are hits; a miss is
  `NotCached`). In `off` every fetch goes through the real client → paced
  (behavior unchanged; only the location of `acquire()` moves pool→client).
- *Progress / run recording* — a `not_cached` counter (distinct from
  `not_found`) in `CrawlProgress`, surfaced in the log line, `/api/status`,
  and the run `detail`. In `only` mode a miss → `not_cached` (no write, no
  retry, no API call).
- *Startup dependency* — in `auto`/`only` mode the daemon does a bounded
  wait-for-Valkey (`PING` retry, ~10 s) before an auto-crawl; if unreachable
  it logs `cache unreachable at <url>` and does **not** start the auto-crawl
  (no crash, no hang). The `run` make target can bring Valkey up first (or the
  operator runs `make cache-up`).

**Valkey sidecar (make targets)**

- `cache-up` — `docker run -d --name filmfestio-valkey -v filmfestio-tmdb-cache:/data -p 6379:6379 valkey/valkey:8 valkey-server --appendonly yes --appendfsync everysec --save "900 1" --maxmemory-policy noeviction`
- `cache-down` — `docker rm -f filmfestio-valkey`
- `cache-status` — container state + `redis-cli -h 127.0.0.1 -p 6379 ping` +
  `DBSIZE`
- `cache-wipe` — `redis-cli -h 127.0.0.1 -p 6379 flushdb` (empties keys; the
  `filmfestio-tmdb-cache` volume + AOF/RDB persist)
- `cache` — alias for `cache-status`
- The daemon reads `FILMFESTIO_TMDB_CACHE_URL` (default `redis://127.0.0.1:6379/0`).
  The `filmfestio-tmdb-cache` docker volume is data (treated like
  `filmfestio-data/` — not in git).

**Acceptance criteria**

- I7.1 Valkey round-trip: `put(id, body)` then `get(id)` returns the stored
  (compressed) bytes; `get` of an absent id → `None`; decompressing the stored
  Minotaur body and running `parse_movie` yields the same `MoviePayload` a
  fresh fetch produces. *(M2.15)*
- I7.2 `auto`: a miss fetches from the stub, stores the body, and returns the
  payload; a second `get` of the same id is served from Valkey with **zero**
  stub hits (asserted by counting stub requests). *(M2.15)*
- I7.3 `only`: a miss returns `NotCached` (no stub hit, no write, counted
  `not_cached`); a hit is served from Valkey. *(M2.15)*
- I7.4 Offline full crawl: a fully-warm cache + `only` mode ⇒ a crawl of N ids
  makes **0** TMDB stub hits, `upserts == N`, and is measured unpaced (no
  rate-limit delay). *(M2.16)*
- I7.5 Compression: a stored value's raw bytes differ from the (larger) body;
  decompress + `parse_movie` succeeds; the aggregate cached bytes for a sample
  set < the sum of the raw bodies. *(M2.15)*
- I7.6 Per-run toggle: `start-crawl { cache: "only" }` uses the cache;
  `{ cache: "off" }` ignores it; absent field → the `FILMFESTIO_TMDB_CACHE`
  default. *(M2.15)*
- I7.7 Make targets: `cache-up` → `redis-cli ping` == PONG; `cache-down` →
  container gone; `cache-status` reports; `cache-wipe` empties `DBSIZE`; then
  an `only` crawl against the warm volume is zero-API. *(M2.15, M2.16)*
- I7.8 Cache down: with Valkey stopped and mode `only`/`auto`, the daemon logs
  a clear “cache unreachable” and the auto-crawl does not start (bounded
  wait, no crash/hang). *(M2.15)*

---

## Definition of done (applies to every increment)

- `make check` (fmt check + clippy `-D warnings` + all tests) passes at
  each increment's merge; no `unwrap()`/`expect()` outside tests (except the
  established `Mutex::lock()` and closed-store `expect`, per I2/M1).
- Public items in the lib carry doc comments; new errors are `thiserror`
  types with a human-readable message (the ones users see in UI/logs).
- Every AC above has a corresponding automated test, or is explicitly a
  manual check recorded in the README with the exact commands.
- The increment's README section: how to run it, how to prove each AC.
- No dead code carried forward (each increment's surface is used by a later
  increment or by tests).
- The streaming invariant (M2.12) holds at every increment: no new full-
  corpus materialization; the only unbounded growth is the corpus itself,
  on disk.
