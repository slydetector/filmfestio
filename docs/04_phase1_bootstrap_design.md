# Phase 1 — Bootstrap Crawl (Rust Design, no code)

Goal: build a complete, local mirror of the TMDB movie corpus (details +
`release_dates`) in SQLite, seeded from the official dated ID exports,
re-runnable against any seed date, with upserts on re-seed and deletion of
movies that disappear from the seed.

*Superseded framing note: this phase now runs inside a single daemon
process — see `06_daemon_architecture.md`. The CLI in §9 is replaced by daemon
subsystems + operator API actions; the engine, schema, and resumability
design below are unchanged.*

Scope note: this is Phase 1 only (the one-off / forced full-or-incremental
crawl). Phase 2 (daily CDC via `/3/movie/changes`) is a separate component
that reuses the same store and writer, but is out of scope here.

## 1. Components & topology

```
┌────────────┐   ┌──────────────────────────────────────────────────────┐
│ seed       │   │  in-memory                                        │  │
│ downloader │──▶│  seed ids (sorted)                                  │  │
│ (reqwest)  │   └───────────────┬──────────────────────────────────────┘  │
└────────────┘                   ▼                                          │
                      ┌─────────────────────┐                               │
                      │ seed diff vs DB     │                               │
                      │ (present_in_seed)   │                               │
                      └──────────┬──────────┘                               │
                                 ▼                                          │
                      ┌─────────────────────┐        ┌───────────────────┐  │
                      │ job list            │──mpsc─▶│ N workers (16–32) │  │
                      │ (popularity desc)   │        │ reqwest + token   │  │
                      └─────────────────────┘        │ bucket (45 rps)   │  │
                                                     └─────────┬─────────┘  │
                                                               ▼            │
                                                     ┌───────────────────┐  │
                                                     │ single writer task│  │
                                                     │ Mutex<Connection> │  │
                                                     │ WAL, 1 tx/movie   │  │
                                                     └───────────────────┘  │
```

Five logical pieces:

1. **Seed downloader** — fetch + parse the dated export (section 3).
2. **Seeder** — load ids into the persistent `tmdb_seed_ids` workspace,
   update `present_in_seed`, delete vanished movies (section 4).
3. **Job planner** — decide which ids need fetching, order them (section 5).
4. **Crawl pool** — N async workers behind a shared token bucket (section 6).
5. **Writer** — one dedicated task owning the DB write path (section 7).

A `status` surface and `app_state` bookkeeping round it out (section 9).

## 2. Crates (all actively maintained, first-party or de-facto standard)

| Concern            | Crate            | Why |
| ------------------ | ---------------- | --- |
| Async runtime      | `tokio` (full features) | standard |
| HTTP client        | `reqwest` (rustls-tls, gzip) | streaming seed download + API; auto-decompresses the `.json.gz` |
| SQLite             | `sqlx` (sqlite, bundled; async) | async-native (no `spawn_blocking` around the DB); one pool serves the writer + reads; migrations built in. (Chosen over `rusqlite`+`r2d2` during M1 — the sync stack fit the writer but forced `spawn_blocking` everywhere else.) |
| Dates              | `jiff`           | seed-date arithmetic, ISO8601. (Switched from `chrono` during M1.I3: jiff 1.0 has a stable, non-churning API surface — no deprecated-alias churn. sqlx has no native jiff types, so dates are stored as ISO-8601 TEXT and converted at the boundary.) |
| Serde              | `serde`, `serde_json` | API responses, NDJSON seed lines |
| Rate limiting      | `governor` (or a ~30-line hand-rolled token bucket) | shared 45 rps bucket; hand-rolled is a fine fallback if the API churn bothers us |
| CLI                | `clap` (derive)  | subcommands + flags |
| Errors             | `thiserror`      | typed error chain |
| Logging            | `tracing`, `tracing-subscriber` | per-stage structured logs |
| Tests              | `tempfile`       | in-memory / temp SQLite fixtures |

Everything else is std. No ORM.

## 3. Seed acquisition (dated export)

**Source:** the official TMDB daily ID exports (verified 2026-11-15):

- `http://files.tmdb.org/p/exports/movie_ids_{MM}_{DD}_{YYYY}.json.gz`
  — all active **non-adult** movie ids, NDJSON lines
  `{"adult":false,"id":3924,"original_title":"…","popularity":1.09,"video":false}`
- **Adult content is not supported** (project decision, 2026-11-15): only
  the main file is used; the upstream `adult_movie_ids_…` export is never
  downloaded.
- No auth. Job runs ~07:00 UTC, files ready by ~08:00 UTC. **Old files are
  deleted** — TMDB keeps exports for 3 months (§13), so "download by
  date" works for roughly the last quarter.

**Behavior spec:**

1. The seed date is a parameter (`seed-date`, default: today, UTC) —
   supplied at startup by the state machine, or via the `force-seed`
   action (see §9).
2. Try the requested date first; on 403/404 (file not there yet, or already
   pruned), walk **backwards** up to a fixed constant
   `TMDB_MAX_SEED_LOOKBACK_DAYS = 85` (TMDB retains exports for 3 months — §13;
   deliberately *not* configurable) and use the newest date that returns
   200. Log which date was actually used.
3. Stream the gzip body line-by-line (no full-file materialization; the
   file is ~28 MB compressed → ~1.3M lines). Parse each line with serde;
   a malformed line is counted and skipped, not fatal.
4. Insert all ids into `tmdb_seed_ids` (defined in §7.2) — the **diff
   workspace**: one row per seed id, carrying the seed's `popularity`
   (used for job ordering, §5). It is a *persistent* table (not a TEMP
   table): loaded in one transaction (truncate + bulk insert), kept after
   the run so the table always reflects the last ingested seed (crash-
   safe — the next run re-loads idempotently — and inspectable by
   operators).
5. After ingest, record in `app_state` (single-row table, §7.2):
   `seed_date` (the date actually used), `seed_file` (URL),
   `seed_row_count`, `seed_ingested_at`.

Failure policy: seed download retries 3× with exponential backoff (5s/15s/
45s + jitter). If all dates fail, abort before touching the crawl (the DB
is left exactly as it was).

## 4. Seed diff: upsert preparation + deletion

Run in one transaction, in this order:

1. `DELETE FROM tmdb_seed_ids` leftovers from a prior partial run; re-insert the
   current seed ids (the table is the diff workspace).
2. `UPDATE tmdb_movies SET present_in_seed = 0` — full table, cheap, idempotent.
3. `UPDATE tmdb_movies SET present_in_seed = 1 WHERE id IN (SELECT id FROM tmdb_seed_ids)`.
4. **Deletions:** rows with `present_in_seed = 0` are ids that existed in
   our DB but vanished from the seed → deleted/merged on TMDB's side.
   - Default: `DELETE FROM tmdb_movies WHERE present_in_seed = 0` (cascades to
     `tmdb_releases` and `tmdb_fetch_failures` via `ON DELETE CASCADE`).
   - `--keep-deleted`: instead of deleting, leave them and let
     `present_in_seed = 0` mark them for the catalog to ignore.
   - Log the count and a sample of deleted ids (id + title) for the record.
5. Ids in `tmdb_seed_ids` but absent from `tmdb_movies` are simply "not yet fetched" —
   nothing to write now; the crawl creates their rows.

This step is idempotent and safe to re-run on every seed, so a forced
re-seed (new date, same DB) naturally upserts: the crawl (next section)
refreshes every fetched row it visits, and rows it never visits keep their
existing data.

## 5. Job planning

Build the fetch list as `tmdb_seed_ids LEFT JOIN tmdb_movies`:

- **First run** (empty DB): all seed ids.
- **Re-seed, default mode**: only ids with **no successful fetch** in the DB
  (`movies.id IS NULL OR fetch_status != 'ok'`). A forced re-seed therefore
  completes coverage without re-pulling the 1.2M existing rows.
- `--refetch-all`: every seed id (full mirror refresh, ~8 h).
- `--refetch-stale <days>`: ids whose `last_fetched_at` is older than the
  given age (e.g. a monthly 30-day rolling refresh — a poor-man's Phase 2).
- `--retry-failures`: include ids in `tmdb_fetch_failures` (already covered by
  `fetch_status != 'ok'`, but kept as an explicit mode for operator
  clarity).

Ordering: **new ids first, then popularity descending** — the highest-value
coverage lands early if the run is interrupted. Cap with `--limit N` for
trial runs; `--dry-run` prints the job count and exits.

## 6. Crawl pool

**Request shape (verified live):** one call per movie:

```
GET https://api.themoviedb.org/3/movie/{id}
    ?language=en-US
    &append_to_response=release_dates
Authorization: Bearer $TMDB_API_KEY
```

The response is the full detail object **plus** the `release_dates` object
(44 country blocks, ~94 premiere rows for Minotaur). No second endpoint
call is needed.

**Concurrency & rate limiting:**

- Worker count `--workers`, default 24 (populate-movies proves 32 works).
- **Shared token bucket**: capacity 50, refill **45 tokens/sec** (10% under
  TMDB's 50 rps limit), configured via `--rate` (default 45). All workers
  acquire one token before each request; the bucket — not the workers — is
  the pacing mechanism.
- Seed download does not count against the bucket (different host, one
  request).

**Per-request lifecycle:**

1. Acquire token → `GET`.
2. `200` → parse (serde): detail object + `release_dates`. Serialize the
   flattened rows (section 7) and push to the writer queue.
3. `404` → **not an error**: the id existed in the seed but the movie is
   gone (race with TMDB deletion). Upsert a tombstone row
   (`fetch_status='not_found'`, `details_json='{}'`, denormalized cols NULL).
   No retry.
4. `429` / `5xx` → exponential backoff per worker: 1s, 2s, 4s, 8s, 16s
   (capped, +25% jitter), up to `--retries` (default 5). A 429 also nudges
   the bucket's refill down temporarily (halve for 30s, restore) — cheap
   global pressure relief.
5. Exhausted retries → row upserted with `fetch_status='failed'`,
   `tmdb_fetch_failures(movie_id, last_error, attempts, updated_at)` entry;
   crawl continues. `--retry-failures` on a later run picks them up.
6. `401`/`403` → **fail fast, abort the run** (bad key); no point burning
   1.2M requests.
7. Network error / timeout (30s) → same backoff path as 5xx.

**Backpressure:** the worker→writer mpsc queue is bounded (e.g. 1000
items). If the writer stalls, workers block on `send()` — no unbounded
memory growth. Parsed responses are at most a few hundred KB (pathological
release lists), so the queue holds well under ~100 MB worst case.

**Parsing rules:**

- `release_date` ISO timestamp → `YYYY-MM-DD` (drop the time component).
- `certification`/`note`/`tagline`/`homepage`/`overview` etc.: `NULL` →
  `''` at the boundary (SQLite PKs treat NULLs as distinct — see 7.2).
- `genres`/`production_companies`/`production_countries`/`spoken_languages`
  → comma-joined name lists (deterministic order: as returned).
- `details_json` = the full detail object, re-serialized compactly.
  the `store-raw` option additionally keeps the verbatim API response in
  `raw_response_json` (forensics; ~2× storage, off by default).
- Duplicate release rows inside one response are possible (TMDB data
  quality) — the `tmdb_releases` PK dedupes them on insert.

## 7. SQLite store

### 7.1 Connection & pragmas

- One **sqlx** async pool (sqlite bundled, no system sqlite dependency).
  The writer task owns the write path (`pool.begin()` per job); reads run
  on the same pool natively async. (M1 implementation — supersedes the
  original single-Connection + Mutex sketch below.)
- Pragmas on open: `journal_mode=WAL`, `synchronous=NORMAL`,
  `foreign_keys=ON`, `busy_timeout=5000`.
- DB file default `filmfest-data/filmfest.db` (`FILMFEST_DATA_DIR` to
  override). WAL creates
  `-wal`/`-shm` siblings — the data dir is ours, no surprises.

### 7.2 Schema

```sql
-- diff workspace: ids of the most recently ingested seed (see §3.4, §4)
CREATE TABLE tmdb_seed_ids (
  id          INTEGER PRIMARY KEY,      -- TMDB movie id
  popularity  REAL                      -- as in the seed file; job ordering
);

-- application state: exactly one row (id = 1), Postgres-portable
CREATE TABLE app_state (
  id                      INTEGER PRIMARY KEY CHECK (id = 1),
  schema_version          INTEGER NOT NULL DEFAULT 1,  -- migration gate
  -- last ingested seed (P1 §3)
  seed_date               TEXT,                         -- YYYY-MM-DD actually used
  seed_file               TEXT,                         -- exact URL
  seed_row_count          INTEGER,
  seed_ingested_at        TEXT,                         -- ISO8601 UTC
  -- crawl rollups (refreshed at crawl end)
  crawl_started_at        TEXT,
  crawl_finished_at       TEXT,
  movies_ok               INTEGER NOT NULL DEFAULT 0,
  movies_not_found        INTEGER NOT NULL DEFAULT 0,
  -- CDC (P2 §4, §7)
  cdc_cursor              TEXT,                         -- last fully-processed day
  cdc_last_run_at         TEXT,
  cdc_last_run_status     TEXT,                         -- 'ok' | 'failed' | 'aborted'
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
  movie_status         TEXT,                     -- 'Released', 'In Production', …
  release_date         TEXT,                     -- primary release, YYYY-MM-DD
  runtime              INTEGER,                  -- minutes
  video                INTEGER NOT NULL DEFAULT 0,
  imdb_id              TEXT,
  vote_average         REAL,
  vote_count           INTEGER,
  popularity           REAL,
  overview             TEXT,
  tagline              TEXT,
  genres               TEXT,                     -- comma-joined
  production_companies TEXT,                     -- comma-joined
  production_countries TEXT,                     -- comma-joined
  spoken_languages     TEXT,                     -- comma-joined
  budget               INTEGER,
  revenue              INTEGER,
  homepage             TEXT,
  poster_path          TEXT,
  backdrop_path        TEXT,
  details_json         TEXT NOT NULL,            -- full detail object ({} for tombstones)
  present_in_seed      INTEGER NOT NULL DEFAULT 0,
  fetch_status         TEXT NOT NULL,            -- 'ok' | 'not_found' | 'failed'
  fetch_attempts       INTEGER NOT NULL DEFAULT 0,
  last_fetched_at      TEXT                       -- ISO8601 UTC
);
CREATE INDEX idx_tmdb_movies_present ON tmdb_movies(present_in_seed);
CREATE INDEX idx_tmdb_movies_fetched ON tmdb_movies(last_fetched_at);

CREATE TABLE tmdb_releases (
  movie_id      INTEGER NOT NULL REFERENCES tmdb_movies(id) ON DELETE CASCADE,
  country       TEXT NOT NULL,                    -- ISO 3166-1 (2 chars)
  release_date  TEXT NOT NULL,                    -- YYYY-MM-DD
  type          INTEGER NOT NULL,                 -- 1 premiere, 2 theatrical, 3 digital, 4 physical, 5 tv
  certification TEXT NOT NULL DEFAULT '',         -- '' normalized
  note          TEXT NOT NULL DEFAULT '',         -- '' normalized — festival name lives here for type=1
  PRIMARY KEY (movie_id, release_date, country, type, certification, note)
);
-- partial index for the catalog's core query: festival premieres by date
CREATE INDEX idx_tmdb_releases_premiere ON tmdb_releases(release_date, type) WHERE type = 1;

CREATE TABLE tmdb_fetch_failures (
  movie_id   INTEGER NOT NULL PRIMARY KEY REFERENCES tmdb_movies(id) ON DELETE CASCADE,
  last_error TEXT NOT NULL,
  attempts   INTEGER NOT NULL,
  updated_at TEXT NOT NULL                         -- ISO8601 UTC
);
```

Design notes:

- **Denormalized columns + `details_json`**: the flat columns serve fast
  filtering/sorting (year ranges, runtime for feature/short split, vote
  thresholds) without JSON scanning. No `adult` column: the corpus is
  non-adult by construction (project decision), and the `adult` field stays
  inside `details_json` where it is always `false`. `details_json` is the
  lossless payload so no schema migration is ever needed when we later want
  another field. `tmdb_releases` is fully normalized because it *is* the query
  target (festival, year, type).
- **Feature/short is not stored** — it's policy (`runtime` threshold),
  computed by the catalog at query time; storing it would fossilize a
  debatable boundary.
- **UPSERT per movie, own transaction** (durability + resumability):

  1. `INSERT INTO tmdb_movies (…) VALUES (…) ON CONFLICT(id) DO UPDATE SET …`
     (all denormalized cols, `details_json`, `fetch_status`,
     `fetch_attempts`, `last_fetched_at`, `present_in_seed=1`).
  2. `DELETE FROM tmdb_releases WHERE movie_id = ?` then batch
     `INSERT OR IGNORE INTO tmdb_releases …` — delete-then-insert is the
     simplest correct upsert for the child table and handles both added
     and *removed* festival rows between fetches.
  3. For `ok`: delete any `tmdb_fetch_failures` row. For `failed`: upsert it.
  4. COMMIT.

  One transaction per movie (1–2 KB of writes) keeps crash recovery at
  movie granularity and the WAL small. At 45 movies/sec a single writer is
  nowhere near a bottleneck (SQLite does tens of thousands of tiny
  committed writes/sec on SSD).
- **Deletions cascade**: `ON DELETE CASCADE` on `releases.movie_id` and
  `tmdb_fetch_failures.movie_id` means the section-4 `DELETE FROM tmdb_movies`
  cleans everything in one statement.
- **Tombstones** (`fetch_status='not_found'`) keep the id present so a
  later seed re-addition is a normal upsert; the catalog ignores them.

### 7.3 The catalog query this schema is built for

```sql
SELECT m.id, m.title, m.original_title, m.runtime,
       r.note AS festival, r.release_date, r.country
FROM   tmdb_releases r
JOIN   tmdb_movies   m ON m.id = r.movie_id
WHERE  r.type = 1
  AND  r.note LIKE '%Cannes%'
  AND  r.release_date BETWEEN '2026-01-01' AND '2026-12-31'
  AND  m.fetch_status = 'ok';
```

## 8. Writer task

- One `tokio` task; owns the `Mutex<Connection>`; consumes the bounded
  writer queue.
- Each item = one movie's pre-serialized write payload (flat columns +
  compacted `details_json` + the `tmdb_releases` rows as a struct list). All
  parsing happens in workers; the writer does only SQLite work, inside
  `spawn_blocking` to avoid blocking the runtime.
- Emits progress every 1,000 commits: `done/total, rate, ETA, failures`.
- On SIGINT: workers stop pulling new jobs → in-flight requests finish →
  writer drains the queue → clean exit. Because every movie commits
  independently, the run is **resumable exactly** — restart, re-plan jobs,
  and only unfetched ids remain. No checkpoint file needed; the DB *is*
  the checkpoint.

## 9. Operations surface (was: CLI & configuration)

*Updated for the daemon architecture (`06_daemon_architecture.md`).* The
operations are the same; their surface is now:

- **Automatic**: the daemon's state machine enters BOOTSTRAP on first
  startup (empty DB) and runs seed → diff → full crawl to completion.
- **Manual**: `POST /api/actions/start-bootstrap`, `force-seed` (seed-date
  as parameter), `refetch-stale` (days),
  `retry-failures`, `pause`/`resume`; `--dry-run`/`--limit` survive as
  action parameters for trial runs.
- **Observability**: `GET /api/status` + `GET /api/runs` (the old `status`
  payload plus per-run history) and the UI dashboard. A read-only
  `filmfest-cli` may ship in the image for terminal operators.

Config (same semantics): `TMDB_API_KEY` env var (required, validated up
front with one `GET /3/configuration` call; never persisted), data dir
`./data` (`FILMFEST_DATA_DIR`), rate/workers/retries per the daemon config
table. Failure semantics replace the old exit-code contract: seed
acquisition failure aborts before the crawl; mid-crawl failures are
recorded in `tmdb_fetch_failures` and the run row in `tmdb_runs` (UI + `runs.detail`
carry the outcome).

## 10. Durability, resumability, failure summary

| Failure | Handling |
| --- | --- |
| Process killed mid-crawl | Restart; job planner re-derives the remaining work from the DB |
| 429/5xx transient | Per-worker exponential backoff + bucket throttle; dead-letters after N |
| 404 (movie gone) | Tombstone row, no retry |
| 401/403 (bad key) | Abort immediately |
| Seed file missing (date) | Backtrack up to 85 days (fixed); else abort before crawl |
| Malformed seed line | Skip + count; not fatal |
| Disk full / SQLite error mid-write | Roll back that movie's tx; counted as failure; retried next run |
| Stale `last_fetched_at` data | `--refetch-stale N` rolling refresh |

## 11. Estimates (sizing the expectation)

- Seed: 1.276M ids (2026-11-15), 28 MB compressed, ingest < 1 min.
- Crawl: 1.28M requests @ 45 rps ≈ **7–8 hours** one-off (first run).
  Re-seeds: only delta ids (hundreds–thousands) → minutes.
- API volume: 1 request/movie (append_to_response), no credits needed.
- Storage: ~1.5–3 KB/movie for denormalized + `details_json` + tmdb_releases
  ≈ **4–8 GB** for the full corpus (more with `store-raw`); WAL + index
  overhead ~10–15%.

## 12. Open decisions (deliberately deferred)

1. **`video: true` ids** — fetched and kept by default (flag stored); the
   catalog can filter them.
2. **Migration strategy** — `schema_version` column in `app_state` + a
   migrations table later; with one writer and a young schema, hand-rolled
   ALTERs are fine for now.
3. **Phase 2 integration** — the CDC poller will share the writer queue,
   the token bucket, and the upsert path; the job planner just gains a
   "changed ids" source. Nothing in this design needs to change for that.

## 13. Verified facts this design rests on (2026-11-15, session key)

- Dated exports: `movie_ids_11_15_2026.json.gz` downloaded (28 MB, 1,275,981
  lines, NDJSON with adult/video/popularity). Retention: 3 months per
  docs; measured 2026-11-15 — 2026-07-20 → 200, 2026-07-15 → 403.
- `append_to_response=release_dates` works; Minotaur (848700) returned 44
  country blocks / 94 premiere rows in one call.
- TMDB limit ~50 rps (docs "rate limiting"); populate-movies runs 32-way
  concurrency comfortably (~655k movies/~1 h).
- Release row shape: `{iso_3166_1 (country level), release_date (ISO ts),
  type (1–5), certification, note}`; type 1 = premiere, note = festival
  name(s).
