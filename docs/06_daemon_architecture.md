# Daemon Architecture — Single-Process Film Fest Mirror + Web UI + AIOStreams Addon

Supersedes the CLI framing of `04_phase1_bootstrap_design.md` §9 and
`05_phase2_cdc_design.md` §8. Everything below is one Rust binary, one process,
one HTTP listener. The Phase 1/2 docs remain the specs for the *engines*;
this doc is how they live inside the daemon.

## 1. What the daemon is

A long-running service (`filmfestio`) that:

1. **Builds** the TMDB mirror (Phase 1 bootstrap, one-off, ~8 h first run).
2. **Keeps it current** (Phase 2 CDC, daily at 08:30 UTC, built-in scheduler).
3. **Exposes a web UI** to observe and steer all of the above.
4. **Serves as the AIOStreams addon** — festival catalogs + metadata straight
   out of the local SQLite, on the same port.

One port (default **7000**, the AIOStreams convention) serves three route
groups: the addon JSON routes, the UI, and the operator API. No separate
scheduler daemon, no cron, no second service.

## 2. Process model

Single `tokio` multi-thread runtime. Long-lived tasks:

```
filmfestio
├── web server          axum, all routes (addon + / + /api), static UI embedded
│
├── scheduler           the brain: state machine, triggers runs
│     └── owns: next-run deadlines, mode (bootstrap/cdc/repair/paused)
│
├── pipeline (spawned per run by scheduler)
│     ├── seed downloader (P1 §3)          ─┐
│     ├── seed diff + deletions (P1 §4)     │ shared per run:
│     ├── job planner (P1 §5 / P2 §4)      │  - reqwest client
│     ├── N fetch workers (16–32 / 8)      │  - token bucket (45 / 10 rps)
│     └── bounded mpsc job + write queues  ─┘
│
├── writer              single task, async sqlx jobs (pool.begin()),
│                       WAL (P1 §7 — unchanged; the *only* write path)
│
├── pool                one async sqlx Pool (sqlite, WAL); the writer pins
│                       one connection for life, axum handlers read on the
│                       rest (native async — no spawn_blocking)
│
└── log sink            tracing → stdout (human-readable) + ring buffer
                        (last ~1k)
                        lines) exposed at /api/log
```

Rules that make this safe:

- **One writer, always.** Every mutation (bootstrap, CDC, deletions, dead
  letters) goes through the writer task's queue. HTTP handlers never write.
- **Reads are safe in WAL.** UI/API queries run on the shared sqlx pool
  (native async); they see a consistent snapshot even mid-crawl. The addon
  therefore keeps serving fresh data *while* the bootstrap runs.
- **No in-memory cache of corpus data.** SQLite is the only source of truth;
  the process is stateless beyond the DB. Restart = re-derive everything
  from `app_state` (P1 §10 resumability, unchanged).
- **Process lock**: `flock` on `data/filmfestio.db.lock` held for the daemon's
  whole life — now protecting against *external* tools (sqlite3 CLI, a
  future ops CLI), since intra-process contention is gone.
- **Graceful shutdown**: SIGTERM/SIGINT → scheduler stops triggering →
  pipeline workers stop pulling → in-flight requests finish → writer drains
  → WAL checkpoint → exit 0. Mid-bootstrap shutdown is a non-event (DB is
  the checkpoint).

## 3. State machine (scheduler)

```
                 startup
                    │
          no cdc_processed_through in app_state? ──yes──▶ BOOTSTRAP ──(P1 done)──▶ STEADY
                    │no                                    │
                    ▼                                      ▼
                 STEADY ◀──────────────(cursor > 14 d stale at run time)────────── REPAIR
                    │        ▲  (P2 §4 gap repair: 14 d changes + refetch-stale)
                    │        │
              daily 08:30 UTC (catch-up loop covers missed days)
                    │
               PAUSED ◀──user action "pause"──▶ resume──▶ STEADY
```

- **BOOTSTRAP**: run the Phase 1 pipeline (seed → diff → full crawl) until
  every seed id has a terminal state. Then set `cdc_processed_through` = seed date
  (P2 §4) and move to STEADY. If interrupted, restart re-enters BOOTSTRAP
  and resumes from the DB.
- **STEADY**: scheduler fires the Phase 2 pipeline daily at
  `schedule.time` (default `08:30` UTC — after the export job and with a
  few hours of change accumulation). The pipeline's per-day window loop
  (P2 §4) *is* the catch-up: missed days are processed sequentially at the
  next fire. No separate cron semantics needed.
- **REPAIR**: entered automatically when a scheduled fire finds the cursor
  > 14 days stale (endpoint reach limit) — P2 §4 repair sequence.
- **PAUSED**: user action; scheduler idles, all other subsystems (UI, addon)
  keep serving.

Transitions are logged to the `tmdb_runs` table and shown live in the UI.

## 4. Web UI

No build pipeline: one embedded HTML page (`include_str!`) + vanilla JS
polling; all data from `/api`. Dark, minimal ops dashboard.

Sections (all from one `/api/status` poll every ~5 s, plus per-section
endpoints for detail views):

1. **State** — current mode (BOOTSTRAP/STEADY/REPAIR/PAUSED), active run
   type, start time, progress bar for the active pipeline
   (done/total, rate, ETA — from the writer's progress counter), last
   transition.
2. **Seed** — last seed date/file/row count/ingested at, `present_in_seed=0`
   count (should be 0 after a run). (Adult content is out of scope by
   project decision — the main non-adult export is the only seed.)
3. **CDC** — cursor date, days of lag, last-run summary (ids, upserts,
   deletions, failures, duration), last 10 runs table.
4. **Corpus** — movie counts by `fetch_status`, failures count, DB file
   size, disk usage.
5. **Log tail** — last N lines from the ring buffer (tracing, structured).
6. **Actions** (operator):
   - `start-bootstrap` / `pause` / `resume`
   - `force-seed` (optionally with a date — re-runs P1 seed+diff+crawl)
   - `force-cdc` (run the P2 pipeline now)
   - `retry-failures`
   - `refetch-stale` (days) — the P1 hammer, on demand
7. **Movie inspector** (handy for data validation): search by title/id →
   flat fields + its `tmdb_releases` rows (the Minotaur-style premiere table).

`/api` surface:

| Endpoint | Notes |
| --- | --- |
| `GET /api/status` | the dashboard payload, one call |
| `GET /api/runs?limit=` | `tmdb_runs` table |
| `GET /api/failures?limit=` | `tmdb_fetch_failures` ⋈ `tmdb_movies` |
| `GET /api/movies?q=&id=&limit=` | search/inspect |
| `GET /api/movies/{id}/releases` | release rows for one movie |
| `GET /api/log?lines=` | ring buffer tail |
| `POST /api/actions/{name}` | the 7 actions above; single operator, `Authorization: Bearer $FILMFESTIO_API_TOKEN` required only if the token is set |

## 5. AIOStreams addon surface (same port)

Protocol facts from `00_aiostreams_addon_architecture.md`: GET of `.json`
routes, AIOStreams fetches server-side (localhost/same-Docker-network OK),
7 s default timeout, CORS `*`, empty lists for "nothing", 404 for unknown
meta, `released` must be a date-time with zone.

**Id scheme:** `tmdb:{id}` (manifest `idPrefixes: ["tmdb:"]`). The `meta`
response also carries `ids: { imdb, tmdb }` (AIOStreams metadata extension)
so clients can cross-resolve.

**Manifest** (served at `/manifest.json`, no per-user config segment — all
config is server-side; this keeps the install URL stable and credential-free):

```json
{
  "id": "filmfestio",
  "version": "0.1.0",
  "name": "Film Festivals",
  "description": "Festival programs and metadata from a locally maintained TMDB mirror.",
  "types": ["movie"],
  "idPrefixes": ["tmdb:"],
  "resources": ["catalog", "meta"],
  "catalogs": [
    {
      "type": "movie", "id": "festivals", "name": "Festival Programs",
      "extra": [
        { "name": "festival", "isRequired": true },
        { "name": "year" },
        { "name": "ftype" },
        { "name": "skip" }
      ]
    },
    {
      "type": "movie", "id": "recent-premieres", "name": "Recent Premieres",
      "extra": [{ "name": "skip" }]
    }
  ],
  "behaviorHints": { "configurable": false }
}
```

Catalog semantics (SQL over the P1 schema — the partial premiere index
exists exactly for this):

- **`festivals`** — `extra.festival` is a free-text festival name; the
  daemon resolves it to stored note patterns via a config-driven
  name-variant table (`Cannes` → `Cannes Film Festival`, …; unmatched →
  case-insensitive `note LIKE`), optional `year` (bounds the premiere
  date), `ftype` = `feature|short` (runtime threshold, P1 §7.2 — policy at
  query time, never stored), `skip` honored. Rows: premiere (`type=1`)
  matches only → `{ "metas": [CatalogEntry…] }`.
- **`recent-premieres`** — all `type=1` rows in a trailing window (config,
  default 90 days), sorted by premiere date desc, paginated by `skip`.
  Pure discovery surface; no extra required.

Both answers embed catalog-entry metadata (AIOStreams extension fields):
`poster`/`background` (TMDB image CDN URLs from stored paths), `originalTitle`,
`tagline`, `description`, `released` (from the premiere date as
`…T00:00:00Z`), `genres`→`tags`, `ids`, `ratings` (vote_average/count),
`runtime` in ms — so the library view is rich without opening each title.

- **`meta`** — `/meta/movie/tmdb:{id}.json` → full `Meta` from `tmdb_movies` +
  `details_json`: name, originalTitle, description, released (date-time
  with Z — protocol-mandated), runtime ms, genres, countries, ids, ratings,
  tagline, poster/background. Cast/crew: **lazy** — one
  `GET /3/movie/{id}?append_to_response=credits` call, cached in a
  `meta_cache` table (TTL 7 days); worst case ≈ 200 ms, comfortably inside
  the 7 s budget. Unknown id → 404 (client falls through to next addon).
- **`stream`/`subtitles`**: not declared in v1 (we are a metadata addon).
- **Caching/CORS**: `Access-Control-Allow-Origin: *` on all addon routes;
  `Cache-Control: max-age=300` on catalogs, `max-age=86400` on meta.
  "Nothing found" → `{ "metas": [] }` / `{ "streams": [] }`, never an error
  (errors would mark the addon *failed* in AIOStreams).
- **Latency budget**: catalog = one indexed SQLite query (ms); meta = one
  row + optional cached credits. The addon is fully functional *during*
  bootstrap (WAL readers).

## 6. Configuration

Env vars only (no config file for now — CLI flags override env, env
overrides built-in defaults; a TOML file can be reintroduced later
without changing that order). No per-user config
segment in URLs (unlike the SDK's pattern) — a single operator configures
the service, not each client.

| Setting | Default | Meaning |
| --- | --- | --- |
| `TMDB_API_KEY` | — (required) | v3 API key (Bearer) |
| `FILMFESTIO_DATA_DIR` | `filmfestio-data/` | DB + lock + export cache |
| `FILMFESTIO_PORT` / `FILMFESTIO_HOST` | `7000` / `0.0.0.0` | single listener |
| `FILMFESTIO_TMDB_RPS_LIMIT` | `38` | bootstrap rps (bucket) |
| `FILMFESTIO_TMDB_WORKERS` | `24` | fetch workers (shared by the CDC) |
| `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` | `30m` | post-midnight UTC delay for the always-on daily CDC fire |
| `FILMFESTIO_API_TOKEN` | — (optional) | gates `POST /api/actions` |
| `FILMFESTIO_FESTIVALS` | built-in | name-variant table path/inline for the `festivals` catalog |
| `RUST_LOG` | `debug` | the **only** logging variable — tracing level (set `info` to quiet it). There is no `FILMFESTIO_LOG_LEVEL`; logging config lives entirely in `RUST_LOG` |

Logging is configured exclusively through `RUST_LOG` (standard
`tracing`/`tracing-subscriber` convention). No project-specific log-level
variable exists, by design — one variable, one convention, no duplication.

## 7. Deployment

Single container (or bare binary); one exposed port.

```yaml
services:
  filmfestio:
    build: .            # rust:slim multi-stage, binary filmfestio
    init: true
    restart: unless-stopped
    ports: ["7000:7000"]
    volumes: ["filmfestio-data:/data"]
    environment:
      TMDB_API_KEY: ${TMDB_API_KEY}
      FILMFESTIO_DATA_DIR: /data
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://localhost:7000/healthz"]
```

- AIOStreams on the same Docker network: add `http://filmfestio:7000/manifest.json`.
  Browser-based Stremio needs the addon on HTTPS (reverse proxy / cloudflared)
  — the daemon doesn't do TLS itself; a terminating proxy is the unit of
  deployment.
- `/healthz`: 200 with `{ "state": …, "processed_through": …, "db": "ok" }` — the
  container healthcheck and the ops smoke test.
- The daemon is the *only* process that writes the DB; the container image
  can ship a read-only `filmfestio-cli` (status/failures/dump) for operators
  who like terminals, reading via the same read-only path (and refusing if
  the daemon holds the lock in write mode… it holds flock — CLI opens
  read-only and proceeds; SQLite allows concurrent RO + WAL reader).

## 8. Crates added by the daemon (on top of P1/P2 set)

| Concern | Crate |
| --- | --- |
| HTTP server | `axum` (+ `tokio` — already present) |
| Scheduling | `tokio::time` deadlines (no extra crate) |
| File lock | `flock` |
| Embedded UI | `include_str!` (no crate) |
| Health | axum route (no crate) |

Unchanged from P1: reqwest, sqlx (sqlite, bundled; async — replaces
rusqlite + r2d2), jiff, serde, thiserror, tracing(+subscriber), governor,
clap (thin: `--port`, `--host` overrides only; logging via `RUST_LOG`;
`--once` deferred).

**Version rule:** none of the above carries a version in the design on
purpose. At implementation time, every dependency is added via `cargo add`
(live crates.io resolution, latest stable) — never from memory; crate
names/status are re-verified on crates.io if anything looks off.

## 9. Schema delta vs the phase docs

- `cdc_log` (P2 §7) is **generalized into `tmdb_runs`** — one table for every
  pipeline execution:

  ```sql
  CREATE TABLE tmdb_runs (
    id           INTEGER PRIMARY KEY,          -- autoincrement
    kind         TEXT NOT NULL,                -- 'bootstrap' | 'cdc' | 'repair' | 'seed'
    started_at   TEXT NOT NULL,
    finished_at  TEXT,
    window_start TEXT,                          -- cdc/repair: first day
    window_end   TEXT,                          -- cdc/repair: last day
    pages        INTEGER NOT NULL DEFAULT 0,
    ids          INTEGER NOT NULL DEFAULT 0,
    upserts      INTEGER NOT NULL DEFAULT 0,
    deletions    INTEGER NOT NULL DEFAULT 0,
    deleted_ids  TEXT,                          -- JSON array, capped 100
    not_found    INTEGER NOT NULL DEFAULT 0,
    failures     INTEGER NOT NULL DEFAULT 0,
    duration_ms  INTEGER,
    detail       TEXT                           -- kind-specific JSON: seed file,
                                                -- seed row count, gap days, mode…
  );
  ```

- New `meta_cache` table for lazy meta enrichment (credits etc.):
  `(id INTEGER PRIMARY KEY, kind TEXT, payload TEXT, fetched_at TEXT, ttl TEXT)`.
- `tmdb_seed_ids` (diff workspace, P1 §7.2), `tmdb_movies`, `tmdb_releases`,
  `tmdb_fetch_failures` — unchanged from P1 §7.2.
- `meta` kv table (P1/P2 drafts) is **replaced by the `app_state`
  single-row table** (DDL in P1 §7.2): explicit typed columns, `CHECK
  (id = 1)`, Postgres-portable. All former `meta` keys map 1:1 to
  `seed_*`/`cdc_*`/crawl columns; the daemon adds `daemon_started_at` and
  `last_mode_change_at`.

## 10. Operational notes

- **During bootstrap**, the addon/UI serve from a growing DB — festival
  queries simply return whatever is mirrored so far (popularity-desc job
  order means recent, notable films land early).
- **First-ever startup** with an empty DB: state machine enters BOOTSTRAP
  immediately; UI shows progress from second zero; addon answers
  (empty/partial) without blocking.
- **Clock**: all scheduling in UTC; the 08:30 fire tolerates ±minutes of
  container start drift (catch-up loop covers it).
- **API politeness**: one shared reqwest client, bucket per mode
  (bootstrap 45 rps / CDC 10 rps — the bucket is reconfigured per run, not
  per request site).
- **Backups**: `sqlite3 file .backup` (or `VACUUM INTO`) — WAL-safe;
  recommended cron on the host, not the daemon's job.

## 11. Delta summary (what changed vs the phase docs)

| P1/P2 doc | In the daemon |
| --- | --- |
| `filmfestio-crawl seed/crawl/status` CLI | subsystems + `POST /api/actions/*` (+ optional read-only `filmfestio-cli`) |
| external cron for CDC | built-in scheduler, `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` |
| `cdc_log` table | `tmdb_runs` table (kind = bootstrap/cdc/repair/seed) |
| flock between our own commands | flock held by the daemon for its life (external-tool protection) |
| 401 "abort the run" | abort + mode stays, scheduler retries next fire, UI shows the failure |
| two phases as separate lifecycles | one state machine: BOOTSTRAP → STEADY (→ REPAIR), PAUSED |
