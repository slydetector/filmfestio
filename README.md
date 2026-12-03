# filmfestio — AIOStreams film-festival catalog

Self-hosted daemon (`filmfestio`) that mirrors the TMDB movie seed, maintains
a SQLite corpus, and serves an AIOStreams addon manifest + web dashboard.

Docs live in `docs/` (see `07_plan.md` for the milestone index).

## Build & run

```sh
make check                                  # fmt + clippy -D warnings + all tests
TMDB_API_KEY=<key> make run                 # daemon on :7000, data in filmfestio-data/
make resetdb                                # delete filmfestio.db; next run re-seeds
```

Env vars: `TMDB_API_KEY` (required), `FILMFESTIO_PORT` (7000), `FILMFESTIO_HOST`
(0.0.0.0), `FILMFESTIO_DATA_DIR` (filmfestio-data/). CLI: `filmfestio serve
[--port N] [--host H]`. Logging level via `RUST_LOG`
(default `filmfestio=debug`).

### Docker

```sh
make docker-build                                  # build filmfestio:local
TMDB_API_KEY=<key> make docker-run                 # run on :7000, data in filmfestio-data/
make docker-publish IMG=ghcr.io/<you>/filmfestio    # multi-arch push (<sha> + latest)
```

`debian:bookworm-slim` + the `filmfestio` binary (UI assets are embedded in it).
Runs as **root by default** — override with `docker run -u <uid>:<gid>` and make
the `/data` volume writable by that UID. Data lives in `/data`
(`FILMFESTIO_DATA_DIR`); mount a named volume or bind mount there.

## HTTP surface

| Route | Purpose |
| --- | --- |
| `GET /` | Embedded dashboard (zero external assets) |
| `GET /manifest.json` | AIOStreams addon manifest |
| `GET /healthz` | `{ state, db }` — 503 when the DB probe fails |
| `GET /api/status` | state, daemon start, seed, corpus counters, last 10 runs, seed progress, **live crawl block** |
| `GET /api/runs?limit=N` | `tmdb_runs` rows (newest first) |
| `GET /api/log?lines=N` | log ring tail (what the terminal shows) |
| `POST /api/actions/force-seed` | body `{ "date": "YYYY-MM-DD"? }` → 202; 400 bad date; 409 while seeding/paused |
| `POST /api/actions/start-crawl` | body `{ "limit": N? }` → 202; 409 while crawling/paused; `limit` caps items (overrides the env cap) |
| `POST /api/actions/pause` / `resume` | mode transition → 200 new state |

State machine: `steady` → (auto-seed on first startup / force-seed) →
`seeding` → `steady`; on an empty corpus the daemon then auto-crawls
(`steady` → `crawl` → `steady`). `pause`/`resume` gate new seed/crawl runs;
seeding and crawling are each single-flight (409 on a concurrent start).

## Verifying M1 — exact command per criterion

Criteria M1.1–M1.16 are defined in `docs/08_m1_increments.md`.

| # | Command / check |
| --- | --- |
| M1.1 | `make check && cargo build --release` |
| M1.2 | `TMDB_API_KEY=foo make run` → `curl localhost:7000/healthz` → `{"db":"ok","state":...}` |
| M1.3 | Start a second instance on the same `FILMFESTIO_DATA_DIR` → exit 3, message names `filmfestio.db.lock`; kill the first, restart → success |
| M1.4 | `kill -TERM <pid>` → exit 0 in < 5 s, log shows WAL checkpoint; restart re-opens without re-migration |
| M1.5 | Fresh `FILMFESTIO_DATA_DIR` → startup log `auto-seed starting` → `seed_date` + `tmdb_seed_ids` count match the streamed body (see `/api/status`) |
| M1.6 | `curl -X POST localhost:7000/api/actions/force-seed -H 'content-type: application/json' -d '{"date":"2026-11-15"}'` → 202; `/api/runs` detail reports the *actually used* date |
| M1.7 | Force-seed the same date twice → second run `deletions: 0`, new `tmdb_runs` row |
| M1.8 | `cargo test --test seed_stream` (fixture: vanished id deleted with children) |
| M1.9 | `cargo test --test seed_stream` (malformed tolerance; failed stream keeps last good seed) |
| M1.10 | `cargo test --test seed_stream` (stub 500/500/200 → `detail.attempts: 3`) |
| M1.11 | `curl localhost:7000/api/status` (shape covered by `cargo test --test web_api`) |
| M1.12 | Open `http://localhost:7000/` with network disabled except localhost → dashboard renders; DevTools → Network shows zero external requests |
| M1.13 | `curl -X POST localhost:7000/api/actions/pause` → `/api/status` shows `paused` within one 5 s UI poll; `resume` → `steady` |
| M1.14 | `rg -n '\.unwrap\(\)|\.expect\(' src/` → only `Mutex::lock().unwrap()` (poison = bug) and the `writer_tx()` closed-store `expect`, both established in I2 |
| M1.15 | `cargo test` (unit + integration, stubbed HTTP, no network) |
| M1.16 | This section |

## Verifying M2 — exact command per criterion

Criteria M2.1–M2.14 are defined in `docs/09_m2_increments.md`. Crawl config
is env-driven: `FILMFESTIO_TMDB_RPS_LIMIT` (38), `_WORKERS` (24), `_RETRIES`
(5), `_PROGRESS_INTERVAL_SECS` (10; `0`=off), `_CRAWL_LIMIT` (unset=all). A
small live run: `FILMFESTIO_MAX_SEED_RECORDS=100 FILMFESTIO_TMDB_CRAWL_LIMIT=100
make run` (fresh data dir auto-seeds then auto-crawls).

| # | Command / check |
| --- | --- |
| M2.1 | `make check && cargo build --release` |
| M2.2 | `cargo test --test tmdb` (validate_key 200/401) + `cargo test --test web_api start_crawl_bad_key` (bad key → `status:'failed'` run row, no crawl, rollups unchanged) |
| M2.3 | `cargo test --test tmdb` (Minotaur 848700 fixture → flat columns + all `type=1` release rows; `NULL` note → `''`) |
| M2.4 | `cargo test --test crawl_pool` (429 `Retry-After` + no-header backoff) + live: a 10 000-id run at `RPS_LIMIT=38` logs steady `rate≈38/s` (±10%) |
| M2.5 | `cargo test --test planner` (first run = all ids; re-seed = unfetched only; popularity-desc; `limit`; `dry_run` count) |
| M2.6 | `cargo test --test writer` (new insert; existing update w/ `updated_at`/`updated_by`; `tmdb_releases` replace; 404/fail → no row) |
| M2.7 | `cargo test --test crawl_pool` (200→upsert; 404→no retry; 5xx→retry; 401→abort; exhausted→failed, continues; bounded-queue backpressure) |
| M2.8 | `cargo test --test web_api start_crawl_records_run_row` + live: `/api/runs` shows `kind:'crawl'` with ids/upserts/not_found/failures; `/api/status` `corpus.movies_ok` updated |
| M2.9 | Fresh `FILMFESTIO_DATA_DIR` → startup log `auto-seed` → `corpus empty — auto-crawl`; mid-run `curl localhost:7000/api/status` → `state:'crawl'` + `crawl {done,total,rate,eta,...}`; dashboard **Crawl** panel live |
| M2.10 | Mid-crawl `kill -TERM <pid>`, restart → planner re-derives only unfetched ids (no re-fetch); `corpus.unfetched` keeps shrinking across restarts until 0 |
| M2.11 | `cargo test --test web_api` (status shape) + live `curl …/api/status` during a crawl (state + progress) |
| M2.12 | No full-corpus buffer: the pool streams `ids` via `buffer_unordered(workers)` + one bounded writer queue (64) + `workers` in-flight responses; a 10 000-id run stays flat in RSS (`/proc/<pid>/status` VmRSS) |
| M2.13 | `cargo test --test crawl_pool progress_line_format` + live: a short-interval run logs `crawl in progress: done/total (pct) rate/s eta/s ok=… not_found=… failed=… rate_limited=…` each tick + a final `crawl complete … duration="…"` |
| M2.14 | This section — every row re-verified end-to-end against live TMDB (10 000-record crawls at 38/100/200/500 rps: 100% ok, 0 not_found, 0 failed) |

## Verifying M4 — exact command per criterion

Criteria M4.1–M4.10 are defined in `docs/11_m4_increments.md`. The catalog
surface is per-user: the **built-in four** festival shelves (always present)
plus a user's own shelves (each a release-`note` search term), stored
server-side and keyed by a short token (`/{token}/manifest.json`). The
`/configure` page is where a user tries a term, sees the live preview, and
names it into a shelf.

| # | Command / check |
| --- | --- |
| M4.1 | `make check` |
| M4.2 | `cargo test --test catalog` (the four-catalog manifest, `genre` = the distinct premiere years, `search` + `skip`; the token-prefixed manifest adds the user's shelves on top of the built-in four) |
| M4.3 | `cargo test --test catalog` (the catalog route per festival id; unknown id → 404; a user-shelf catalog → its search term; unknown shelf id → 404) |
| M4.4 | `cargo test --test catalog` (year slicing, from the matched release row not the film's general `release_date`) |
| M4.5 | `cargo test --test catalog` (genre slicing; year + genre combine into one query) |
| M4.6 | `cargo test --test catalog` (`skip` offset; `year DESC, title` ordering; the page bound) |
| M4.7 | `cargo test --test catalog` (the meta shape: `tmdb:{id}`, `name`, `poster`, `releaseInfo`, `genres`; deduped by movie id) |
| M4.8 | **Manual**: install `http://<host>:<port>/manifest.json` in AIOStreams → the four shelves render; pick a year/genre → the grid filters; a film's `tmdb:{id}` resolves to the TMDB addon's detail page. **Per-user**: open `/configure`, try a term (e.g. `venice film festival`), see the preview, name it ("Venice"), Add, Save → copy the returned install URL into AIOStreams → the new shelf appears and filters correctly; the built-in four are still there. Edit later via `/{token}/configure` → the same install URL reflects the change (no re-copy). |
| M4.9 | `make check` (the existing daemon surface + its tests are unchanged and pass) |
| M4.10 | `cargo test --test catalog` (shorts excluded by default: `runtime < 60` omitted, `runtime >= 60` / NULL kept) |
