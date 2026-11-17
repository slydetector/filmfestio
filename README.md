# filmfest — AIOStreams film-festival catalog

Self-hosted daemon (`filmfestd`) that mirrors the TMDB movie seed, maintains
a SQLite corpus, and serves an AIOStreams addon manifest + web dashboard.

Docs live in `docs/` (see `07_plan.md` for the milestone index).

## Build & run

```sh
make check                                  # fmt + clippy -D warnings + all tests
TMDB_API_KEY=<key> make run                 # daemon on :7000, data in filmfest-data/
make resetdb                                # delete filmfest.db; next run re-seeds
```

Env vars: `TMDB_API_KEY` (required), `FILMFEST_PORT` (7000), `FILMFEST_HOST`
(0.0.0.0), `FILMFEST_DATA_DIR` (filmfest-data/). CLI: `filmfestd serve
[--port N] [--host H]`. Logging level via `RUST_LOG`
(default `filmfest=debug`).

## HTTP surface (M1)

| Route | Purpose |
| --- | --- |
| `GET /` | Embedded dashboard (zero external assets) |
| `GET /manifest.json` | AIOStreams addon manifest |
| `GET /healthz` | `{ state, db }` — 503 when the DB probe fails |
| `GET /api/status` | state, daemon start, seed, corpus counters, last 10 runs, progress |
| `GET /api/runs?limit=N` | `tmdb_runs` rows (newest first) |
| `GET /api/log?lines=N` | log ring tail (what the terminal shows) |
| `POST /api/actions/force-seed` | body `{ "date": "YYYY-MM-DD"? }` → 202; 400 bad date; 409 while seeding/paused |
| `POST /api/actions/pause` / `resume` | mode transition → 200 new state |

State machine: `steady` → (auto-seed on first startup / force-seed) →
`seeding` → `steady`; `pause`/`resume` gate new seed runs (single-flight:
one ingest at a time).

## Verifying M1 — exact command per criterion

Criteria M1.1–M1.16 are defined in `docs/08_m1_increments.md`.

| # | Command / check |
| --- | --- |
| M1.1 | `make check && cargo build --release` |
| M1.2 | `TMDB_API_KEY=foo make run` → `curl localhost:7000/healthz` → `{"db":"ok","state":...}` |
| M1.3 | Start a second instance on the same `FILMFEST_DATA_DIR` → exit 3, message names `filmfest.db.lock`; kill the first, restart → success |
| M1.4 | `kill -TERM <pid>` → exit 0 in < 5 s, log shows WAL checkpoint; restart re-opens without re-migration |
| M1.5 | Fresh `FILMFEST_DATA_DIR` → startup log `auto-seed starting` → `seed_date` + `tmdb_seed_ids` count match the streamed body (see `/api/status`) |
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
