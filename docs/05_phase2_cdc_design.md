# Phase 2 — Steady-State CDC (Rust Design, no code)

Goal: keep the Phase 1 SQLite mirror current between (and instead of) forced
re-seeds, using TMDB's official change-data-capture endpoints. Daily,
idempotent, cheap (~2–3k requests), self-healing after downtime, and built
entirely on machinery Phase 1 already provides.

All endpoint facts below were verified live 2026-11-15 with the session
API key (details in `docs/03_data_sources.md`, "TMDB change-data-capture").

## 1. What CDC has to deliver

Per day, the corpus drifts in three ways, and each needs a mechanism:

| Drift | Volume (measured) | Mechanism |
| --- | --- | --- |
| **Updated** movies (details and especially `release_dates` — ~1/7 of changed movies touch release dates, ~300/day corpus-wide; this is the festival-note churn that is the whole point) | ~2,000–3,000 ids/day | `/3/movie/changes` list → re-fetch detail+release_dates |
| **Added** movies | included in the same ~2–3k (new ids appear in the changes stream on creation) | same pipeline — the fetch is an upsert that creates the row |
| **Deleted** movies | low double-digit/day, estimated | the changes stream does **not** reliably signal removals (verified finding) → catch them with the daily official ID export diff (Phase 1's seed-diff, reused) **plus** 404 detection on the re-fetch |

Design rule: deletions are never inferred from the changes stream alone;
they come from the authoritative id universe (the dated export), exactly as
in Phase 1.

## 2. Verified endpoint facts the design rests on

- **Changed-id list**: `GET /3/movie/changes?language=en-US&include_image_language=null&page=N&start_date=YYYY-MM-DD&end_date=YYYY-MM-DD`
  - 100 ids per page; default window = last 24 h; window extendable to **14 days** max.
  - Measured: ~2,000 ids/24 h → ~20 pages/day. A 7-day window returned
    **exactly 20,000 ids / 200 pages** — treat 200 pages / 20,000 ids as a
    hard cap and **never query more than one calendar day per request
    window**.
- **Per-movie field diff** (optional optimization): `GET /3/movie/{id}/changes`
  - Returns changed keys with `action` (`added`/`updated`), timestamps,
    old/new values. Trackable keys (from `GET /3/configuration`
    `change_keys`) include `release_dates`, `certifications`, `status`,
    `runtime`, `overview`, `title`, `general`, `imdb_id`, `images`, `crew`,
    `cast`, `translations`, …
  - Quirk: `start_date` on the per-movie endpoint behaved inconsistently
    (0 results where the default 24 h window had data) → **use the default
    window only**.
- **Detail fetch**: same single call as Phase 1 —
  `GET /3/movie/{id}?language=en-US&append_to_response=release_dates`.
  A deleted movie returns **404** (this is the secondary deletion signal).
- TMDB rate limit ~50 req/s; CDC volume is ~2% of a Phase 1 day, so CDC can
  run at a conservative default rate.

## 3. Components & pipeline

```
┌──────────────────────────────────────────────────────────────────────────┐
│ daemon CDC pipeline (one process, exclusive DB lock — see daemon doc)    │
│                                                                          │
│  1. LOCK      flock(data/filmfest.db.lock) — exclusive; exit if a        │
│               Phase 1 crawl is running (or --wait-lock)                  │
│                                                                          │
│  2. SEED      download today's official ID export (same code as P1 §3)   │
│               → tmdb_seed_ids (persistent workspace)                       │
│               → present_in_seed flip (P1 §4)                            │
│               → DELETE rows with present_in_seed = 0   [deletions #1]    │
│                                                                          │
│  3. ENUM      for each day D in (cursor+1 … today], oldest first:        │
│               page /3/movie/changes?start_date=D&end_date=D              │
│               → deduped id list                                          │
│                                                                          │
│  4. REFETCH   per id: GET /3/movie/{id}?append_to_response=release_dates │
│               200 → upsert (P1 §7.2 writer path)                         │
│               404 → DELETE movie (cascade)         [deletions #2]        │
│               429/5xx → backoff, dead-letter to tmdb_fetch_failures           │
│                                                                          │
│  5. ADVANCE   cursor = last fully-processed day                          │
│               INSERT cdc_log row (window, counts, duration)              │
│               UPDATE app_state (cdc_*, seed_* columns)                  │
│                                                                          │
│  GAP REPAIR   if cursor was > 14 days stale: changes only covers the     │
│               last 14 d; after ENUM/REFETCH of those days, enqueue a     │
│               Phase 1 --refetch-stale <gap> pass over the rest           │
└──────────────────────────────────────────────────────────────────────────┘
```

Everything in steps 4–5 is **reused verbatim from Phase 1**: the token
bucket, the worker pool, the writer task, the upsert transaction, the
dead-letter table. CDC is a new *job source* (the changes stream) feeding
the same fetch→write pipeline, plus the seed-diff reused as the deletion
detector.

## 4. Cursor & windowing (the correctness core)

- **State**: `app_state.cdc_cursor` = `YYYY-MM-DD` of the last day fully
  processed (inclusive). Initialized by the Phase 1 bootstrap (cursor = the
  seed date, since the full crawl is a superset of that day's changes).
- **Daily run**: process each calendar day in `(cursor, today]` **one day
  at a time** — one `start_date=end_date=D` query sequence per day, oldest
  first. Rationale:
  - The list endpoint caps at 20,000 ids / 200 pages; a 1-day window (~2–3k
    ids, ~30 pages) stays 7× under the cap, so a cap change can't silently
    truncate a normal day.
  - Per-day windows make the catch-up loop trivial: a 5-day gap = 5
    sequential windows, each independently bounded.
  - The per-movie diff (if used, §5) only has a reliable default 24 h
    window — it only applies to the *current* day for the same reason.
- **Idempotency / overlap**: upserts are idempotent and deletions are
  idempotent, so reprocessing an already-done day is harmless. The cursor
  advances only **after** every id of the day has reached a terminal state
  (fetched, deleted, or dead-lettered). A crash mid-day → restart
  re-enumerates that day and re-processes the overlap. No per-id checkpoint
  needed: worst case we re-fetch up to ~3,000 ids.
- **Tail-of-today semantics**: a run at 20:00 UTC processes `today`
  partially; the next day's run reprocesses `today` (now complete) before
  advancing past it — i.e. we always process `today` twice, which is exactly
  the overlap guarantee. (Simpler and safer than sub-day timestamps, which
  the list endpoint doesn't reliably support for filtering.)
- **Gap > 14 days** (downtime, or first run after a long bootstrap):
  the endpoint cannot reach that far back. Automatic repair sequence:
  1. ENUM/REFETCH the last 14 reachable days (14 × 1-day windows);
  2. enqueue a Phase 1-style pass: every id with
     `last_fetched_at < (cursor+15d)` gets re-fetched (`--refetch-stale`
     semantics), which covers everything the changes stream can't;
  3. log the repair in `cdc_log` (`repair` flag).
  This is a bounded, self-contained fallback — no manual intervention.
- **First run**: cursor set by bootstrap; `cdc` before any bootstrap is an
  error (nothing to be consistent with).

## 5. Refetch strategy

**Default (simple, chosen): unconditional re-fetch** of every id in the
window — one detail+release_dates call, same as Phase 1. ~2–3k calls/day
is negligible API load; simplicity means one code path, and *any* field
change (including ones we haven't thought to watch) is picked up.

**Optimization, `--filter-changes`:** before re-fetching, call
`GET /3/movie/{id}/changes` (default 24 h window) and skip the detail fetch
when the diff contains **only** keys we don't store. Denylist (verified
against the 30-movie sample where images/crew/cast/translations were the
bulk of churn): `images`, `crew`, `cast`, `translations`, `videos`,
`keywords`, `recommendations`, `similar` → anything else (including
`general`, `release_dates`, `title`, `status`, `runtime`, `imdb_id`, …)
forces the full fetch. Expected savings ~60–70% of detail calls.
Constraints:
- Only valid for the **current day** (default 24 h window) — for older
  catch-up days, fall back to unconditional fetch.
- 404 on the per-movie changes call (movie gone) → treat as deletion.

**Deletions on refetch**: 404 from the detail call → `DELETE FROM tmdb_movies
WHERE id=?` (cascades to `tmdb_releases`, `tmdb_fetch_failures`). Logged per-run in
`cdc_log` (count + first 50 ids).

## 6. Rate limiting, concurrency, failures

- Same shared token bucket as Phase 1, but CDC default rate is **10 rps**
  (`--rate` to override; the 50 rps cap is not a constraint at this
  volume — 3k requests finish in ~5 min at 10 rps).
- Workers: default **8** (`--workers`); more than 16 is pointless for
  ~3k items.
- Retry policy identical to Phase 1 §6: exponential backoff + jitter,
  `--retries` default 5, dead-letter to `tmdb_fetch_failures` (retried by the
  next run's window, or explicitly via `--retry-failures`), 401/403 aborts
  the run, 404 = deletion not failure.
- Seed download (step 2) uses the Phase 1 downloader: backtracking dates,
  3× backoff, never counts against the bucket.

## 7. Writer, locking, schema

- **Writer**: the Phase 1 single-writer task and the exact same upsert
  transaction (`tmdb_movies` upsert + `tmdb_releases` delete-then-insert +
  `tmdb_fetch_failures` maintenance), one commit per id. No schema changes to
  `tmdb_movies`/`tmdb_releases` are needed.
- **Process lock**: exclusive `flock` on `data/filmfest.db.lock` held for
  the whole run (crate: `flock`, small and well maintained). Phase 1
  commands take the same lock, so `cdc` and `crawl`/`seed` can never write
  concurrently. `--wait-lock` blocks instead of exiting (useful for a cron
  that fires while a repair pass runs).
- **Run audit log**: *updated for the daemon architecture* — the run log
  is the shared `tmdb_runs` table defined in `06_daemon_architecture.md` §9
  (generalizes this table: one table for bootstrap/cdc/repair/seed runs,
  `kind` column replaces `repair` flag, `detail` JSON carries kind-specific
  extras). All columns above map 1:1.

- **`app_state` columns** (full DDL in P1 §7.2): `cdc_cursor`,
  `cdc_last_run_at`, `cdc_last_run_status` (`ok`/`failed`/`aborted`),
  `cdc_last_run_ids`, `cdc_last_run_deletions`. (The `seed_*` columns are
  refreshed by step 2 of every run — the "last fetched seed date" is now
  maintained daily, not just when a seed is forced.)

## 8. Triggering (was: CLI & scheduling)

*Updated for the daemon architecture (`06_daemon_architecture.md`).*

- **Automatic**: the daemon's built-in scheduler fires this pipeline daily
  at `FILMFEST_CDC_TIME` (default 08:30 UTC — after the official export
  job, 07:00–08:00, with a few hours of change accumulation). The per-day
  window loop (§4) *is* the catch-up: missed days are processed at the
  next fire, so running less often just widens the catch-up window (bounded
  by the 14-day gap rule → REPAIR). No external cron needed; running more
  often is safe (idempotent).
- **Manual**: `POST /api/actions/force-cdc` (with `filter-changes`,
  `retry-failures`, `dry-run` as parameters) — dry-run does the seed diff
  and full enumeration, returns per-day id counts and the deletion list,
  writes nothing.
- **Observability**: `GET /api/status` (cursor, days of lag, last-run
  summary, failure count, `present_in_seed=0` count — should be 0 after a
  run) and `GET /api/runs?kind=cdc`; both the UI dashboard and the
  AIOStreams addon keep serving during the run (WAL readers).

## 9. Interaction with Phase 1 (contract)

- Bootstrap sets `last_cdc_cursor` to its seed date → the first `cdc` run
  starts cleanly with no overlap gap.
- A forced `seed` (Phase 1) between CDC runs is safe: it flips
  `present_in_seed` and deletes vanished ids; CDC's next run redoes the
  diff (idempotent) and continues from the cursor. The two commands are
  interchangeable on the deletion path by design — the seed diff is the
  single deletion authority.
- CDC-created rows (new movies) get `present_in_seed=1` in the same run,
  because the seed diff (step 2) runs before the refetch (step 4) and the
  day's export already contains new ids (the export job runs at 07:00,
  before our 08:30 run).
- The Phase 1 `--refetch-stale` remains the manual heavy hammer (quarterly
  full audit, ~8 h); CDC makes it rare, not unnecessary — data can still
  drift via TMDB backfill on old rows that never surface in the changes
  stream (e.g. a premiere note added to a 2019 film *is* a change event and
  is caught; but mass historical corrections by TMDB staff are not —
  `--refetch-stale 365` yearly is the hedge).

## 10. Durability & failure summary

| Failure | Handling |
| --- | --- |
| Crash mid-run | Restart: re-diff seed, re-enumerate current day (idempotent overlap), continue |
| Downtime 2–14 days | Sequential 1-day catch-up windows, automatic |
| Downtime > 14 days | 14-day changes sweep + `--refetch-stale` repair pass, logged |
| 429/5xx on list or detail | Per-worker backoff + bucket; dead-letter; next run retries |
| 404 on detail | Deletion (cascade), logged |
| Bad API key | Fail fast on first call, run marked `aborted`, cursor untouched |
| Export file missing (date) | Backtrack up to 85 days (P1 behavior); if that fails, **run without the seed-diff step** and mark `repair` — the 404 path still catches deletions; next day redoes the diff. (Never block CDC on the export.) |
| Concurrent pipeline run | Impossible by design — the daemon scheduler runs one pipeline at a time; the flock remains as external-tool protection (daemon doc §2) |

## 11. Estimates

- Daily steady state: 1 export download (28 MB) + ~20–30 list pages +
  ~2,000–3,000 detail calls ≈ **~3k requests → ~5 min at 10 rps**
  (~1 min at 45). With `--filter-changes`, detail calls drop to ~700–1,000.
- ~300 release-date edits/day corpus-wide — the entire festival-relevant
  churn — all captured by the unconditional fetch of ~2–3k ids.
- DB growth: net-new movies ~100–300/day (a few MB), offset by deletions;
  `cdc_log` ~1 row/day. Negligible.
- Total API cost vs Phase 1: CDC day ≈ **0.3%** of a bootstrap day.

## 12. Open decisions (deliberately deferred)

1. **`--filter-changes` default on or off** — design default is off
   (simplicity + it's the only mode correct for catch-up days); revisit if
   API politeness ever matters at this volume.
2. **TV/person changes** — `/3/tv/changes`, `/3/person/changes` exist; out
   of scope (movie corpus only) but the window/cursor machinery would
   generalize unchanged.
3. **Sub-day cursors** — not needed while runs are daily; if we ever run
   hourly, the overlap model (reprocess `today`) already extends to it
   without timestamp-level cursor state.
4. **Per-movie `deleted` action** — the per-movie endpoint's docs mention
   action values `added`/`updated`; if `deleted` turns out to be emitted
   there, it's a free second deletion signal under `--filter-changes`.
   Not relied upon in the default path.

## 13. Verified facts (2026-11-15, session key)

- `/3/movie/changes`: 100 ids/page, 24 h default window, 14-day max,
  ~2,000 ids/day measured, 7-day window hit exactly 200 pages (cap watch).
- `/3/movie/{id}/changes`: field-level diffs with actions + timestamps;
  `release_dates` is a trackable key; 30-movie sample: ~1/7 of changed
  movies touch release dates; `start_date` param flaky → default window.
- Changes stream does not reliably signal deletions (verified finding) →
  seed-diff + 404 as deletion authority.
- New movies appear in the changes stream on creation (additions covered).
- Detail fetch with `append_to_response=release_dates` works; 404 for
  deleted ids (standard TMDB behavior).
