# Phase 2 — Steady-State CDC (Rust design, no code)

Goal: keep the Phase 1 SQLite mirror current between (and instead of) forced
re-seeds, using TMDB's change-data-capture endpoints. Daily, idempotent,
self-healing after downtime, built entirely on machinery Phase 1 already
provides. Chosen strategy: **Option B — unconditional full re-fetch**
(dead simple; authoritative `release_dates`; no windowing edge cases).

All endpoint facts re-verified live **2026-11-18** with the session API key
(the 2026-11-15 numbers in the prior revision are stale — see §2).

## 1. What CDC has to deliver

Per day the corpus drifts three ways; each needs a mechanism:

| Drift | Volume (measured 2026-11-18) | Mechanism |
| --- | --- | --- |
| **Updated** movies (details + `release_dates` — the festival-note churn that is the whole point) | ~9,000–11,000 ids/day | `/3/movie/changes` list → re-fetch detail+release_dates |
| **Added** movies | included in the above (new ids surface on creation) | same pipeline — the fetch is an upsert that creates the row |
| **Deleted** movies | ~1.3% of changed ids 404 on re-fetch | the re-fetch 404 **is** the deletion signal → DELETE |

Design rule: deletions come from the **404 on re-fetch** (a deletion is a
change event, so a removed id appears in the changes stream and 404s). No
seed-diff, no official-export dependency, **no full re-seed, ever**, to
catch deletions.

## 2. Verified endpoint facts (2026-11-18)

- **Changed-id list** `GET /3/movie/changes?language=en-US&include_image_language=null&start_date=D&end_date=D&page=N`
  - 100 ids/page. Response items are **just** `{id, adult, softcore}` — no field data, no `type`.
  - Default window = last 24 h; **extendable to 14 days** via `start_date`/`end_date`.
  - **~9,000–11,000 ids/day** (3–5× the 2026-11-15 estimate).
  - **The old 200-page / 20,000-id cap is gone**: a 14-day window returned 772 pages / 77,185 ids.
  - **> 14 days → HTTP 422** (`Invalid date range`) — detectable, not silent truncation.
  - **Retention ≥ 4 years**: `2023-01-01` → 2,907 ids; `2024-06-01` → 5,023. A **single-calendar-day window works for arbitrarily old dates** → catch-up is day-by-day for years.
- **Per-movie field diff** `GET /3/movie/{id}/changes` (not used in Option B; documented for reference)
  - Field-level diffs: `{key, items[]}`, each item `action` (`added`/`updated`/`deleted`), `value`, and for update/delete `original_value`.
  - `release_dates` items are **self-contained rows** mapping 1:1 onto `tmdb_releases`; a deletion is flagged by `key: "general"`, `action: "destroyed"` (with a `reason`).
  - **Date ranges are ignored** (returns empty); it serves a **rolling 24 h window only** — unreliable for historical days, which is why Option B re-fetches full detail instead.
- **Detail fetch** (the one Option B uses): `GET /3/movie/{id}?language=en-US&append_to_response=release_dates`. Same single call as Phase 1. A deleted movie returns **404** (primary deletion signal).
- TMDB rate limit ~50 req/s.

## 3. Chosen strategy: Option B (unconditional re-fetch)

For every id in the enumerated window: one `detail + release_dates` call,
exactly the Phase 1 fetch path. `200 → upsert`, `404 → delete`.

Why B over the alternatives (materialize / selective-re-fetch, which use the
per-movie diff):
- **Dead simple** — one code path, no key classification, no row materializer.
- **Authoritative `release_dates`** — the full current release set, self-correcting (no incremental drift).
- **No 24-h window edge case** — the per-movie diff's rolling window can mask an older tracked change; a full detail fetch can't.
- Cost: ~10k full re-fetches/day (more payload than needed for image-only churn), negligible against the 50 rps cap and a few minutes of runtime. Accepted.

## 4. Components & pipeline

```
┌──────────────────────────────────────────────────────────────────────┐
│ daemon CDC run (one pipeline at a time; exclusive flock)             │
│                                                                      │
│  1. LOCK      flock(data/filmfestio.db.lock) — exclusive               │
│  2. ENUM      for each day D in (cursor, today], oldest first:       │
│               page /3/movie/changes?start_date=D&end_date=D          │
│               → deduped id list for D                                │
│  3. REFETCH   per id (shared token bucket + worker pool + writer,    │
│               all reused from Phase 1):                              │
│               GET /3/movie/{id}?append_to_response=release_dates     │
│                 200 → upsert movie + release rows (updated_by='cdc') │
│                 404 → DELETE movie (cascade)                         │
│                 429/5xx → backoff, dead-letter to tmdb_fetch_failures│
│               Cache mode = REFRESH: bypass read, overwrite on write. │
│  4. ADVANCE   cursor = last fully-processed day (only on full OK)    │
│               INSERT tmdb_runs row (kind='cdc')                      │
└──────────────────────────────────────────────────────────────────────┘
```

Everything in 3 is **reused verbatim from Phase 1** (crawl): token bucket,
worker pool, writer task, upsert transaction, dead-letter table. CDC is a
new *job source* (the changes stream) feeding the same fetch→write pipeline.

## 5. Cursor & windowing (the correctness core)

- **State**: `app_state.cdc_processed_through` = `YYYY-MM-DD` of the last day fully
  processed (inclusive). Set by the Phase 1 bootstrap (cursor = seed date —
  the full crawl is a superset of that day's changes).
- **Windowing**: process each calendar day in `(cursor, yesterday]` — the
  **complete** days only, never the partial current day — **one day at a time**,
  oldest first (`start_date=end_date=D`). One 1-day window is ~10k ids / ~100
  pages — small, bounded, and far under any cap. "Yesterday" (the last complete
  UTC day) is whole the instant UTC midnight passes, so the run only needs to
  fire after 00:00 UTC (default `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY=30m` →
  00:30 UTC); today's changes land the next day (a 1-day lag, by design). The
  list endpoint's day is the UTC calendar day (verified live, §2).
- **Idempotency / overlap**: upserts and deletions are idempotent, so
  reprocessing a day is harmless. The cursor advances only after every id
  of the day reaches a terminal state (upserted / deleted / dead-lettered).
  Crash mid-day → restart re-enumerates that day. No per-id checkpoint:
  worst case we re-fetch ~10k ids.
- **Catch-up (the whole point of day-by-day)**: a missed-day gap is just a
  wider window — N days of downtime = N sequential 1-day windows, each
  independently bounded, all within the ≥4-year retention. **No separate
  repair pass** is needed for any realistic gap.
- **Very large gaps** (downtime > ~90 days, or a first run with no usable
  cursor): day-by-day becomes a lot of work; the pragmatic hammer is a
  Phase 1 **re-seed** (full crawl), which is a superset and idempotent.
  The daemon does not auto-decide; a re-seed is a manual/forced action.
- **First run**: cursor is set by bootstrap; a `cdc` before any bootstrap is
  an error (nothing to be consistent with).

## 6. Cache behavior (mode split)

The Valkey response cache (Phase 1, M2.I7) is keyed by TMDB URL. Its read
semantics depend on the run mode:

| Mode | Read | Write | Rationale |
| --- | --- | --- | --- |
| `crawl` | **authoritative** — `get` hit → serve from cache, no TMDB call | store on miss | Crawl is the bulk load; hits are the point. |
| `cdc` | **bypass** — always fetch from TMDB (a hit would be stale; the id changed) | **overwrite** on 200 (write-through); **delete** the entry on 404 | CDC exists to pull the *new* data; writing it through keeps AIOStreams' reads fresh and self-heals the cache. A 404 means the movie is gone, so its cached body is stale and is removed. |

Implementation: the TMDB fetch layer takes a cache mode — `Authoritative`
(crawl: hit → serve) vs `Refresh` (cdc: skip the read, then on the response:
200 → overwrite the entry, 404 → `DEL` the entry). Both modes act on the same
key (same URL), so a CDC refresh updates — or, on deletion, removes — the exact
entry a subsequent crawl/AIOStreams read would use. No schema change; one flag
on the fetch path.

## 7. Deletions

`404` on the detail fetch → `DELETE FROM tmdb_movies WHERE movie_id=?`
(cascades to `tmdb_releases`, `tmdb_fetch_failures`) **and** `DEL` the cache
entry for that URL (§6). A deletion is a change
event (TMDB emits `general/destroyed`), so a removed id appears in the
changes stream and 404s on re-fetch — the 404 path catches **all** deletions.
Logged per run in `tmdb_runs` (count + sample ids). No export, no seed-diff.

## 8. Rate, concurrency, failures

- Shares the crawl's TMDB client + token bucket (the crawl and CDC are
  single-flight, so they never contend) — paces at `FILMFESTIO_TMDB_RPS_LIMIT`
  (38 rps default) and `FILMFESTIO_TMDB_WORKERS` (24 default). ~10k requests
  finish in ~4 min at 38 rps.
- Retry policy identical to Phase 1: exponential backoff + jitter,
  `--retries` default 5, dead-letter to `tmdb_fetch_failures` (retried by
  the next run's window, or `--retry-failures`), **401/403 aborts the run**,
  **404 = deletion, not failure**.

## 9. Writer, locking, schema

- **Writer**: the Phase 1 single-writer task and upsert transaction
  (`tmdb_movies` upsert + `tmdb_releases` delete-then-insert +
  `tmdb_fetch_failures` maintenance), one commit per id. `updated_by='cdc'`
  on CDC-upserted rows. No schema change to `tmdb_movies`/`tmdb_releases`.
- **Process lock**: exclusive `flock` on `data/filmfestio.db.lock` for the
  whole run (same as Phase 1) — `cdc` and `crawl`/`seed` never write
  concurrently.
- **Run audit**: the shared `tmdb_runs` table (`06_daemon_architecture.md`
  §9), `kind='cdc'`, `detail` JSON carries window/counts/deletions.
- **`app_state`**: `cdc_processed_through`, `cdc_last_run_at`, `cdc_last_run_status`
  (`ok`/`failed`/`aborted`), `cdc_last_run_ids`, `cdc_last_run_deletions`.

## 10. Triggering & observability

- **Automatic**: the daemon scheduler fires daily at (next UTC midnight) +
  `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` (default `30m` → 00:30 UTC). The
  per-day loop (§5) *is* the catch-up — missed days
  widen the window at the next fire. No external cron; running more often is
  safe (idempotent).
- **Manual**: `POST /api/actions/force-cdc` (`retry-failures`). A manual run
  does the same enumerate → re-fetch → write as the scheduler fire.
- **Observability**: `GET /api/status` (cursor, days of lag, last-run
  summary, failure count) and `GET /api/runs?kind=cdc`. The dashboard and
  AIOStreams keep serving during a run (WAL readers).

## 11. Interaction with crawl / seed

- Bootstrap sets `cdc_processed_through` to its seed date → the first `cdc` starts
  cleanly with no overlap gap.
- A forced `seed` (Phase 1) between CDC runs is safe and interchangeable:
  it's a superset re-crawl; CDC resumes from its cursor (idempotent).
- CDC-created rows (new movies) are upserts with `updated_by='cdc'`; no
  `present_in_seed` bookkeeping (that column is Phase-1 seed-diff-specific
  and unused by CDC).
- A Phase 1 re-seed remains the manual heavy hammer for very large gaps or a
  full periodic audit; CDC makes it rare, not impossible (mass historical
  TMDB corrections to old rows that never surface as change events are the
  case a periodic re-seed hedges).

## 12. Durability & failure summary

| Failure | Handling |
| --- | --- |
| Crash mid-run | Restart: re-enumerate from cursor (idempotent overlap), continue; cursor untouched |
| Downtime days–weeks | Sequential 1-day catch-up windows, automatic (retention ≥ 4 y) |
| Downtime > ~90 days | Manual Phase 1 re-seed (superset, idempotent) |
| 429/5xx on list or detail | Per-worker backoff + bucket; dead-letter; next run retries |
| 404 on detail | Deletion (cascade), logged |
| Bad API key | Fail fast on first call, run `aborted`, cursor untouched |
| Concurrent pipeline run | Impossible by design (daemon runs one pipeline at a time; flock as external-tool guard) |

## 13. Estimates

- Daily steady state: ~100 list pages + ~9,000–11,000 detail calls ≈
  **~10k requests → ~11 min at 15 rps** (~3 min at 45). No export download.
- ~300–1,000 release-date edits/day corpus-wide — the entire
  festival-relevant churn — all captured by the unconditional fetch.
- DB growth: net-new movies (a few hundred/day, a few MB) offset by
  deletions; `tmdb_runs` ~1 row/day. Negligible.

## 14. Config keys

| Env | Default | Meaning |
| --- | --- | --- |
| `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` | `30m` | Duration after UTC midnight to fire the run (human-friendly: `30m`, `2h30m`, …; must be `0 ≤ d < 24h`). `30m` → 00:30 UTC. |

The scheduler is always on. Rate + concurrency are inherited from the crawl
(`FILMFESTIO_TMDB_RPS_LIMIT` / `FILMFESTIO_TMDB_WORKERS`). Before a crawl sets the
cursor a fire is a `NoCursor` no-op; after, it keeps the catalog current.

## 15. Open decisions (deferred)

1. **TV / person changes** — `/3/tv/changes`, `/3/person/changes` exist; out
   of scope (movie corpus only); the cursor/window machinery would generalize.
2. **Per-movie diff as a future optimization** — if API politeness ever
   matters, the `--filter-changes`/materialization path (per-movie diff →
   skip image-only churn) is a drop-in refinement; it is deliberately out of
   scope for Option B.
3. **Sub-day cursors** — not needed at daily cadence; the reprocess-today
   overlap model already extends to sub-day without extra cursor state.
