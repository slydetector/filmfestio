# AGENTS.md

Rules for AI agents (and humans) working in this repository.

## Project

**filmfestio-addon** — an [AIOStreams](https://aiostreams.org)/Stremio addon
providing a catalog of film festival films. The user self-hosts AIOStreams.

**Implementation**: a single Rust daemon (`filmfestio`) that maintains a
TMDB mirror (SQLite), serves a web UI for monitoring the scrape/upkeep,
and *is* the AIOStreams addon on the same port. The user self-hosts
AIOStreams.

Current phase: **design complete, implementation starting**. Research docs
are in `docs/`; the build order is `docs/07_plan.md` →
`docs/08_m1_increments.md` (M1, five increments I1–I5). Implement in
increment order; each increment ends in a passing, testable state.

## Repository layout

```
docs/          Research notes and design docs (markdown), one topic per file
tmp/           Scratch/downloads — never delete, never commit (gitignored)
AGENTS.md      This file
```

## Working agreements

### Process

- **No commits without explicit user review.** Agents do not commit code
  (or any files) to git. Work is presented as a diff/summary for review;
  the user commits, or explicitly approves a specific commit.
- **No test results in commit messages.** Messages describe the change, not
  verification status — test/smoke outcomes belong in the review reply, not
  in git history.
- **No increment names in test names.** Test names describe behavior,
  not the M1.I3-style increment that added them — increments are a
  planning artifact and go stale.
- **Surface agent-made decisions as "decisions to revisit".** When an
  agent decides something the user did not explicitly choose (naming,
  defaults, scope cuts, crate choice, patterns), it must list it under a
  visible **Decisions to revisit** heading in its reply — with the reason
  — until the user confirms or changes it. User decisions are recorded
  directly (in the doc's "Decisions" section, with the date).

### Research first (research phase — done, rules kept for new findings)

- New findings from web/source research go into `docs/` as markdown, one
  topic per file, before they influence decisions.
- Every doc must carry:
  - sources with full URLs (the page it was researched from),
  - a "Researched YYYY-MM-DD" date line,
  - a note when content is analysis/opinion rather than sourced fact.
- Update an existing doc in place when the topic matches; don't duplicate.
- Distinguish clearly between *protocol facts* (from AIOStreams docs/SDK)
  and *our decisions*.
- **Duplication rule**: each fact lives exactly once. `07_plan.md` is an
  index; milestone detail lives only in the milestone file; cross-references
  by number, never restated text.

### Technical direction (decided 2026-11-16 — no longer tentative)

- **Rust**, latest stable toolchain, edition 2024. Single binary `filmfestio`
  + lib. Crates: tokio, reqwest, sqlx (sqlite, bundled), axum, serde, jiff,
  clap, thiserror, tracing(+subscriber), governor, flock — the full
  table is in `docs/06_daemon_architecture.md` §8.
- **Crate versions are never pinned in the docs.** At implementation time,
  add every dependency via `cargo add` (live crates.io resolution, latest
  stable) — never from model memory.
- No TMDB API key is needed for M1 (seed downloads are unauthenticated);
  the key becomes required at M2.
- The daemon is the only writer of the SQLite DB; all writes go through the
  single writer task.

### Testing (policy — all milestones)

- **Two tiers, no third:** unit tests (`#[cfg(test)]` modules) for pure
  logic — config parsing/precedence, date planning, NDJSON parsing, state
  transitions; integration tests (`tests/`) for store/seed/web behavior
  against a tempdir database.
- **No network in `cargo test`.** HTTP is stubbed with a local test server
  (in-process, arbitrary status/latency per request); the seed
  download/retry/fallback behavior is proven against the stub, not the
  internet. Checks against the real `files.tmdb.org` are *scripted manual
  checks* listed in the README — they never gate `make check`.
- **Fixtures** live in `tests/fixtures/` and are named after the acceptance
  criterion they prove (e.g. `seed_diff_m1_8.ndjson`), so the coverage map
  is readable from the file list.
- **Determinism:** inject the clock and the HTTP layer; no wall-clock
  dependence, no sleeps except where timing itself is the assertion.
- **Every acceptance criterion is backed by an automated test, or is
  explicitly a manual check with its exact command** recorded in the
  README for that milestone.
- **Gate:** `make check` (fmt + clippy + `cargo test`).

### Logging levels (policy — all milestones)

- `trace` — per-item detail, **only when the item count is very large**
  (e.g. the 1.28M-movie bootstrap crawl, the 1.3M-line seed file). For
  bounded workloads (e.g. the ~3k ids of a daily CDC run), per-item
  logging belongs at `debug`.
- `debug` — periodic progress for large workloads (one line per ~1000
  items), per-item for small/bounded ones, state transitions, run
  internals.
- `info` — run lifecycle: seed completed, run started/finished, mode
  changes.
- The default log level is `debug`; it must stay readable over an 8-hour
  bootstrap (no per-item lines at debug).

### Code conventions (apply from I1)

- `make check` (fmt check + clippy `-D warnings` + tests) clean at every
  increment — the Makefile is the standard entry point for common
  actions (`make help` is self-documenting); no `unwrap()`/`expect()`
  outside `#[cfg(test)]` (documented exceptions with a comment).
- Doc comments on all public lib items.
- Errors are `thiserror` types with human-readable messages (these are what
  users see in the UI/CLI).
- AIOStreams protocol facts that still apply (from research):
  - `released`/date fields: date-time with zone (`2010-07-16T00:00:00Z`)
    or epoch ms, or the whole meta fails in clients.
  - Image fields (`poster`, `background`, `logo`): full URLs only.
  - Empty lists (`{ "metas": [] }`) for "nothing found"; 404 only for
    unknown metas.
  - `Access-Control-Allow-Origin: *` on addon routes (browser-based
    Stremio).
- Keep the manifest `id` stable for the addon's whole life, and the install
  URL stable for users.

### Scratch files

- When a temporary/scratch directory is needed, use `./tmp` in the current
  working directory — **not** `/tmp`.
- Do **not** delete things from `./tmp` so there are breadcrumbs for
  backtracking later.
- `./tmp` must be in `.gitignore` (add it when it is first created).

### Docs conventions

- Filenames: `NN_snake_case.md`, two-digit zero-based prefix in creation
  order (e.g. `04_phase1_bootstrap_design.md`); new docs take the next
  number.
- Keep files scannable: tables for protocol fields, code blocks for examples.
- Link between docs where one references the other.
- `docs/02_filmfestio_catalog_ideas.md` is the living analysis of open
  questions — close questions out there as they are answered (move answered
  items to a "Decisions" section with the date decided).

## Pointers

- AIOStreams addon development guide:
  https://docs.aiostreams.viren070.me/guides/addon-development/
- AIOStreams addon protocol reference:
  https://docs.aiostreams.viren070.me/reference/addon-protocol/
- addon-sdk (TypeScript, research reference only):
  https://github.com/AIOStreams/addon-sdk
- AIOStreams (server): https://github.com/Viren070/AIOStreams
- Local docs (creation order):
  `docs/00_aiostreams_addon_architecture.md` (protocol research),
  `docs/01_addon_sdk.md` (SDK research),
  `docs/02_filmfestio_catalog_ideas.md` (open questions + decisions),
  `docs/03_data_sources.md` (data source research),
  `docs/04_phase1_bootstrap_design.md`,
  `docs/05_phase2_cdc_design.md`,
  `docs/06_daemon_architecture.md`,
  `docs/07_plan.md` (milestone index),
  `docs/08_m1_increments.md` (M1 design + acceptance criteria)
