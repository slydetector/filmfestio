# Implementation Plan

Index only. Each milestone file is the **single source of truth** for its
scope, acceptance criteria, and design.

| # | Milestone | One-liner | Detail |
| --- | --- | --- | --- |
| M1 | **Daemon shell + seed ingestion** | `filmfestd` runs, creates the schema, downloads + diffs the dated TMDB seed, exposes status over HTTP — no API key needed | `08_m1_increments.md` |
| M2 | **Bootstrap crawl** | full 1.28M-movie fetch (details + release_dates) with rate limiting, upsert, resumability, progress | (to be written) |
| M3 | **Daily CDC** | built-in scheduler, cursor + per-day windows, deletions, gap repair | (to be written) |
| M4 | **AIOStreams addon** | manifest, `festivals` + `recent-premieres` catalogs, `meta`, validated against a live AIOStreams instance | (to be written) |
| M5 | **Hardening & deploy** | Docker image, healthchecks, backup, ops docs | (to be written) |

## M1 — Daemon shell + seed ingestion

**Goal:** a running `filmfestd` that owns a SQLite database with the full
final schema, acquires and records the official dated seed, performs the
seed diff (including deletions), and reports all of it over HTTP —
end-to-end verifiable **without a TMDB API key**.

**Delivered in five increments** (I1 skeleton/config → I2 store → I3 seed
acquire/parse → I4 seed diff/state → I5 web surface).

**Single source of truth:** scope, out-of-scope, milestone criteria
(M1.1–M1.16), per-increment designs and criteria, and the definition of
done all live in `08_m1_increments.md`. M1 is complete when every milestone
criterion and every increment criterion passes.

---

## Duplication rule (all milestone files)

- `07_plan.md` carries the index and one-paragraph goals only — no scope, no
  criteria, no design.
- Every detailed fact lives **exactly once**, in the milestone file.
- Cross-references use numbers (M1.5, I4.2) — never restated text.
- When a fact changes, it changes in one place; update references, not
  copies.
