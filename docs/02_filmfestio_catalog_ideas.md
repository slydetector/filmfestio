# Film Festival Catalog Addon — Initial Analysis

Working analysis of what a film festival catalog addon for AIOStreams would
look like, and the open questions to research. Not yet a design — the user is
murky on details; this is a starting map.

*Researched 2026-11-15.*

## What it would be

An AIOStreams/Stremio addon whose primary purpose is a **catalog** of film
festival films (programs, sections, selections), with rich metadata. Unlike
stream addons, it doesn't need to find copies of a title — it lists films,
usually ones that are *not* in the big commercial indexes (or are, under IMDb
ids).

This makes it primarily a **catalog + meta addon**, with `stream` optional.

## Protocol mapping

| Festival concept | Protocol piece |
| --- | --- |
| A festival / its program(s) | One catalog per program/section, e.g. `catalogs: [{ type: 'movie', id: 'tiff-2026', name: 'TIFF 2026', poster, background }]` |
| The festival itself (library tile) | Manifest `catalog` fields `poster` + `background` (shown as the library tile/backdrop in Jellyfin) |
| A curated group (e.g. "Official Selection", a retrospetiva) | The `collection` block on a meta → BoxSet in Jellyfin clients; `items` for fixed lists, `sources` for long/changing ones |
| A film | `catalog` entry (`id`, `type`, `name`, `poster`, `landscapePoster`, `releaseInfo`, `collection: {}` if it's a collection) |
| Film details | `meta` route: `name`, `originalTitle`, `released`, `releaseInfo`, `description`, `poster`, `background`, `landscapePoster`, `tagline`, `certification`, `genres`, `runtime`, `ids` |
| Director/cast | `people` on the meta: `{ name, role, character?, photo?, id? }` (roles: actor, director, writer, producer, composer, creator, guestStar) |
| Reviews/awards context | `ratings` with sources incl. `letterboxd` (0–5), `imdb`, `tomatoes`, `metacritic`, `trakt`, `tmdb` |
| Trailers | `trailers: [{ source: <yt id or url>, type: 'Trailer'|'Video', name }]` and `trailerStreams` |
| Screening availability | `stream` route (only if festival films have streamable sources); otherwise omit and let other addons provide streams for the IMDb-known films |

### Id scheme

*Superseded 2026-11-15 (see Decisions): the implemented addon uses
`tmdb:{id}` ids from the local TMDB mirror, `idPrefixes: ["tmdb:"]`, with
the IMDb id carried in the meta's `ids` object for cross-linking.*

- Use **IMDb ids (`tt…`)** for any film with one — then `idPrefixes: ['tt']`
  and the film merges with the same title in other addons, and AIOStreams
  dedups across addons.
- For films without IMDb ids (shorts, docs, out-of-copyright festival films,
  international premieres), use a **custom id prefix** (e.g. `fest:`) declared
  in `idPrefixes`. A custom prefix means the meta must carry all metadata
  (no other addon will know the id).
- `ids` object can carry `imdb`, `tmdb`, `tvdb`, `trakt`, `letterboxd`-ish
  provider keys for cross-linking (keys: imdb, tmdb, tvdb, anidb, kitsu, simkl,
  mal, anilist, trakt).

### Catalog extras

- `search` (free-text over festival film names) and `skip` (pagination) are
  the classic extras — cheap to support, useful in Stremio's catalog search.
- AIOStreams-only: a `genre` extra enables the catalog to be filtered by
  genre, and lets collections `sources` filter it.

## Decisions

- 2026-12-01: **Per-user config (built-in four + user shelves), stateful
  (token → stored config)** — M4's surface is **built-in four + per-user
  shelves**, not a purely static manifest. The manifest always serves the
  built-in four festival catalogs (Cannes, TIFF, Berlinale, Sundance); on top,
  each user defines **any number of their own shelves** (each a release-`note`
  search term + a name). The shelves are **stored server-side** in the daemon's
  DB (`user_configs` table), keyed by a **short random token**; the install URL
  carries just the token (`/{token}/manifest.json`), *not* the config — so the
  URL stays short and **stable** (edits update the row in place; the user
  copy/pastes the URL **once**). This is the **stateful** pattern (AIOMetadata's
  UUID→DB), *not* the ecosystem-norm **stateless** pattern (base64 JSON in the
  URL — 58/94 AIOStreams presets), chosen because a stateless URL changes on
  every edit and forces a re-copy into AIOStreams. A **`/configure` page**
  (token-addressed) + **`/api/search` preview endpoint** let a user try-out a
  term, name it into a shelf, Save, and get the install URL. **Supersedes** the
  2026-11-19 "no per-user config prefix, no dynamic manifest, no configure
  page" (the built-in four are kept). See `11_m4_increments.md` I2/I3.
- 2026-11-19: **M4 (MVP) surface** — **4 hardcoded festival catalogs**
  (Cannes, TIFF, Berlinale, Sundance) on a **static manifest**: no per-user
  config prefix, no dynamic manifest, no configure page, no festival search
  endpoint — a fixed shelf set. **No `meta`, no `stream`, no
  `recent-premieres`.** Each catalog slices by **year** (the `genre` extra's
  options = the festival's years — the tmdb-addon "year catalog" pattern) and
  **genre** (the `search` extra; the route matches the movie's `genres`
  column); the two combine. The catalog route filters `tmdb_releases`
  (`type=1`, `note` substring = the festival's curated search string), then
  year (`release_date`) / genre, and returns the metas. **Supersedes** the
  earlier per-user add/remove + config-prefix + dynamic-manifest direction (kept
  as a post-MVP enhancement). AIOStreams "Collections" (Jellyfin BoxSets) remain
  out of scope.
- 2026-11-16: **Architecture** — single Rust daemon (`filmfestio`):
  maintains the TMDB mirror (bootstrap + daily CDC), serves a web UI, and
  is the AIOStreams addon on one port. Supersedes the "TypeScript +
  curated JSON dataset" direction below. See
  `06_daemon_architecture.md`.
- 2026-11-16: **Addon surface** — `catalog` + `meta` only (no `stream`
  resource in v1), `tmdb:{id}` id scheme, server-side configuration (no
  per-user URL config segment), hosted as a single container on the same
  Docker network as AIOStreams. Closes open questions 2, 3, 4 below.
- 2026-11-15: **No adult content** — the main (non-adult) TMDB export is
  the only seed.
- 2026-11-15: **Data source research complete** — see `03_data_sources.md`.
  No clean live "query by (festival, year)" API exists, but **TMDB's
  `release_dates` endpoint does contain per-film festival premieres** (type 1
  "Premiere" rows, festival name in `note`, verified on Minotaur 2026) —
  there's just no filter on the note field, so a build-time scan builds the
  (film → festival, year) index. The IMDb daily dataset contains no meaningful
  festival names (verified on the same film: tt37118301). Only IMDb and TMDB
  are systems of record (Letterboxd et al. are not). Recommended direction:
  TMDB-driven build-time curation, IMDb dataset for type/runtime corroboration,
  in-repo JSON dataset, no runtime data dependency.

## Key open questions (research next)

1. **Data source** — researched (see above + `docs/03_data_sources.md`).
   Remaining sub-question: **which festivals?** (TIFF, Berlinale, Cannes,
   Sundance, smaller national ones?) Scope drives curation effort. The Film
   Circulation dataset covers 161 festivals; Letterboxd's `filmfestioival`
   account covers the big ones (Sundance, SXSW, Venice, Sydney, …).
2. ~~**Streams: yes or no?**~~ — **Decided 2026-11-16**: `catalog` required,
   `meta` optional, no `stream` resource in v1. The point is the festival shelf
   (a catalog a user can browse and watch); the detail view can be the normal
   TMDB one from the default meta addon.
3. ~~**Where to host.**~~ — **Decided 2026-11-16**: single daemon
   container, sibling service on the AIOStreams Docker network (port 7000).
   Public hosting stays an option (terminating TLS proxy in front).
4. ~~**Configuration needs.**~~ — **Decided 2026-11-16**: server-side
   config (env vars + optional TOML) in the daemon; the TMDB API key lives
   in the container environment, not in user-facing URLs.
5. **Watch state.** Nice-to-have later: let AIOStreams report which festival
   films the user has seen (the SDK `watchState` handler + `watch_state`
   manifest declaration). Stremio users would use `player`/`library`.
6. **Collections per festival.** Model each festival as a collection meta
   (`collection.items` = the films) so Jellyfin clients get a BoxSet, plus a
   per-festival catalog for browsing.

## Recommended technical direction (tentative)

*Superseded 2026-11-16 — the Rust daemon design won (see Decisions and
`06_daemon_architecture.md`). Kept for the record: the SDK's catalog
example and protocol field coverage were the reference point for the
addon surface in the final design.*

- **TypeScript** + `@aiostreams/addon-sdk` — the SDK's catalog example is
  nearly this project's skeleton; protocol fields are all typed; configure
  page, env validation, logging, and response validation come free.
- **Node 22+** runtime (Docker, `node:24-alpine` per SDK README) as a sibling
  service in the user's self-hosted AIOStreams compose project.
- Start with a **curated JSON dataset** (one file per festival), no external
  APIs — smallest path to a working, installable addon; add enrichment later.

## Sources

- Addon development guide: https://docs.aiostreams.viren070.me/guides/addon-development/
- Metadata extension: https://docs.aiostreams.viren070.me/reference/addon-protocol/metadata/
- Collections extension: https://docs.aiostreams.viren070.me/reference/addon-protocol/collections/
- SDK + catalog example: https://github.com/AIOStreams/addon-sdk
