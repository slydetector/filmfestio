# M4 (MVP) Increments — Festival Catalog Addon Surface

M4 is the AIOStreams addon surface over the existing mirror: a **static**
manifest advertising **four hardcoded festival catalogs** (Cannes, TIFF,
Berlinale, Sundance), each sliceable by **year** and **genre**. It is split
into two reviewable increments. Each is independently buildable and testable,
ends in a shippable state, and lists its own acceptance criteria (ACs). ACs cite
the milestone criteria (M4.1–M4.9, below) by number — the detail lives only
here.

**Design source:** `02_filmfest_catalog_ideas.md` (the 2026-11-19 "M4 (MVP)
surface" decision). **Not** the earlier per-user add/remove + config-prefix +
dynamic-manifest direction — that is a **post-MVP** enhancement (see the
"Deferred" note at the end), and none of it is built here.

Shared: crate `filmfest`, edition `2024`. **No new crates** — the route reuses
`axum` (already present) and reads through `sqlx` on `store.pool()`. **No schema
change**, **no new tables**, **no new build/CDC work** — the mirror + CDC from
M1–M3 already maintain `tmdb_movies` and `tmdb_releases`. The only new code is
the HTTP surface (manifest + one catalog route) and a small read/query module.

## M4 contract (milestone-level)

**Goal:** a user who cares about a festival gets a shelf of that festival's
films in AIOStreams, and can slice it by year and genre. The catalog *is* the
point; the detail view is the default TMDB addon's (this addon ships **no
`meta`**).

**Model = computed, not curated.** There is no `tmdb_festivals` index table and
no derived build. A shelf is a **direct query** over `tmdb_releases`
(`type=1` = Premiere rows) joined to `tmdb_movies`:

```sql
SELECT DISTINCT m.id, m.title, m.poster_path, m.genres, m.overview, m.runtime,
       substr(r.release_date, 1, 4) AS year
FROM tmdb_releases r JOIN tmdb_movies m ON m.id = r.movie_id
WHERE r.type = 1
  AND lower(r.note) LIKE '%' || lower(:festival) || '%'   -- the festival's search string
  AND (m.runtime IS NULL OR m.runtime >= 60)             -- default: no shorts (<60m)
  [AND substr(r.release_date,1,4) = :year]               -- `genre` extra
  [AND m.genres LIKE '%' || :genre || '%']               -- `search` extra
ORDER BY year DESC, m.title
LIMIT :page OFFSET :skip
```

- **Short films are excluded by default**: `runtime < 60` is dropped. Grounded in
  the data — ~20% of the festival premieres are shorts (Cannes 623/3177, TIFF
  757/4712, Berlin 1276/3981, Sundance 563/2603), and every row has a known
  `runtime`, so `>= 60` is exact. `IS NULL` is kept so a future film with an
  *unknown* runtime (not a known short) isn't dropped. A user-facing
  include/exclude toggle is post-MVP (there's no renderable `duration` extra).

- **The festival** is identified by the **catalog id** (hardcoded map, below).
  Each festival maps to a curated **search string** (a case-insensitive
  substring of `note`), chosen for precision (see I1).
- **Year** and **genre** are **discoverable** via the two standard extras the
  AIOStreams client renders: the **`genre` dropdown** and the **`search` box**.
  The `ExtrasSchema` in `@aiostreams/core` is `.passthrough()`, but only
  `genre` (a dropdown) and `search` (a text box) get UI — so the usable,
  discoverable filters are exactly those two, plus `skip` (pagination).
  Custom extra keys would reach the server (passthrough) but are **not**
  renderable, so we don't use them.
- **Year slicing** rides the **`genre` extra**: its `options` are the festival's
  distinct premiere years (the tmdb-addon "year catalog" pattern). The selected
  value is a `YYYY` string the route matches against `substr(r.release_date,1,4)`.
- **Genre slicing** rides the **`search` extra**: a free-text genre the route
  matches against `m.genres` (a comma-separated string, e.g.
  `Drama,Romance,Crime`) with a case-insensitive `LIKE`.
- **They combine**: the year dropdown and the genre box are independent
  predicates, so "Cannes 2026, Drama" is a single query.
- **`releaseInfo`** on each meta is the **premiere year** (`year` above) — the
  year the film is shelved under, not the film's general release date.
- **Dedup**: `DISTINCT m.id` — a film with multiple matching `type=1` release
  rows (or multiple festivals) appears once.

**The four festivals (hardcoded)** — catalog id → `note` search string:

| catalog id | name | `note` search string |
|---|---|---|
| `community.filmfest.cannes` | Cannes Film Festival | `cannes film festival` |
| `community.filmfest.tiff` | Toronto (TIFF) | `toronto` |
| `community.filmfest.berlinale` | Berlinale | `berlin` |
| `community.filmfest.sundance` | Sundance | `sundance` |

(These four are the MVP set. Adding a festival later is a one-line addition to
the map + one manifest entry — no schema, build, or CDC change.)

**Milestone acceptance criteria (the contract).** Coarse statements only —
operational detail lives in the increment ACs, which cite these by number.

- M4.1 Build clean: release build, `cargo fmt --check`, clippy `-D warnings`,
  all tests pass.
- M4.2 Manifest: a valid AIOStreams manifest advertising the four festival
  catalogs (`type: movie`), each with a `genre` extra whose `options` are that
  festival's distinct premiere years, plus a `search` extra and `skip`.
  `resources` declares `catalog` only; `idPrefixes` is `["tmdb:"]`.
- M4.3 Catalog route: `GET /catalog/movie/{id}/{extra}.json` returns
  `{ "metas": [ … ] }` for each of the four festival ids; an unknown id → `404`
  (not an empty 200).
- M4.4 Year slicing: `genre={YYYY}` restricts results to that premiere year;
  the year is taken from the matched `tmdb_releases` row, not the film's
  general `release_date`.
- M4.5 Genre slicing: `search={genre}` restricts results to films whose
  `genres` contain that genre (case-insensitive substring); year + genre
  combine into one query.
- M4.6 Pagination: `skip` offsets the result; a stable ordering
  (`year DESC, title`); the route honors a page bound.
- M4.7 Meta shape: each meta carries `id` (`tmdb:{id}`), `name`, `poster`
  (TMDB image URL), `releaseInfo` (the premiere year), and `genres`; results are
  deduped by movie id.
- M4.8 End-to-end: installed in AIOStreams, the four shelves render; selecting a
  year and a genre filters the grid; a film's `tmdb:{id}` resolves to the
  default TMDB addon's detail page.
- M4.9 Regression: the existing daemon surface (`/`, `/manifest.json` shape,
  `/healthz`, `/api/status`, `/api/runs`, `/api/log`, the `/api/actions/*`
  endpoints) is unchanged and still passes its tests; the catalog route is
  purely additive.
- M4.10 Shorts excluded by default: films with a known `runtime < 60` are
  omitted from every shelf; films with `runtime >= 60` **or** a NULL runtime are
  kept. A user-facing include/exclude toggle is post-MVP (see Deferred).

---

## I1 — Manifest (four catalogs) + catalog route (year + pagination)

**Purpose:** the addon surface, end-to-end. Replace the static stub manifest
with the four festival catalogs and implement the **single catalog route** that
answers `GET /catalog/movie/{id}/{extra}.json` with a film list, supporting
**year** slicing, **genre** filtering, and **pagination**. This is the first
thing that makes the addon installable and browsable in AIOStreams. The genre
filter (the `search` extra → `genres LIKE …`) is **active** in the I1 query;
I2 asserts it with tests and completes the four-festival + end-to-end
verification.

**Files:**
- `src/web/ui.rs` — `manifest()` → four festival catalogs (year `genre`
  options + `search` + `skip`), `resources: [catalog]`, `idPrefixes: ["tmdb:"]`,
  `logo` → `/logo.png`; the `/logo.png` route (embedded PNG).
- `src/web/catalog.rs` (new) — the festival map, the year-options query, the
  catalog query, the meta builder, and the `catalog` handler (split the path
  into id + extra, call the query, return `Json`); isolated so it is
  unit-testable against a temp store.
- `src/web/mod.rs` — register the `catalog` + `logo` routes.
- `src/config.rs` — `FILMFEST_CATALOG_PAGE_SIZE` (the page-size knob, default
  40). The year options are computed per request, so no `AppState` change.
- `assets/logo.png` — the embedded addon logo.
- `tests/catalog.rs` (new) — temp store + seed rows; assert manifest shape, the
  catalog route, year filtering, pagination, meta shape.

**Design**

- *Festival map* — `src/web/catalog.rs` owns the single source of truth:
  `enum Festival { Cannes, Tiff, Berlinale, Sundance }` with
  `fn from_catalog_id(&str) -> Option<Festival>` (match the id **suffix**
  `cannes|tiff|berlinale|sundance` — the ids are `community.filmfest.{suffix}`)
  and `fn note_search(&self) -> &str` (`"cannes film festival"`, `"toronto"`,
  `"berlin"`, `"sundance"`). An id that doesn't map → `404` (not empty).
- *Year options (manifest)* — for each festival, the `genre` extra's `options`
  are its distinct premiere years, newest first:
  `SELECT DISTINCT substr(release_date,1,4) FROM tmdb_releases
   WHERE type=1 AND lower(note) LIKE '%'||lower(:search)||'%'
   AND release_date IS NOT NULL ORDER BY 1 DESC;

   The year options are the festival's distinct premiere **years** (a film is
   listed under each year it premiered there). Short films are *not* filtered
   here — the year dropdown must list every year that has premieres, and the
   default short-exclusion lives in the catalog query (above), not the options.
  Computed **per manifest request** (four cheap `DISTINCT` queries). AIOStreams
  caches the manifest for 6 h, so this runs infrequently. (If the daemon has no
  data yet — pre-crawl — the options list is empty; the manifest still lists the
  four catalogs.)
- *Extra parsing* — the catalog URL's extra segment is a `key=value&…` string
  (the AIOStreams client builds it `URLSearchParams`-style, embedded in the path
  before `.json`). Parse it into `{ year: Option<String>, search: Option<String>,
  skip: usize }`: `year` from `genre=…`, `search` from `search=…`, `skip` from
  `skip=…` (default 0). Unknown keys ignored (passthrough). Percent-decode the
  values.
- *The query* — `catalog.rs::films(pool, festival, year, genre, skip,
  page_size) -> Result<Vec<FilmRow>, …>`: the SQL in the contract — the year
  predicate + `DISTINCT` + `ORDER BY year DESC, m.title` + `LIMIT/OFFSET`, and
  the **genre predicate is active** (`AND lower(m.genres) LIKE …`; I2 asserts it
  with tests). `page_size` comes from `FILMFEST_CATALOG_PAGE_SIZE` (default 40 —
  matches the grid's `pageSize`).
- *Meta builder* — `catalog.rs::to_metas(rows) -> Json`:
  `id = format!("tmdb:{id}")`, `name = title`,
  `poster = format!("https://image.tmdb.org/t/p/w300{poster_path}")` (omit
  `poster` when `poster_path` is null/empty), `releaseInfo = year`,
  `genres` = the `genres` CSV split on `,` (trimmed, empties dropped),
  `description = overview` (omit when empty). Return `Json({ "metas": […] })`.
- *Route registration* — `GET /catalog/movie/{*path}` (a catch-all). The
  AIOStreams URL is `{id}.json` or `{id}/{extra}.json` — the `.json` sits in the
  same segment as the id/extra, which `matchit` can't express as
  `{param}.json`, so the whole tail is captured and split by hand
  (`split_catalog_path`), handling both the client shape (`{id}.json/{extra}`)
  and the test shape (`{id}/{extra}.json`). No `:cfg?` prefix (the MVP has no
  per-user config).

**Acceptance criteria**

- I1.1 The manifest lists exactly the four festival catalogs (`type: movie`),
  each with a `genre` extra whose `options` are that festival's distinct
  premiere years (newest first, from a seeded temp store), plus a `search` and
  `skip` extra; `resources` is `[catalog]`; `idPrefixes` is `["tmdb:"]`.
  *(M4.2)*
- I1.2 `GET /catalog/movie/community.filmfest.cannes.json` (no extra) over a
  seeded store returns `{ "metas": […] }` with the festival's `type=1`
  premiere films, deduped by id, ordered `year DESC, title`. *(M4.3, M4.7)*
- I1.3 `GET /catalog/movie/{unknown}.json` (an id that is not one of the four)
  → `404`. *(M4.3)*
- I1.4 `…/cannes/genre=2026.json` returns only films whose matched release
  `year = 2026` (the release row's year, not the film's general
  `release_date`). *(M4.4)*
- I1.5 `…/cannes/genre=2026&skip=40.json` returns the second page of 2026 (the
  first 40 are excluded), same ordering. *(M4.6)*
- I1.6 Meta shape: a meta has `id` = `tmdb:{id}`, `name`, a `poster` URL built
  from `poster_path`, `releaseInfo` = the premiere year, and `genres` (split
  CSV); a film with no `poster_path` omits `poster`. *(M4.7)*
- I1.7 Shorts excluded by default: a seeded store with a `runtime=40` film and
  a `runtime=120` film (same festival/year) returns only the 120-min film; a
  NULL-runtime film is kept. *(M4.10)*
- I1.8 Regression: the existing routes (`/`, `/manifest.json`, `/healthz`,
  `/api/*`) and their tests are unchanged and pass. *(M4.9)*

---

## I2 — Genre slicing + full four-festival verification + end-to-end

**Purpose:** complete the slicing story and prove the whole thing in a real
client. The genre filter (the `search` extra → `genres LIKE …`) is **already
active** in the I1 query, so I2 adds the **tests** for the genre filter and the
year + genre **combination**, (2) verifies **all four** festivals return correct
films (not just Cannes), and (3) the end-to-end AIOStreams install/browse/filter
check (a manual AC). M4 complete.

**Files:**
- `src/web/catalog.rs` — enable/assert the genre predicate; the combined
  year+genre query path.
- `tests/catalog.rs` — extend: genre filter, year+genre combine, per-festival
  (tiff/berlinale/sundance) correctness, a multi-festival dedup case (a film
  that premiered at two of the four festivals appears once per shelf).
- `README.md` — the M4 section (install URL, browse, filter, the per-AC
  commands).

**Design**

- *Genre predicate* — the `search` extra value is a free-text genre. The route
  adds `AND m.genres LIKE '%' || lower(:genre) || '%'` (case-insensitive
  substring on the comma-separated `genres` column). A film's `genres` of
  `Drama,Romance` matches `drama`, `Drama`, `romance`. (Substrings can over-match
  — e.g. `war` in `War, Action` — acceptable for an MVP free-text box; the
  `search` field is inherently free-form.)
- *Combined query* — year and genre are independent `AND` predicates; a request
  with both applies both (e.g. `genre=2026&search=drama` → 2026 dramas).
- *Per-festival verification* — seed one film per festival (distinct `note`
  strings matching each search string) + one film matching two of them; assert
  each shelf returns its film(s) and the shared film appears once.
- *Ordering/pagination* — unchanged from I1 (`year DESC, title`, `LIMIT/OFFSET`).

**Acceptance criteria**

- I2.1 `…/cannes/search=drama.json` returns only films whose `genres` include
  `drama` (case-insensitive). *(M4.5)*
- I2.2 `…/cannes/genre=2026&search=drama.json` returns only 2026 films **and**
  only dramas (both predicates applied). *(M4.5)*
- I2.3 Each of the four festivals (`cannes`, `tiff`, `berlinale`, `sundance`)
  over a seeded store returns its festival's films and none of the others; a film
  whose `type=1` note matches two of the four appears once in each matching
  shelf (dedup within a shelf). *(M4.3, M4.7)*
- I2.4 End-to-end (manual, recorded in README): with a seeded/real mirror,
  `filmfestd` running, install `http://<host>:<port>/manifest.json` in
  AIOStreams; the four festival shelves appear under Discover; selecting a year
  filters the grid; entering a genre filters further; opening a film lands on
  the default TMDB addon's detail page (the `tmdb:{id}` prefix resolves).
  *(M4.8)*
- I2.5 Full M4 pass: every M4 criterion re-verified (README lists the exact
  command per criterion). *(M4.1, M4.9)*

---

## Definition of done (applies to every increment)

- `make check` (fmt check + clippy `-D warnings` + all tests) passes at each
  increment's merge; no `unwrap()`/`expect()` outside tests (except the
  established `Mutex::lock()` and closed-store `expect`, per M1/M2).
- Public items in the lib carry doc comments; new errors are `thiserror` types
  with a human-readable message.
- Every AC above has a corresponding automated test, or is explicitly a manual
  check recorded in the README with the exact commands.
- No dead code carried forward.
- **Read-only** on the data: the catalog route never writes to the store (it is
  a pure read over `tmdb_releases`/`tmdb_movies`); the M2 streaming invariant
  still holds (the per-request result is bounded by `page_size`, and the query
  is a bounded index/scan, not a full-corpus materialization).

---

## Deferred (post-MVP, out of scope for M4)

Recorded here so the next milestone can pick it up without re-research:

- **Per-user festival set** (add/remove), via the AIOStreams **config path
  prefix** (lz-string JSON) + a **dynamic manifest** (one shelf per added
  festival) + a **configure page** (search `note` to find a festival). This is
  the pre-MVP direction that was deliberately set aside for the MVP.
- **`meta` resource** (a festival-specific detail field, merged with the
  default TMDB meta).
- **`recent-premieres`** catalog and **`stream`** resource.
- **Free-form festival search** as a first-class surface (the MVP fixes the
  festival set; free-form is part of the per-user-set work above).
- **Cleaner per-festival matching** (include/exclude rule sets to drop e.g.
  "Cannes Lions" / "Canneseries" / "Marché du Film" from the bare `cannes`
  match) — the MVP uses a single precision-tuned substring per festival.
- **Short-film toggle**: shorts (`runtime < 60`) are excluded **by default** in
  M4. A user-facing include/exclude switch (e.g. a `duration` extra) is
  post-MVP — the client only renders `genre` (dropdown) + `search` (box), so a
  toggle needs a renderable extra or a manifest-level switch.
