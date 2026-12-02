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

**Surface = built-in four + per-user shelves.** The manifest always serves the
built-in four festival catalogs (Cannes, TIFF, Berlinale, Sundance). On top of
that, each user can define **any number of their own shelves**, each a
release-`note` search term with a name — via the AIOStreams **per-user config**
(the `/{config}/` path prefix, base64url no-pad JSON; see `01_addon_sdk.md`).
The manifest is therefore **dynamic** (a function of the config). The catalog
*query model* below is unchanged — a shelf (built-in or user) is the same
direct query, just with a different `note` search string. See I2/I3.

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

## I2 — Per-user config: token → stored config, dynamic manifest + catalog-by-shelf

**Purpose:** make the manifest and catalogs per-user. Each user's config (their
shelves) is **stored server-side** in the daemon's DB (`user_configs` table),
keyed by a **short random token**. The install URL carries just the token
(`/{token}/manifest.json`, `/{token}/catalog/…`) — *not* the config — so the
URL stays short and **stable** no matter how many shelves there are. The
manifest is built from the token's config: the **built-in four** festival
shelves (always present) plus one shelf per stored entry. A request with **no**
token prefix serves the built-in four only.

**Why stateful (token), not stateless (config in the URL):** the ecosystem norm
is stateless (base64 JSON in the URL — 58/94 AIOStreams presets; Torrentio uses
URL-encoded key/value), but a stateless URL *changes on every edit*, forcing the
user to copy/paste a new URL into AIOStreams each time. With a stable token, the
install URL is copied **once**; later edits update the row in place and
AIOStreams picks them up on its manifest re-poll. AIOMetadata is the proven
stateful precedent (UUID/alias → DB). See `01_addon_sdk.md`.

**Config schema** (stored in `user_configs.config_json`)

```json
{ "shelves": [ { "id": "a1b2c3", "name": "Venice", "search": "venice film festival" } ] }
```
- `shelves` — the user's shelves (any number). Each: `id` (a stable token — the
  catalog id suffix; stable across reorders so AIOStreams' per-id cache stays
  valid), `name` (display name), `search` (the release-`note` term, same match
  as the built-ins).
- The built-in four (Cannes, TIFF, Berlinale, Sundance) are **implicit** —
  never in the config, always in the manifest.

**Catalog id scheme**
- Built-in: `community.filmfest.{suffix}` (`cannes|tiff|berlinale|sundance`).
- User: `community.filmfest.{id}` (the entry's `id`).

**Files**
- `migrations/0002_user_configs.sql` — the `user_configs` table (`token` PK,
  `config_json`, `created_at`, `updated_at`).
- `src/store/mod.rs` — `get_user_config_json(token)` (read the row's JSON by
  token). (The write path — create/update/delete through the writer task — is
  I3, with the configure page.)
- `src/web/catalog.rs` — `UserConfig`/`Shelf` types; `load_user_config(token)`
  (fetch + parse the stored JSON); the manifest builder takes the config
  (built-in four + user shelves); the catalog route resolves shelf id → search
  term.
- `src/web/mod.rs` — the manifest + catalog routes accept an optional
  `{token}/` prefix; the handlers look the token up in the DB.
- `tests/catalog.rs` — dynamic manifest (built-in four + user shelves),
  catalog-by-shelf (built-in + user search term), unknown token → built-in four.

**Design**

- *Token lookup* — the first path segment is a **token** (the `user_configs`
  PK). `get_user_config_json(token)` returns the row's `config_json`, or `None`
  for an unknown token. `load_user_config` parses the JSON into a `UserConfig`;
  unknown token / bad JSON → an empty config (the built-in four only), never a
  500.
- *Dynamic manifest* — `manifest_catalogs(pool, page_size, config)`: the
  built-in four (year options from the mirror, as now) **plus** one catalog per
  `config.shelves` entry (`id: community.filmfest.{id}`, `name: entry.name`,
  the same `genre`/`search`/`skip` extras; a user shelf's `genre` options are
  the premiere years of its `search` term's films).
- *Catalog-by-shelf* — `catalog_core` resolves the id: built-in suffix →
  `Festival::note_search()`; user id → look up `config.shelves` by `id` →
  `entry.search`. Then the existing `films()` query with that search term.
  Unknown id (neither built-in nor in the config) → 404.
- *Stable token on edit* (I3) — saving changes to an existing config updates the
  row **in place** (same token); only a new config gets a new token. The install
  URL is therefore stable for the life of the config.

**Acceptance criteria**

- I2.1 A request with **no** token prefix serves the built-in four catalogs
  (the current behavior) — back-compat. *(M4.2)*
- I2.2 `GET /{token}/manifest.json` for a stored config serves the built-in four
  **plus** one catalog per `shelves` entry, each with
  `id: community.filmfest.{id}` and `name` from the entry. *(M4.2)*
- I2.3 An **unknown token** (`/{token}/manifest.json` with no such row) serves the
  built-in four only (no 500). Bad `config_json` (valid token, malformed JSON)
  → built-in four only. *(new)*
- I2.4 `GET /{token}/catalog/movie/community.filmfest.{id}.json` (where `{id}` is
  a **shelf id** in the stored config) returns the films matching that shelf's
  `search` term (the same query as the built-ins, with the shelf's term).
  *(M4.3)*
- I2.5 A catalog id whose suffix is neither a built-in festival nor a shelf id in
  the stored config → 404. *(M4.3)*
- I2.6 A built-in shelf resolves via the token-prefixed URL the same as without
  the prefix (`/{token}/catalog/movie/community.filmfest.cannes.json` works
  identically). *(M4.3)*

---

## I3 — Preview endpoint + configure page (try-out + name-it)

**Purpose:** the interactive configure experience. A read-only **preview
endpoint** lets a user "try out" a search term (see what it returns before
saving it), and a **custom `/configure` page** lets them name the result into a
shelf, manage shelves, and copy the per-user install URL.

**Files**
- `src/web/catalog.rs` — `GET /api/search?note=<term>&limit=<n>` →
  `{ count, films: […] }` (the preview; a raw term, not a saved shelf id). A
  `count_films()` query (the total matches) + the existing `films()` query (the
  first `limit`, shorts excluded as in the catalog).
- `src/store/mod.rs` + `src/store/writer.rs` — the config **write path**: a
  single `save_user_config(token, config_json)` store method, dispatched through
  the writer task via `WriteJob::SaveUserConfig` (`token` of `None` → generate a
  short token and insert; `Some(token)` → upsert **in place**, so the token —
  and the install URL — is stable across edits).
- `src/web/api.rs` — `POST /api/config` (body: `{ token?, shelves }`) → saves via
  the writer, returns `{ token, install_url, configure_url }`; and
  `GET /api/config?token=…` → `{ token, shelves }` (the configure page loads an
  existing config this way).
- `src/web/ui.rs` + `assets/configure.html` — the `/configure` page (single
  embedded HTML/JS, no external assets): at `/{token}/configure` it loads that
  token's shelves; a search box → live preview (poster grid + count) → "name it
  & add" → manage (remove) shelves → **Save** (POST `/api/config`) → shows the
  install URL (`/{token}/manifest.json`) + configure URL
  (`/{token}/configure`).
- `tests/catalog.rs` — preview endpoint (term → count + films; empty term;
  cap); the configure page (200 HTML); the save endpoint (create → token +
  stored; update → same token + the manifest reflects the change).

**Design**

- *Preview endpoint* — `GET /api/search?note=<term>&limit=<n>` (default
  `limit` ~20): runs the `films()` query with the raw `note` term (no year /
  genre / shelf), returns `{ count: <total matches>, films: [first <limit>
  metas], notes: [{ note, count }] }`. Read-only. The `count` lets the user
  judge a term; the `films` (poster grid) is the live preview; the `notes`
  (the distinct release notes the term matched, each with its film count,
  most-films-first) is the "what am I matching" breakdown — a `LIKE %term%`
  can hit several notes (e.g. `venice` → "Venice Film Festival" + "Venice
  Days"), so the table shows exactly what the term is catching and how much of
  each. CORS `*` (same as the other routes).
- *Save endpoint* — `POST /api/config` with `{ token?, shelves }`. No `token` →
  the writer generates a short random token and inserts a new `user_configs`
  row; a `token` → updates that row **in place** (stable token). Replies with
  `{ token, install_url, configure_url }`. Writes go through the single writer
  task (a `WriteJob::SaveUserConfig`), consistent with the rest of the daemon.
- *External base URL (reverse proxy)* — the `install_url` / `configure_url` (and
  the manifest `logo`) are built from the **external base URL**: `FILMFEST_BASE_URL`
  when set (the address the user's browser reaches — an HTTPS host, a different
  port, or a path prefix like `…/filmfest`), else `http://{host}:{port}` (direct
  access). A trailing slash is trimmed. Without it, a reverse-proxied install
  URL would point at the daemon's bind address, not the public one.
- *Configure page* — a single embedded HTML page, served at `/configure` (new)
  and `/{token}/configure` (edit an existing one). It: lists the built-in four
  (read-only); at `/{token}/configure`, loads that token's shelves (a
  `GET /api/config?token=…` read); a search box → calls `/api/search?note=…` →
  renders the preview (posters + count); a "name it" field → on **Save**, POSTs
  the shelves to `/api/config` (create or update-in-place) and shows the
  resulting install URL (`/{token}/manifest.json`) + configure URL
  (`/{token}/configure`); remove a shelf → drops it and re-Saves; a
  copy-install-URL button. The page generates shelf `id` tokens client-side (a
  short random string) so shelf ids are stable and unique. Removing a shelf
  re-Saves the config without it (a config is never deleted in M4 — removing the
  last shelf just yields an empty config, which still serves the built-in four).
  The **install URL is copied once** (on first save); later edits keep the same
  token, so AIOStreams picks up changes on its manifest re-poll with no re-copy.

**Acceptance criteria**

- I3.1 `GET /api/search?note=<term>` returns `{ count, films, notes }` where
  `count` is the total matches, `films` is the first `limit` metas (same meta
  shape as the catalog), and `notes` is the distinct matched notes (each with
  its film count) ordered by count DESC. *(new)*
- I3.2 `GET /api/search` with an empty / absent `note` → `{ count: 0, films: [] }`
  (no 500). *(new)*
- I3.3 The `limit` param caps `films` (a term with >limit matches returns
  `limit` films + the full `count`). *(new)*
- I3.4 `/configure` serves the page (200, HTML). *(new)*
- I3.5 End-to-end (manual, README): open `/configure`, try a term, see the
  preview, name it, Save, copy the install URL, install it in AIOStreams → the
  new shelf appears and filters correctly; the built-in four are still there.
  Edit a shelf later via `/{token}/configure` → the same install URL reflects
  the change (no re-copy). *(M4.8)*
- I3.6 `POST /api/config` with no `token` creates a config and returns a new
  `{ token, install_url, configure_url }`; the token is short and the config is
  stored (a subsequent `GET /{token}/manifest.json` serves it). *(new)*
- I3.7 `POST /api/config` with an existing `token` updates the row **in place**
  (the same token is returned); the install URL is unchanged. *(new)*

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

- **`meta` resource** (a festival-specific detail field, merged with the
  default TMDB meta).
- **`recent-premieres`** catalog and **`stream`** resource.
- **Cleaner per-festival matching** (include/exclude rule sets to drop e.g.
  "Cannes Lions" / "Canneseries" / "Marché du Film" from the bare `cannes`
  match) — the MVP uses a single precision-tuned substring per festival.
- **Short-film toggle**: shorts (`runtime < 60`) are excluded **by default** in
  M4. A user-facing include/exclude switch (e.g. a `duration` extra) is
  post-MVP — the client only renders `genre` (dropdown) + `search` (box), so a
  toggle needs a renderable extra or a manifest-level switch.
