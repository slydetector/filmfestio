# Data Sources — Film Festival Catalogs

Research into where "film → (festival, year, feature/short)" data can come
from, evaluated against the query shape we want:

```
films = query(festival=<name>, year=<edition year>, film_type=<feature|short>)
```

*Researched 2026-11-15. Verification done via live API/scrape tests where noted.*

## TL;DR verdict

| Source | Queryable by (fest, year)? | Feature/short split? | Access | Verdict |
| --- | --- | --- | --- | --- |
| TMDB | Partially — per-title festival premieres in `release_dates` (type 1, note = festival name), **no query filter on note** | Yes (runtime) | Official API | Viable primary source with a scan strategy; see below |
| IMDb daily dataset | **No** — festival names not in the TSVs (only sparse AKAs notes; verified for Minotaur 2026) | Yes (`titleType`) | Daily download, non-commercial | Not directly; useful for id/runtime lookup |
| IMDb event pages (web) | Partially — per-festival/per-year event pages | No | Scrape (bot-protected) | Possible scrape target |
| Letterboxd lists | Partially — curated per-fest/per-year lists | Yes (list sections + short-film genre) | Unofficial JSON endpoint (Cloudflare-protected) | Not a system of record (per user); fallback/corroboration only |
| **Wikidata (P5072)** | **Yes** — real SPARQL query by festival + year | Yes (instance of "short film") | Open SPARQL endpoint | Queryable but coverage is sparse/curated |
| **Film Circulation (Zenodo)** | **Yes** — CSV with fest, section, edition year, length class | Yes (length categorization) | One-off CC-BY-4.0 download | Best fit for a curated v1 catalog |

No single source is a perfect "live queryable by (fest, year, type)" API.
The realistic architecture is **a curated dataset (one-off download or
hand-built) stored in the addon, enriched with TMDB for posters/descriptions** —
which matches the SDK catalog example's pattern (module-level data, no live
dependency).

## TMDB — festival data lives in `release_dates`

*Corrected 2026-11-15 after user pointed out the Minotaur (2026) releases page.
My earlier "no festival field at all" claim was wrong — I had only checked the
movie detail object and discover filters.*

The movie detail object has no festival field, **but the `release_dates`
endpoint does**: `GET /movie/{movie_id}/release_dates` (also available via
`append_to_response=release_dates`) returns per-country release entries with
`date`, `certification`, `type`, and `note`. Festival screenings are recorded
as **type 1 = "Premiere"** rows with the festival name in `note`:

TMDB release types (official docs):

| Type | Release |
| --- | --- |
| 1 | Premiere |
| 2 | Theatrical (limited) |
| 3 | Theatrical |
| 4 | Digital |
| 5 | Physical |
| 6 | TV |

TMDB Movie Bible (Release Dates → Type): *"A premiere screening can take the
form of a festival screening (e.g. TIFF) or a premiere event …"*; certification
is left blank for festival premieres.

Verified on the rendered releases page for **Minotaur (2026)**
(https://www.themoviedb.org/movie/848700-minotaure/releases): ~50 Premiere
rows, e.g. `09/04/2026 — Telluride Film Festival`, `05/20/2026 — Cannes Film
Festival`, `09/15/2026 — Toronto International Film Festival`,
`10/03/2026 — New York Film Festival`, `11/06/2026 — Tallinn Black Nights
Film Festival`… One row can list multiple festivals, slash-separated
(`Aspen Film Festival / Beyond Fest`).

### Queryability caveats

Verified 2026-11-15 with the user's API key: `GET /3/movie/848700?append_to_response=release_dates` returns 94 type-1 rows for Minotaur (2026), each with `release_date` (ISO 8601, e.g. `2026-09-15T00:00:00.000Z`), `note`, optional `certification`, `descriptors`. Raw JSON kept in `tmp/tmdb_848700_full.json`; clean table in `tmp/tmdb_848700_premieres.md`.

- **There is no filter on the `note` field.** `/discover/movie` supports
  `with_release_type=1` (titles that *have* a premiere row), release date
  ranges, genres, runtime, etc. — but you cannot ask "all films whose premiere
  note mentions Toronto International Film Festival".
- So "query by (festival, year)" requires a **scan strategy**: iterate
candidate titles (e.g. discover by year/genre/runtime), fetch their
  `release_dates`, and match festival names in `note`. That is an offline
  index-build, not a live query — which fits our build-time curation model.
### Endpoint survey: SEARCH, FIND, KEYWORDS, LISTS (current docs, verified live 2026-11-15)

Inputs of every relevant v3 endpoint, from the live reference today:

**SEARCH** — all name/title searches; 20/page, max 1000 pages:

| Endpoint | Inputs |
| --- | --- |
| `GET /3/search/movie` | `query` (required, matches original/translated/alt titles), `include_adult`, `language`, `primary_release_year`, `page`, `region`, `year` — **no facet filters at all** (no release type, keywords, genres) |
| `GET /3/search/multi` | `query` (required), `include_adult`, `language`, `page` — movies + TV + people |
| `GET /3/search/keyword` | `query` (keyword name) — live test: "cannes film festival" → id 366594, "sundance film festival" → 368640, "locarno film festival" → 378388, generic "film festival" → 314753 |
| `GET /3/search/{collection,company,person,tv}` | analogous name searches |

**FIND** — external-ID bridge:

`GET /3/find/{external_id}?external_source=…` (both required). Supported
sources: IMDb (movie/tv/person/episode), Facebook, Instagram, TheTVDB, TikTok,
Twitter, **Wikidata (movie/tv/season/episode/person)**, YouTube.

- Live: `find/tt37118301?external_source=imdb_id` → `848700 Minotaur`.
- Live: `find/Q26698156?external_source=wikidata_id` → `399055 The Shape of Water`.
- **This is the glue:** any (film → festival) source that yields IMDb tconsts
  (IMDb dataset, Film Circulation) or Wikidata QIDs (P5072 SPARQL) resolves
  to full TMDB catalog data via one `find` call per film.

**KEYWORDS**:

| Endpoint | Inputs | Status |
| --- | --- | --- |
| `GET /3/keyword/{keyword_id}` | id | current — name only |
| `GET /3/keyword/{keyword_id}/movies` | id, `include_adult`, `language`, `page` | **deprecated** — use discover `with_keywords` |
| `GET /3/search/keyword` | `query` | current |

Live test via `discover/movie?with_keywords=…`: festival keywords exist but
tagging is sparse and thematic ("cannes film festival" → **4** movies,
"sundance film festival" → **2**, "locarno" → **1**, "film festival" → 83).
**Dead end as a festival facet.**

**LISTS** (user-created, up to 10,000 items):

| Endpoint | Inputs |
| --- | --- |
| `GET /3/list/{list_id}` | `list_id` (required), `language`, `page` — 20 items/page |
| `GET /3/movie/{movie_id}/lists` | movie id — "what lists contain this film" |

Live: `movie/848700/lists` → **17 lists**, incl. "Cannes 2026 Competition"
(8711551), "Cannes Grand Prix Winners" (8708297), "Cannes Film Festival"
(8672806), "Every MUBI Film", "2026 Releases". So curated festival programs
do live in TMDB lists — queryable by list id, but (a) there is no list-name
search endpoint, so ids must be discovered manually/elsewhere, and (b) lists
are user-maintained, not a system of record. Good complement to the
release_dates scan (can cover whole programs incl. shorts), not a replacement.

**Lists verified in depth (2026-11-15):**

- Each list has a unique integer `list_id`; one list can map to a single
  festival + section + year. Verified:
  - `8711551` "Cannes 2026 Competition" — 24 films, 2 pages
  - `8708297` "Cannes Grand Prix Winners" — 4 pages (all-time winners)
  - `8672806` "Cannes Film Festival" — 3 pages
- `GET /3/list/{list_id}` returns all contents: 20 items/page, up to 10,000
  items; each item is a standard compact movie object (id, title,
  original_language, release_date, poster/backdrop, overview, genre_ids,
  votes). Full dump of 8711551 kept in `tmp/list_8711551_cannes2026.txt`.
- Caveats: the festival mapping lives only in the free-text list *name* (no
  machine-readable festival field; description was empty); lists can be
  renamed, trimmed, or deleted by their owners; coverage depends on someone
  having curated the list for that fest/section/year.
- List-id discovery via API: the inverse endpoint `movie/{id}/lists` is the
  only way — seed with any film known to be in the program, harvest list ids.
  (The website has **no** list search either — the search page has tabs for
  movies/TV/people/collections/companies/keywords/networks/awards, no lists.)

**Website starting points for lists (verified 2026-11-15):**

- There is no lists hub (`/lists` → 404) and no lists tab in site search.
- **User profile lists page** is the de facto browser:
  `https://www.themoviedb.org/u/{username}/lists` — e.g.
  `/u/d.rad.nzl/lists` shows "Cannes 2026 Competition" (24 items, →
  `/list/8711551-cannes-2026-competition`) and "Cannes 2025 Official
  Selection" (13 items, → `/list/8711453-cannes-2025-official-selection`).
- Direct list page: `https://www.themoviedb.org/list/{list_id}` (redirects
  to the slug form `/list/{id}-{slug}`).
- So the discovery loop is: `movie/{id}/lists` (API) or a list page's
  "created by" (site) → username → `/u/{username}/lists` → list ids.

**API docs (current):**

- List details `GET /3/list/{list_id}`:
  https://developer.themoviedb.org/reference/list-details
- Movie's lists `GET /3/movie/{movie_id}/lists`:
  https://developer.themoviedb.org/reference/movie-lists
- Create list `POST /3/list`:
  https://developer.themoviedb.org/reference/list-create

### Is "festival name → films" a supported query shape? No (verified 2026-11-15 against live docs)

Checked the *current* official API surface, not training data:

- **v3** (full endpoint list on the live reference sidebar): DISCOVER
  (movie/tv), SEARCH, FIND, TRENDING, MOVIES (incl. Release Dates), KEYWORDS,
  LISTS, … — no festivals endpoint or parameter anywhere. The only
  festival-adjacent filter is `discover/movie?with_release_type=1` (titles
  that have a Premiere row); `note` is not queryable. (Oddity: a "Screened
  Theatrically" list endpoint exists for **TV series** only.)
- **v4** (live reference): AUTH + LISTS/account only — no search or
  discovery at all. (v3 keys don't authenticate v4; v4 wants its own tokens.)
- **GraphQL**: docs page shows "No Schema Available"; no public endpoint found
  (`api.themoviedb.org/graphql` → 404). Not a usable surface today.
- No `/festivals` hub on themoviedb.org (404).

**The supported shape is a two-stage scan:**

1. Narrow candidates: `GET /3/discover/movie?with_release_type=1&
   release_date.gte=…&release_date.lte=…` (plus optional
   `primary_release_year`, `with_genres`, `with_runtime.gte/lte`).
2. Per candidate: `GET /3/movie/{id}` (append `release_dates` and any other
   catalog fields in one call) → keep titles whose type-1 row's `note` names
   the target festival (client-side free-text match).

Measured cost (2026-11-15, user's key):

| Query | total_results |
| --- | --- |
| `with_release_type=1&primary_release_year=2026` | 20,001 (TMDB's 1000-page cap — always add a date window) |
| any release row, Sept–Nov 2026 window | 20,001 (capped) |
| `with_release_type=1&release_date.gte=2026-09-01&lte=2026-11-30` | **10,478** (premiere filter ≈ 2× selectivity in the window) |

DISCOVER poked thoroughly:

- Result rows are flat — 17 fields (id, title, poster/backdrop paths,
  overview, release_date (primary), genre_ids, vote_*, popularity, …).
  **No release rows, no notes, no types** — per-film detail calls are
  mandatory for note matching.
- `append_to_response` is **silently ignored** by discover (no error, no
  fields) — it only works on the detail endpoints.

So one festival-season scan ≈ 10k detail calls. With the default developer
rate limit (~100 req/10 min) that's ~17 h one-off; trivially cacheable since
festival programs change slowly — re-scan incrementally (only new/changed
dates) on a schedule.

- Free-text matching hazards: name variants (TIFF vs Toronto International
  Film Festival), multiple festivals per row (split on ` / `), missing entries
  (TMDB is crowdsourced; not every screening is entered), notes edited over
time.
- **Use for**: the (film → festivals, dates) mapping itself; plus posters,
  overviews, cast/crew, ratings, runtime (feature vs short), `imdb_id`
  cross-referencing.
- Sources:
  - Release dates endpoint + type table: https://developer.themoviedb.org/reference/movie-release-dates
  - Release types (same table, v4 docs): https://developer.themoviedb.org/docs/region-support
  - Movie Bible (Premiere = festival screening, note semantics): https://www.themoviedb.org/bible/movie/59f3b16d9251414f20000009
  - Discover filters: https://developer.themoviedb.org/reference/discover-movie
  - Raw JSON verified (see above); TMDB API key available in the session.
  - Cross-check: TMDB runtime 142 min vs IMDb 135 min for the same title
    (tt37118301) — runtime disagrees between systems of record; treat as
    approximate.

### Kaggle v11 CSV: download & cross-check (done 2026-11-15)

- **Downloads without login:** `curl -L -o v11.zip "https://www.kaggle.com/api/v1/datasets/download/asaniczka/tmdb-movies-dataset-2023-930k-movies"`
  (271 MB zip → 677 MB CSV). Saved: `tmp/tmdb_v11_kaggle.csv`.
- Cross-checked against today's official export (int-normalized ids):
  - v11 has **1,537,358** unique ids vs official's 1,275,981.
  - 262,663 ids in v11 but not in the official main export — dominated by
    the **151,910 adult titles** (official main file excludes all adult)
    plus deleted/merged junk entries.
  - Only **1,286** ids in the official export are missing from v11 — the
    newest titles created since the snapshot (ids ~1.82M+). So the CSV is
    a near-complete snapshot, a day or two behind, a *superset* of the
    official main export.
- Bottom line: the Kaggle CSV ≈ full base-metadata snapshot (incl. adult +
  junk), official daily export = clean active non-adult ID list. Neither
  has `release_dates` notes — festival premieres still require per-movie
  API calls.

### How was the Kaggle CSV built? (FOUND — full source extracted 2026-11-15)

The dataset card documents nothing (marketing paragraph + task ideas, zero
attached notebooks, author profile links no pipeline; the older copy of the
identical file `zerberus10288/tmdb-movie-dataset` says "No description
available"). **But the builder is a scheduled Kaggle notebook, and its
source is public:**

**`https://www.kaggle.com/code/asaniczka/tmdb-movies-daily-updates`**
(Apache-2.0, "Scheduled" tag, **version 1113 of 1115** — run ~1115 times).
Cell source extracted from the last successful run's artifact
(`__results__.html` on kaggleusercontent — saved locally as
`tmp/notebook_extracted.txt`).

#### The pipeline (verified from source)

1. **Kaggle Secrets** holds `tmdb_key` (API token), `kaggle_username`,
   `kaggle_apikey` (for the upload step).
2. **Incremental ID-range crawl** — not a full re-crawl:
   - `get_latest()`: `GET /3/movie/latest` → newest movie id (500 retries).
   - `get_oldest()`: max `id` in yesterday's CSV (read from Kaggle input).
   - `movie_ids_list = list(range(oldest, latest))` → crawl every id in
     that range (404s for gaps are tolerated and skipped).
3. **Per id: 2 API calls** (`ThreadPoolExecutor(max_workers=5)`, `time.sleep(0.2)`
   per request, retry on 5xx/429):
   - `GET /3/movie/{id}?language=en-US`
   - `GET /3/movie/{id}/keywords` → flattened to comma-joined string
   - one ndjson file per movie in `temp_movies/`; a
     `completed_movie_ids.txt` tracker (only useful for a from-zero run).
4. **Merge**: new-day ndjson → format into exactly the 24-column schema
   (genres/companies/countries/spoken_languages → comma-joined strings,
   missing `release_date` → `1500-01-01` → NA, dedupe by id keeping the
   OLD row), `pd.concat([old_df, new_df])`, **sort by `vote_count` desc**,
   write `TMDB_movie_dataset_v11.csv` (QUOTE_ALL).
5. **Upload**: `kaggle datasets version -p ... -m '{date} Update' -r zip`
   → new daily dataset version.

#### Consequences (now sourced, not inferred)

- **`release_dates` is never fetched** — only the movie detail object +
  keywords. Festival premiere notes are structurally absent, same as
  everything else.
- **Movies are never updated after first crawl**: the merge dedupes by id
  keeping the old row, and each run only covers *new* id ranges. Every
  row is a snapshot from the day its id first appeared — stale
  vote_average/overview/etc. for older titles.
- **Adult titles are included** (id-range crawl doesn't filter), matching
  the 151,910 adult rows we counted.
- Rate: 5 workers × 0.2s sleep → ~25 req/s ceiling; typical daily
  increment (a few hundred ids) finishes in ~3-4 min (observed 3m32s).
- **The pipeline is currently broken** (as of 2026-11-15): runs 1114/1115
  failed in ~18s — `kaggle_secrets.get_secret("kaggle_apikey")` now
  raises `HTTP 404` from the Secrets service, so the notebook dies before
  any crawling. Last successful run ~3 days ago ("Updated 3 days ago" on
  the dataset page); the Nov 13 CSV in our download is the newest.
  (Author's own notebook comment: "the code is overly complex, can be
  simplified a lot 😅".)

#### Is the staleness called out anywhere? Yes — by the author

The dataset's Discussion board (20 topics) contains the exact complaint,
**"Release status not updated after October 2023"** (Gibson Corcoran, 2y
ago: many released films "don't appear as such in the dataset"). The
author's reply (verbatim):

> "Yes, that is a side effect. They get added to the dataset on the first
> day the movie is seen, after that they don't get updated. If you want
> updated data, you'll have to reconstruct the dataset using TMDB API"

Other related threads: "Many rows with duplicate IDs" (Craig Weber —
0 replies, unanswered; our cross-check found 1,407 duplicate ids among
1,538,765 rows, so it's real), "popularity" (what scale? — 0 replies),
"TMDB API 500 Pages" (5 comments on 5xx handling). The 89 notebook
comments (sampled ~40) are all upvote-exchanges — no technical complaints
there. Reddit threads (r/movies 1l9hruj, r/DataHoarder 1mqe4fr) just
recommend the dataset; nobody flags staleness.

#### Empirical proof of "birth snapshot" semantics (checked 2026-11-15)

| title (id) | CSV value (frozen) | Live API 2026-11-15 |
| --- | --- | --- |
| Oppenheimer (872585) | 8.256 / 3,766 votes / pop 463 (≈Jul 2023) | 8.023 / 12,920 votes / pop 35 |
| Dune: Part Two (693134) | **status='Post Production'**, 0 votes | status='Released', 8.1 / 8,985 votes |

Every row is a snapshot from the day its id first entered the crawl
range. "Updated Daily" on the card refers only to *coverage* (new ids),
not data freshness.

#### Do downstream datasets fix this? No

- `alanvourch/tmdb-movies-daily-updates` (960k movies): a **one-off
  enrichment** of asaniczka's base (dated manual updates: IMDb ratings
  30 Jul 2024, posters 12 Oct 2024, MPAA, cast/crew) — same frozen base,
  no refresh loop.
- `ggtejas/tmdb-imdb-merged-movies-dataset`: one-off TMDB+IMDb merge.
- Stremio/Kodi add-on users of the sister TV dataset only need the
  (stable) IMDb↔TMDB id mapping — staleness doesn't matter to them.
- `populate-movies` (GitHub) re-crawls the API each run, so its output is
  a fresh snapshot — but it's a self-run pipeline, not a hosted dataset.

#### Downstream users of this dataset (found via search)

- Google Gemini cookbook Qdrant movie recommender loads it via `kagglehub`
  (`google-gemini/cookbook`, only GitHub code hit for the filename).
- `alanvourch/tmdb-movies-daily-updates` (Kaggle, "inspired by the
  groundwork laid by asaniczka"), `ggtejas/tmdb-imdb-merged-movies-dataset`
  ("sourced from Kaggle, contributed by asaniczka").
- Reddit: the standard pointer in "where do I get a full TMDB database"
  threads (r/movies 1l9hruj, r/DataHoarder 1mqe4fr); the sister 150K TV
  shows dataset is used by Stremio/Kodi add-on devs for IMDb↔TMDB id
  mapping.

## TMDB full-dump landscape (researched 2026-11-15, "all the nooks and crannies")

Question: is anyone keeping an up-to-date dump of *all* of TMDB?

### Official TMDB

- **No full data dump.** Staff have confirmed repeatedly on the Talk
  forums (threads `5abb7747c3a368435c01156d`, `50623307760ee32f0e0008`,
  `654003355907de00ac02aecb`): "We do not have any intentions of offering a
  full database dump. The only service we provide is the API."
- **But: daily ID file exports — official, verified live today.**
  `https://files.tmdb.org/p/exports/movie_ids_{MM}_{DD}_{YYYY}.json.gz`,
  documented at https://developers.themoviedb.org/3/getting-started/daily-file-exports.
  Job runs daily ~07:00 UTC, files ready by 08:00 UTC, no auth (use plain
  `http://` — `https` also works; S3 bucket, no listing).
  - Today's file (`movie_ids_11_15_2026.json.gz`): 28 MB gzipped,
    **1,275,981 lines**, NDJSON: `{"adult","id","original_title","popularity","video"}`.
  - **Retention: 3 months** (docs: "only made available for 3 months after
    which they are automatically deleted"). Verified live 2026-11-15:
    `movie_ids_07_20_2026.json.gz` → 200, `movie_ids_07_15_2026.json.gz`
    → 403 — i.e. ~4 months of history in practice, 3 months guaranteed.
  - Not full records: no release_dates, no overview, no genres. TMDB says
    explicitly "not intended to be full data exports" — they are for
    "knowing what data exists" + filtering (adult/video/popularity).
  - **The main `movie_ids` file excludes ALL adult titles** (verified:
    0/1,275,981 adult). Adult titles have their own file:
    `adult_movie_ids_{MM}_{DD}_{YYYY}.json.gz` (verified 200 for today).
    A complete ID universe needs both files.
  - Saved: `tmp/movie_ids_11_15_2026.json.gz`.

### Community dumps (all checked; none have festival premiere data)

| Source | What | Freshness | Caveats |
| --- | --- | --- | --- |
| Kaggle `asaniczka/tmdb-movies-dataset-2023-930k-movies` | `TMDB_movie_dataset_v11.csv`, 677 MB, **1,538,765 rows** (1,537,358 unique ids), 24 cols | Verified fresh: downloaded 2026-11-15 without login (see below), CSV dated 2026-11-13. Card says "updated daily" | 24 cols: id, title, vote_*, status, **single** `release_date`, revenue, runtime, adult, backdrop, budget, homepage, imdb_id, languages, overview, popularity, poster, tagline, genres, production_companies/countries, spoken_languages, keywords. **No `release_dates` notes → no festival premieres.** ODC-By license. |
| HuggingFace `ada-datadruids/full_tmdb_movies_dataset` | Same v11 CSV | Frozen 2024-12-05 | Stale; 495 downloads. |
| Kaggle `bindaladitya/themoviedb-movies-latest-dataset` | Snapshot CSV | Aug 2025 | Stale; unknown schema. |
| Kaggle `ggtejas/tmdb-imdb-merged-movies-dataset` | TMDB+IMDb merged, 400k rows | One-off | Not full; no festival notes. |
| **OMDb (omdb.org)** | Aggregator of TMDB+IMDb; *had* free monthly full dumps | **Dumps dropped (DMCA takedowns)**; now paid API | Was the best "someone else keeps it for you" option; no longer. |
| GitHub `o19s/tmdb_dump` | Crawler script → gzipped JSON chunks | Last push 2021 | Tool, not hosted data. |
| GitHub `transitive-bullshit/populate-movies` | Pipeline: daily ID export → API → normalized Postgres/JSON; ~655k movies resolved, ~73k after curation | Active (last push 2026-05-31) | Best-engineered example of the "build your own" pattern; output is yours, not hosted; curation filters drop most films. |
| GitHub `Nomix17/TMDB_dump` (2026-06), `AdeniumLabs/TMDB_dump` (2023), `MrModest/TMDbMoviesDumpPostgreSQL` (2018), `jpathy/tmdb-dumper` (2019), gists | Various dump-to-DB scripts | Stale/small | Tools, not hosted data. |
| Internet Archive, Zenodo, DataHub | — | — | No full TMDB dump found (searched 2026-11-15). |

### Verdict & implication

**Nobody keeps a current, full-record, festival-annotated TMDB dump.** The
existing "full" CSVs (Kaggle/HF v11) are ~1.3M-row base-metadata snapshots
with a single `release_date` column — they structurally cannot carry the
per-festival premiere notes. The sustainable pattern (what
populate-movies does) is:

1. Download the daily ID export (28 MB, one request).
2. Diff against last ID set → new IDs only (plus a periodic full re-crawl).
3. API-crawl `details` + `release_dates` for each ID, store locally.

A one-off full crawl of ~1.28M movies × (details + release_dates) is the
expensive step (weeks at 1 req/s; far less if scoped, e.g. exclude
adult/video, restrict to recent years, or only languages of target
festivals). Incremental sync afterwards is trivially cheap (a few hundred
new IDs per day). That gap — *a maintained TMDB dump with festival premiere
notes* — is precisely what no one else appears to be running; it is also
the natural first step of our own addon's data layer.

- Sources:
  - Daily ID exports docs: https://developers.themoviedb.org/3/getting-started/daily-file-exports
  - Export bucket (live files): http://files.tmdb.org/p/exports/
  - Talk threads: https://www.themoviedb.org/talk/5abb7747c3a368435c01156d, https://www.themoviedb.org/talk/654003355907de00ac02aecb
  - Kaggle: https://www.kaggle.com/datasets/asaniczka/tmdb-movies-dataset-2023-930k-movies
  - HF: https://huggingface.co/datasets/ada-datadruids/full_tmdb_movies_dataset
  - OMDb dump history: https://opendata.stackexchange.com/questions/1594
  - populate-movies: https://github.com/transitive-bullshit/populate-movies

## TMDB change-data-capture (verified live 2026-11-15)

Requirement: full corpus must be re-fetchable for added/removed/updated
data — `release_dates` in particular (festival premieres are added to a
movie long after creation and can change at any time).

### Official CDC endpoints (this is first-class support, not scraping)

1. **Changed-ID list**: `GET /3/movie/changes` (also `/tv/changes`,
   `/person/changes`). Returns changed ids (100/page) for the last 24h by
   default, **extendable to 14 days** via `start_date`/`end_date`.
   - Docs: https://developer.themoviedb.org/reference/changes-movie-list,
     https://developer.themoviedb.org/docs/tracking-content-changes
   - Volume measured 2026-11-15: **~2,000 ids/24h** (20 full pages);
     7-day window = 20,000 ids (200 pages, ~2.9k/day).
   - New movies appear here on creation, so "added" is covered by the
     same stream.
2. **Per-movie field-level diff**: `GET /3/movie/{id}/changes` — returns
   the changed keys with action (`added`/`updated`), **timestamps**, old/
   new values — "just like our public change logs" (docs). Verified on
   Minotaur (848700): showed `translations` + `overview` additions with
   exact UTC times.
   - Docs: https://developer.themoviedb.org/reference/movie-changes
   - Trackable keys from `GET /3/configuration` `change_keys`: incl.
     `release_dates` (the live per-movie key), `certifications`, `status`,
     `runtime`, `overview`, `title`, `images`, `imdb_id`, `general`, ...
   - Key distribution in a 30-movie sample of last-24h changes: images
     105, crew 41, status 17, cast 14, **release_dates 5** (~1/7 of
     changed movies touch release dates in a given day → ~300/day corpus-
     wide), overview 6, runtime 2, ...
   - Quirk: `start_date` on the per-movie endpoint behaved inconsistently
     in tests (0 results where the default 24h window had data) — use the
     default window, or verify before relying on custom ranges.

### Consequences for the addon data layer (two phases)

**Phase 1 — bootstrap (one-off full crawl).** All 1,275,981 active
non-adult ids (today's official daily export) × **1 call** —
`GET /movie/{id}?append_to_response=release_dates` (verified live: details
and release rows in a single response) ≈ **1.28M requests**, ~7–8 h at a
conservative 45 rps (populate-movies-style 32-way concurrency is proven to
tolerate more). Free, idempotent, resumable. Adult content is out of scope
(project decision, 2026-11-15).

**Phase 2 — steady-state CDC (daily, cheap).**

1. Poll `GET /3/movie/changes` in **one-calendar-day windows** (the
   endpoint caps at 20,000 ids / 200 pages; a day is ~2–3k ids) → ~2–3k
   ids. Missed days are processed sequentially (catch-up), up to the
   endpoint's 14-day reach; beyond that, a `refetch-stale` pass repairs.
2. For each id: re-fetch `details` + `release_dates` (same single call as
   Phase 1). Optional optimization: consult `GET /movie/{id}/changes`
   first and skip fetches whose diffs touch only keys we don't store.
3. Cost: ~3k requests/day, ~5 min at 10 rps.
4. **Deletions**: the changes list doesn't clearly signal removals —
   diff the daily official ID exports (yesterday vs today) to catch ids
   that disappeared, plus 404 detection on the re-fetch. (Additions are
   covered by both mechanisms.)
5. Storage: the full design lives in the design docs — normalized
   `tmdb_releases` rows (the premiere `note`s are the crown jewels) plus
   denormalized `tmdb_movies` with lossless `details_json`;
   see `04_phase1_bootstrap_design.md` §7 and
   `05_phase2_cdc_design.md`.

This makes the earlier Kaggle-CSV analysis a non-issue: the CSV is only
useful as a zero-API-cost bootstrap for base metadata; the maintained
corpus comes from phase 1 + the changes stream. (Full architecture —
single daemon, web UI, addon — in `06_daemon_architecture.md`.)

### Comparison with populate-movies (transitive-bullshit, active 2026)

Phase 1 vs their `populate-tmdb-movie-dump.ts` (read from source):
**nearly identical strategy** — same seed (official daily ID export),
full id loop, 1 call/movie via `append_to_response=videos,images,external_ids`,
concurrency 32, quadratic backoff, 404-skip, batched JSON output,
**popularity-desc sort** (popular movies first), adults skipped. ~655k
movies in ~1h at 32-conc (their README). Adopt that whole fetch pattern
and just swap the append for `append_to_response=release_dates` →
~1.28M movies in ~2–4h.

Phase 2 vs their refresh model: **they have no CDC** — no `/movie/changes`
anywhere in the repo. Refresh = re-run the whole idempotent pipeline
(full re-crawl; +4h RT scrape, +12h IMDb scrape if enabled). That's a
viable "poor man's CDC" (self-healing, coarse); fine as a quarterly
consistency audit, heavy as daily sync for 1.28M movies.

Scope difference: their goal is a curated ~73k-movie app DB — their
filters (<30min, no trailer, no imdb_id, no budget) drop exactly the
film-festival long tail (shorts, obscure titles). We keep everything and
store raw details/release_dates JSON.

- Sources:
  - Changes docs: https://developer.themoviedb.org/docs/tracking-content-changes
  - Movie changes list: https://developer.themoviedb.org/reference/changes-movie-list
  - Per-movie changes: https://developer.themoviedb.org/reference/movie-changes
  - Live verification: all numbers above measured 2026-11-15 with the session API key.

## IMDb

### Daily dataset (the one the user asked about)

Files (daily at https://datasets.imdbws.com/, non-commercial license):

| File | Fields |
| --- | --- |
| `title.basics.tsv.gz` | tconst, titleType (movie/**short**/tvseries/…), primaryTitle, originalTitle, isAdult, startYear, endYear, runtimeMinutes, genres |
| `title.ratings.tsv.gz` | tconst, averageRating, numVotes |
| `title.crew.tsv.gz` | tconst, directors, writers |
| `title.principals.tsv.gz` | tconst, ordering, nconst, category, job, characters |
| `title.episodes.tsv.gz` | episode data |
| `name.basics.tsv.gz` | person data |
| `title.akas.tsv.gz` | localized titles; `types` column can contain **"festival"** (meaning an alternative *title used at a festival*, **not** festival info) |

**Conclusion: festival names are NOT meaningfully in the daily dataset.**
Verified against the real 2026 Minotaur (tt37118301 — IMDb lists it as
"Minotaur" / orig. "Minotaur", 135 min, Crime/Drama/Thriller; same film as
TMDB 848700 "Minotaure") against all seven files:

- `title.basics`: basic fields only. `title.crew`/`title.principals`/`title.ratings`: crew, cast, 7.6/2115 votes.
- `title.akas`: 28 rows — regional titles plus one `Minotauros / EE /
types=festival` row. **No festival name anywhere for this title.**

Dataset-wide, the only festival traces in AKAs (counted 2026-11-15):

- 22,616 rows with `types=festival` — a flag that *some* alternate title was
  used at a festival; no festival name in the row.
- 708 rows with free-text `attributes` containing "festival":
  "Berlin film festival title" (454), "Cannes festival title" (197),
  "Venice film festival title" (56), "Bilbao festival title" (1). These are
  title-variant notes, not screening records, and cover only a handful of
  festivals.

So the dataset can't answer "which films premiered at festival X" — it's a
lookup table keyed by tconst (runtime, type, genre, ratings) that pairs well
with any source that *does* give us (festival → film) pairs. (Downloaded
copy kept in `tmp/` for backtracking.)

- License: non-commercial use only (matters if the addon is public).
- Source: https://help.imdb.com/article/imdb-datasets (and Kaggle mirrors with
  the full field docs)

### IMDb event pages (web)

IMDb models festivals as **Events**: `https://www.imdb.com/event/{evId}/{year}/{edition}`,
e.g. `https://www.imdb.com/event/ev0019538/2022/1` (Venice Shorts 2022).
- The "All events" page (`/event/all/`) lists thousands of "Film Festival"
  events.
- Event pages carry wins/nominations (title, award, category, year) — so
  *awarded* films per fest/year, not necessarily the full lineup.
- Title pages also have release-date entries of release type "festivals" and
  award sections.
- Scraping required (no public API); simple curl gets a 202/bot-check response.
  The academic **Film Circulation** project scraped "festival runs" from IMDb
  successfully (with R scripts included in their dataset), so it's doable.

## Letterboxd

- No official public API. The community-standard workaround is the **list JSON
  endpoint**: `https://letterboxd.com/{user}/list/{slug}/json/` — returns list
  items (film, slug, year, poster, section, custom fields) as JSON.
- **The `filmfestioival` account** maintains per-festival, per-year lineup lists
  that match our shape closely: e.g.
  - https://letterboxd.com/filmfestioival/list/sundance-2026/ (97 films)
  - https://letterboxd.com/filmfestioival/list/2026-sxsw-film-festival/ (184 films)
  - Venice 2026 lineup, Sydney 2024 full programme (147 films), etc.
  - Lists use **sections** (competition / shorts / docs / …) → maps to
    feature/short. Letterboxd also tags films with a "Short film" genre.
- Caveats:
  - Unofficial; Cloudflare challenge on the JSON endpoint (tested from this
    machine: 403 "Just a moment…" even with browser UA). May work from
    residential IPs / with more headers; treat as flaky.
  - Coverage depends on which festivals the account curates; not exhaustive.
  - Rate limiting and ToS grey area.

## Wikidata — the only true "queryable by (fest, year)" open source

Property **P5072 "presented in"** (aliases: *screened at, held at meeting,
presented at*): event at which a talk, film, paper, or poster was presented.
Example: *The Shape of Water* — presented in — 2017 Toronto International Film
Festival (Q28445236).

Live-verified SPARQL (query.wikidata.org):

```sparql
SELECT (COUNT(?film) AS ?count) WHERE {
  ?film wdt:P5072 wd:Q28445236 .   # 2017 TIFF edition
}
# → 1
```

- Festival editions are items (class "film festival edition", Q27787439), so
  year = edition item's inception (P571) — fully queryable.
- Feature/short: `wdt:P31 wd:Q3239155` (short film) vs `wd:Q11424` (film) —
  works, verified (e.g. *Chappaquiddick* → film).
- **Coverage is sparse/curated** (1 film for the 2017 TIFF edition in our
  test) — only notable films get P5072 statements. Not a lineup source on its
  own, but a free, open, scriptable query dimension.

## Film Circulation dataset (Zenodo) — best fit for a curated v1

**"Film Circulation on the International Film Festival Network"**
(Loist & Samoilova, Film University Babelsberg, 2023), CC-BY-4.0 (verified via
Zenodo API).

- https://zenodo.org/records/7887672
- Companion paper: "How to capture the festival network" (NECSUS – European
  Journal of Media Studies 12(1), 2023),
  https://necsus-ejms.org/how-to-capture-the-festival-network-reflections-on-the-film-circulation-datasets/
- `1_film-dataset_festival-program_wide.csv`: **9,348 unique films**, each row:
  unique ID + IMDb ID, film title, production year, length, **categorization in
  length (short vs feature)**, production countries, director, genre,
  **sample festival, festival section, festival edition year**, and a flag for
  available IMDb festival-run data.
- `1_film-dataset_festival-program_long.csv`: same, long format (a film appears
  in every festival it was screened at).
- Also includes their scraped IMDb sub-datasets (awards, companies, crew,
  release info, festival runs) + the R scripts used to scrape/match.
- Caveats: 2023 snapshot (one-off, not live); "sample festival" is the *first*
  sampled festival per film in the wide format (overlap only ~6%); 161 festivals
  in the festival library (`4_festival-library_dataset_imdb-and-survey.csv`).
- License: CC-BY-4.0 → commercial-safe with attribution.

## Other leads (not yet evaluated in depth)

- **FilmFreeway** — the dominant festival-submission platform; festival pages
  with accepted-film lists; has an unofficial API used by its mobile app.
  Worth exploring if we want *live* upcoming programs.
- **Official festival sites** — most have no API; SFF has a queryable program
  URL (`sff.org.au/program/a-z/?type=Film&type=Event`); per-festival scrapers.
- **IMDb "All events" pages** — the master list of festival events if we ever
  want the full festival name universe.

## Implications for the addon (analysis, not sourced fact)

**Working principle (user, 2026-11-15): only IMDb and TMDB are good systems
of record. Letterboxd (and other list-curators) are not.**

1. **Primary source: TMDB `release_dates`.** Build an offline index:
   for the target festivals and years, iterate candidate films (discover by
   year/genre/runtime), pull `release_dates`, extract type-1 (Premiere) rows
   whose `note` names a target festival → (film, festival, screening date)
   triples. This makes TMDB the system of record for festival participation,
   not just enrichment.
2. **IMDb daily dataset as secondary:** resolves `imdb_id`, provides
   `titleType` (movie/short) and `runtimeMinutes` — a cheap, robust
   feature/short classifier that corroborates TMDB runtime. (Non-commercial
   license — fine for our own data processing; not for redistribution.)
3. **Normalize to in-repo JSON at build time** → serve with the SDK catalog
   handler (the SDK catalog example's pattern). Runtime stays dependency-free
   and immune to source bot-walls; the build script is re-run when a festival
   program changes.
4. **Enrich from TMDB at build time:** posters, overviews, cast, ratings,
   runtime for every film in the dataset.
5. **Caveats to validate in a pilot build:** free-text festival-name matching
   in notes (variants, multi-festival rows), TMDB coverage gaps, and which
   candidate-film discovery query surfaces enough of each festival's lineup.
6. **Live sources later** (upcoming programs): per-festival scrapers
   (FilmFreeway / official sites) — a later iteration; changes hosting needs.
