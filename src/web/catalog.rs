//! The AIOStreams catalog surface: the festival map, the catalog query, and
//! the meta builder. Pure read logic over `tmdb_releases` + `tmdb_movies`
//! (the catalog *is* a direct query — no derived index, no per-user state).
//!
//! A shelf is a festival's `type = 1` (Premiere) release rows whose `note`
//! matches the festival's curated search string, joined to the film. Slicing
//! is by **year** (the matched release row's `release_date` year) and **genre**
//! (a case-insensitive match on the film's comma-separated `genres`).

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json as JsonResponse, Response};
use serde_json::{Value, json};
use sqlx::SqlitePool;

use super::AppState;

/// The addon id; a festival catalog id is `{ADDON_ID}.{suffix}`.
pub const ADDON_ID: &str = "community.filmfest";

/// Default catalog page size (one grid page of posters). Configurable via
/// `FILMFEST_CATALOG_PAGE_SIZE` (see `config`); raise it to fit a whole
/// festival on one page (e.g. for a full-catalog shuffle in AIOStreams).
pub const PAGE_SIZE: i64 = 40;

/// A hardcoded MVP festival. The catalog id is `community.filmfest.{suffix}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Festival {
    Cannes,
    Tiff,
    Berlinale,
    Sundance,
}

impl Festival {
    /// Map a catalog id to a festival by its suffix (`cannes|tiff|berlinale|
    /// sundance`). `None` for any id that is not one of the four.
    pub fn from_catalog_id(id: &str) -> Option<Festival> {
        let suffix = id.rsplit_once('.').map(|(_, s)| s)?;
        match suffix {
            "cannes" => Some(Festival::Cannes),
            "tiff" => Some(Festival::Tiff),
            "berlinale" => Some(Festival::Berlinale),
            "sundance" => Some(Festival::Sundance),
            _ => None,
        }
    }

    /// The festival's curated `note` search string (case-insensitive substring),
    /// chosen for precision. See `docs/11_m4_increments.md`.
    pub fn note_search(self) -> &'static str {
        match self {
            Festival::Cannes => "cannes film festival",
            Festival::Tiff => "toronto",
            Festival::Berlinale => "berlin",
            Festival::Sundance => "sundance",
        }
    }

    /// Display name for the manifest shelf.
    pub fn display_name(self) -> &'static str {
        match self {
            Festival::Cannes => "Cannes Film Festival",
            Festival::Tiff => "Toronto (TIFF)",
            Festival::Berlinale => "Berlinale",
            Festival::Sundance => "Sundance",
        }
    }

    /// The catalog id suffix.
    pub fn id_suffix(self) -> &'static str {
        match self {
            Festival::Cannes => "cannes",
            Festival::Tiff => "tiff",
            Festival::Berlinale => "berlinale",
            Festival::Sundance => "sundance",
        }
    }

    /// All four festivals, in manifest order.
    pub const ALL: [Festival; 4] = [
        Festival::Cannes,
        Festival::Tiff,
        Festival::Berlinale,
        Festival::Sundance,
    ];
}

/// One user-defined shelf: a release-`note` search term with a name. The
/// catalog id is `{ADDON_ID}.{id}`.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct Shelf {
    /// A stable, client-generated token — the catalog id suffix. Stable across
    /// reorders/removals so AIOStreams' per-id cache stays valid.
    pub id: String,
    /// The shelf display name (the manifest `name`).
    pub name: String,
    /// The release-`note` search term (same match as the built-in festivals).
    pub search: String,
}

/// The decoded per-user config: `{ "shelves": [ … ] }`. The built-in four are
/// implicit (never in the config). An empty / absent / malformed config yields
/// an empty `shelves` (the built-in four only).
#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
pub struct UserConfig {
    /// The user's shelves (any number). `#[serde(default)]` so `{}` decodes to
    /// no shelves.
    #[serde(default)]
    pub shelves: Vec<Shelf>,
}

/// Load a user config by token (the `user_configs` PK): fetch the stored JSON
/// and parse it. Unknown token / bad JSON → an empty config (the built-in four
/// only), never a 500.
pub async fn load_user_config(s: &AppState, token: &str) -> UserConfig {
    match s.daemon.store().get_user_config_json(token).await {
        Some(json) => serde_json::from_str(&json).unwrap_or_default(),
        None => UserConfig::default(),
    }
}

/// The `note` search string for a catalog id: a built-in festival's curated
/// `note_search`, or a user shelf's `search` (looked up by the id's suffix).
/// `None` for an id that is neither a built-in nor in the config.
pub fn resolve_search(id: &str, config: &UserConfig) -> Option<String> {
    let suffix = id.rsplit_once('.').map(|(_, s)| s)?;
    if let Some(f) = Festival::from_catalog_id(id) {
        return Some(f.note_search().to_string());
    }
    config
        .shelves
        .iter()
        .find(|s| s.id == suffix)
        .map(|s| s.search.clone())
}

/// One film row from the catalog query.
#[derive(sqlx::FromRow)]
struct FilmRow {
    id: i64,
    title: Option<String>,
    poster_path: Option<String>,
    genres: Option<String>,
    overview: Option<String>,
    year: Option<String>,
}

/// An FTS5 phrase query for a search term: matched as an exact phrase (all
/// words, in order, case-insensitive). Internal `"` are escaped by doubling.
/// Replaces the old leading-wildcard `lower(note) LIKE '%term%'` full scan.
fn fts_phrase(term: &str) -> String {
    format!("\"{}\"", term.trim().replace('"', "\"\""))
}

/// The distinct premiere years for a `note` search term, newest first (the
/// `genre` options). Used for both the built-in festivals and user shelves.
/// The note match is an FTS5 phrase query (`release_note_fts MATCH ?`), not a
/// `LIKE` full scan.
async fn year_options(pool: &SqlitePool, search: &str) -> Value {
    let years: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT substr(r.release_date, 1, 4) \
         FROM release_note_fts f JOIN tmdb_releases r ON r.rowid = f.rowid \
         WHERE f.note MATCH ? AND r.type = 1 AND r.release_date IS NOT NULL \
         ORDER BY 1 DESC",
    )
    .bind(fts_phrase(search))
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    Value::Array(years.into_iter().map(Value::from).collect())
}

/// The manifest's `catalogs` array: the built-in four festival catalogs
/// **plus** one catalog per user shelf in `config`. Each `genre` extra's
/// `options` are that shelf's distinct premiere years (newest first); the
/// `search` and `skip` extras round out the standard set.
pub async fn manifest_catalogs(pool: &SqlitePool, page_size: i64, config: &UserConfig) -> Value {
    let mut catalogs = Vec::with_capacity(Festival::ALL.len() + config.shelves.len());
    for f in Festival::ALL {
        let years = year_options(pool, f.note_search()).await;
        catalogs.push(json!({
            "type": "movie",
            "id": format!("{}.{}", ADDON_ID, f.id_suffix()),
            "name": f.display_name(),
            "pageSize": page_size,
            "extra": [
                { "name": "genre", "options": years, "isRequired": false },
                { "name": "search" },
                { "name": "skip" }
            ]
        }));
    }
    for shelf in &config.shelves {
        let years = year_options(pool, &shelf.search).await;
        catalogs.push(json!({
            "type": "movie",
            "id": format!("{}.{}", ADDON_ID, shelf.id),
            "name": shelf.name,
            "pageSize": page_size,
            "extra": [
                { "name": "genre", "options": years, "isRequired": false },
                { "name": "search" },
                { "name": "skip" }
            ]
        }));
    }
    Value::Array(catalogs)
}

/// Parse the catalog URL's extra segment (`key=value&…`; the client builds it
/// `URLSearchParams`-style, and axum has already percent-decoded the segment).
/// Returns the year (`genre`), the genre text (`search`), and the `skip` offset.
fn parse_extra(extra: &str) -> (Option<String>, Option<String>, i64) {
    let mut year = None;
    let mut search = None;
    let mut skip: i64 = 0;
    for pair in extra.split('&') {
        if pair.is_empty() {
            continue;
        }
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        match k {
            "genre" if !v.is_empty() => year = Some(v.to_string()),
            "search" if !v.is_empty() => search = Some(v.to_string()),
            "skip" => skip = v.parse().unwrap_or(0).max(0),
            _ => {}
        }
    }
    (year, search, skip)
}

/// The catalog query for one shelf's `note` search term, optional year + genre,
/// one page. (Built-in festivals and user shelves both reduce to a search
/// string, so the query is shared.)
///
/// The inner subquery dedupes on `(movie_id, year)` — the lightweight columns —
/// then the outer query joins `tmdb_movies` for the wide columns (title/poster/
/// genres/overview) only on the surviving rows. Equivalent to the old
/// `SELECT DISTINCT m.id, …, year`: `tmdb_movies.id` is the PK, so those columns
/// are fixed per film and both forms yield one row per `(id, year)` pair. The
/// year filter lives in the subquery (it's on `r.release_date`); the genre
/// filter lives in the outer join (it's on `m.genres`).
async fn films(
    pool: &SqlitePool,
    search: &str,
    year: Option<&str>,
    genre: Option<&str>,
    skip: i64,
    page_size: i64,
) -> Result<Vec<FilmRow>, sqlx::Error> {
    let mut inner = String::from(
        "SELECT DISTINCT r.movie_id, substr(r.release_date, 1, 4) AS year \
         FROM release_note_fts f JOIN tmdb_releases r ON r.rowid = f.rowid \
         WHERE f.note MATCH ?1 \
          AND r.type = 1 \
          AND r.release_date IS NOT NULL",
    );
    let mut next = 2usize;
    if year.is_some() {
        inner.push_str(&format!(" AND substr(r.release_date, 1, 4) = ?{next}"));
        next += 1;
    }
    let mut q = format!(
        "SELECT m.id, m.title, m.poster_path, m.genres, m.overview, t.year \
         FROM ({inner}) t \
         JOIN tmdb_movies m ON m.id = t.movie_id \
          AND (m.runtime IS NULL OR m.runtime >= 60)"
    );
    if genre.is_some() {
        q.push_str(&format!(" AND lower(m.genres) LIKE ?{next}"));
        next += 1;
    }
    q.push_str(&format!(
        " ORDER BY t.year DESC, m.title LIMIT ?{next} OFFSET ?{}",
        next + 1
    ));

    let mut query = sqlx::query_as::<_, FilmRow>(sqlx::AssertSqlSafe(q.as_str()));
    query = query.bind(fts_phrase(search));
    if let Some(y) = year {
        query = query.bind(y);
    }
    if let Some(g) = genre {
        query = query.bind(format!("%{}%", g.to_lowercase()));
    }
    query = query.bind(page_size).bind(skip);
    query.fetch_all(pool).await
}

/// The total distinct films matching a `note` search term — the same match +
/// shorts filter as the catalog query, with no year/genre/limit. (The preview
/// endpoint's `count`.)
async fn count_films(pool: &SqlitePool, search: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(DISTINCT m.id) \
         FROM release_note_fts f JOIN tmdb_releases r ON r.rowid = f.rowid \
         JOIN tmdb_movies m ON m.id = r.movie_id \
         WHERE f.note MATCH ?1 \
         AND r.type = 1 AND r.release_date IS NOT NULL \
         AND (m.runtime IS NULL OR m.runtime >= 60)",
    )
    .bind(fts_phrase(search))
    .fetch_one(pool)
    .await
    .unwrap_or(0)
}

/// A distinct release `note` a search term matched, with the count of films
/// that note matched (the preview endpoint's "what am I matching" table row).
#[derive(sqlx::FromRow)]
struct NoteCount {
    note: String,
    cnt: i64,
}

/// The distinct release `note` values a search term matches, with the count of
/// films each note matched, ordered by count DESC (then note for stable ties).
/// Same match + shorts filter as the catalog query. (The preview endpoint's
/// "what am I matching" breakdown — an FTS5 phrase can hit several notes.)
async fn note_breakdown(pool: &SqlitePool, search: &str) -> Vec<NoteCount> {
    sqlx::query_as(
        "SELECT r.note, COUNT(DISTINCT m.id) AS cnt \
         FROM release_note_fts f JOIN tmdb_releases r ON r.rowid = f.rowid \
         JOIN tmdb_movies m ON m.id = r.movie_id \
         WHERE f.note MATCH ?1 \
         AND r.type = 1 AND r.release_date IS NOT NULL \
         AND (m.runtime IS NULL OR m.runtime >= 60) \
         GROUP BY r.note ORDER BY cnt DESC, r.note",
    )
    .bind(fts_phrase(search))
    .fetch_all(pool)
    .await
    .unwrap_or_default()
}

/// Build the metas array from catalog rows (the shared meta builder for the
/// catalog route and the preview endpoint).
fn metas_array(rows: Vec<FilmRow>) -> Value {
    let metas: Vec<Value> = rows
        .into_iter()
        .filter_map(|r| {
            let id = r.id;
            let name = r.title?;
            let mut meta = json!({
                "id": format!("tmdb:{id}"),
                "type": "movie",
                "name": name,
            });
            if let Some(pp) = r.poster_path.filter(|p| !p.is_empty()) {
                meta["poster"] = json!(format!("https://image.tmdb.org/t/p/w300{pp}"));
            }
            if let Some(y) = r.year.filter(|y| !y.is_empty()) {
                meta["releaseInfo"] = json!(y);
            }
            if let Some(g) = r.genres {
                let genres: Vec<&str> = g
                    .split(',')
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .collect();
                if !genres.is_empty() {
                    meta["genres"] = Value::Array(genres.into_iter().map(Value::from).collect());
                }
            }
            if let Some(o) = r.overview.filter(|o| !o.trim().is_empty()) {
                meta["description"] = json!(o);
            }
            Some(meta)
        })
        .collect();
    Value::Array(metas)
}

/// Build the `{ "metas": [ … ] }` payload from catalog rows.
fn to_metas(rows: Vec<FilmRow>) -> Value {
    json!({ "metas": metas_array(rows) })
}

/// The catalog core: resolve the id → a `note` search string (a built-in
/// festival or a user shelf from `config`), parse the extra (year/genre/skip),
/// run the query, and return the metas. Unknown id (neither built-in nor in the
/// config) → 404.
async fn catalog_core(
    s: &AppState,
    id: &str,
    extra: Option<&str>,
    config: &UserConfig,
) -> Response {
    let Some(search) = resolve_search(id, config) else {
        return (
            StatusCode::NOT_FOUND,
            JsonResponse(json!({ "error": format!("unknown catalog {id:?}") })),
        )
            .into_response();
    };
    let (year, genre, skip) = extra.map(parse_extra).unwrap_or((None, None, 0));
    let pool = s.daemon.store().pool();
    match films(
        &pool,
        &search,
        year.as_deref(),
        genre.as_deref(),
        skip,
        s.cfg.catalog_page_size,
    )
    .await
    {
        Ok(rows) => JsonResponse(to_metas(rows)).into_response(),
        Err(e) => {
            tracing::error!(%e, catalog = %id, "catalog query failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                JsonResponse(json!({ "error": "catalog query failed" })),
            )
                .into_response()
        }
    }
}

/// Split the catalog route's catch-all tail into `(id, extra)`. The `.json`
/// sits in the id segment, *before* any `/{extra}` (`{id}.json/{extra}`), so we
/// split on `/` first and strip `.json` from the id part — a trailing
/// `strip_suffix` would miss it whenever an extra is present (the id would keep
/// its `.json` and fail to map to a festival → 404 on every paged/filtered
/// request).
fn split_catalog_path(path: &str) -> (&str, Option<&str>) {
    // Two URL shapes reach here: `{id}/{extra}.json` (`.json` trails the extra)
    // and `{id}.json/{extra}` (`.json` trails the id). Strip a trailing `.json`
    // first (shape 1), split the extra off, then strip a mid-path `.json` from
    // the id (shape 2). Doing only one of the two strips 404s the other shape.
    let no_trailing = path.strip_suffix(".json").unwrap_or(path);
    let mut parts = no_trailing.splitn(2, '/');
    let id_part = parts.next().unwrap_or("");
    let extra = parts.next(); // None = no filters; Some = `key=value&…`
    let id = id_part.strip_suffix(".json").unwrap_or(id_part);
    (id, extra)
}

/// The catalog route. A single catch-all because the AIOStreams URL is
/// `{id}.json` or `{id}/{extra}.json` — the `.json` sits in the same path
/// segment as the id/extra, which `matchit` cannot express as `{param}.json`.
/// We capture the whole tail and split it ourselves.
/// The catalog route (no config prefix): the built-in four only.
pub async fn catalog(
    State(s): State<AppState>,
    Path((path,)): Path<(String,)>,
) -> impl IntoResponse {
    let (id, extra) = split_catalog_path(&path);
    catalog_core(&s, id, extra, &UserConfig::default()).await
}

/// The catalog route with a `/{token}/` prefix: the built-in four plus the
/// config's shelves (looked up in the DB by token).
pub async fn catalog_token(
    State(s): State<AppState>,
    Path((token, path)): Path<(String, String)>,
) -> impl IntoResponse {
    let user_config = load_user_config(&s, &token).await;
    let (id, extra) = split_catalog_path(&path);
    catalog_core(&s, id, extra, &user_config).await
}

/// The preview endpoint's query params: a raw `note` term + an optional `limit`.
#[derive(serde::Deserialize)]
pub struct SearchParams {
    note: Option<String>,
    limit: Option<i64>,
}

/// The preview endpoint: `GET /api/search?note=<term>&limit=<n>` →
/// `{ count, films }`. A raw `note` term (not a saved shelf id); read-only. The
/// `count` is the total matches; `films` is the first `limit` metas (the same
/// meta shape as the catalog, shorts excluded as in the catalog). Empty term →
/// `{ count: 0, films: [] }`.
pub async fn search(
    State(s): State<AppState>,
    Query(params): Query<SearchParams>,
) -> impl IntoResponse {
    let term = params
        .note
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_default();
    if term.is_empty() {
        return JsonResponse(json!({ "count": 0, "films": [], "notes": [] })).into_response();
    }
    let limit = params.limit.unwrap_or(20).clamp(1, 100);
    let pool = s.daemon.store().pool();
    let count = count_films(&pool, &term).await;
    let rows = films(&pool, &term, None, None, 0, limit)
        .await
        .unwrap_or_default();
    let notes: Vec<Value> = note_breakdown(&pool, &term)
        .await
        .into_iter()
        .map(|nc| json!({ "note": nc.note, "count": nc.cnt }))
        .collect();
    JsonResponse(json!({ "count": count, "films": metas_array(rows), "notes": notes }))
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_catalog_id_maps_suffixes() {
        assert_eq!(
            Festival::from_catalog_id("community.filmfest.cannes"),
            Some(Festival::Cannes)
        );
        assert_eq!(
            Festival::from_catalog_id("community.filmfest.tiff"),
            Some(Festival::Tiff)
        );
        assert_eq!(
            Festival::from_catalog_id("community.filmfest.berlinale"),
            Some(Festival::Berlinale)
        );
        assert_eq!(
            Festival::from_catalog_id("community.filmfest.sundance"),
            Some(Festival::Sundance)
        );
        assert_eq!(Festival::from_catalog_id("community.filmfest.nope"), None);
        assert_eq!(
            Festival::from_catalog_id("other.cannes"),
            Some(Festival::Cannes)
        );
        assert_eq!(Festival::from_catalog_id("nodot"), None);
    }

    #[test]
    fn note_search_is_precise() {
        assert_eq!(Festival::Cannes.note_search(), "cannes film festival");
        assert_eq!(Festival::Tiff.note_search(), "toronto");
        assert_eq!(Festival::Berlinale.note_search(), "berlin");
        assert_eq!(Festival::Sundance.note_search(), "sundance");
    }

    #[test]
    fn parse_extra_reads_year_genre_skip() {
        assert_eq!(
            parse_extra("genre=2026&search=drama&skip=40"),
            (Some("2026".into()), Some("drama".into()), 40)
        );
        // Empty / missing values are ignored; unknown keys are dropped.
        assert_eq!(parse_extra(""), (None, None, 0));
        assert_eq!(
            parse_extra("genre=2026&search=&bogus=1&skip=abc"),
            (Some("2026".into()), None, 0)
        );
        // Negative / non-numeric skip clamps to 0.
        assert_eq!(parse_extra("skip=-5"), (None, None, 0));
    }

    #[test]
    fn split_catalog_path_handles_both_url_shapes() {
        // Shape 2 (client): `{id}.json/{extra}` — `.json` trails the id.
        assert_eq!(
            split_catalog_path("community.filmfest.tiff.json"),
            ("community.filmfest.tiff", None)
        );
        assert_eq!(
            split_catalog_path("community.filmfest.tiff.json/skip=40"),
            ("community.filmfest.tiff", Some("skip=40"))
        );
        assert_eq!(
            split_catalog_path("community.filmfest.cannes.json/genre=2024&search=drama"),
            ("community.filmfest.cannes", Some("genre=2024&search=drama"))
        );
        // Shape 1 (tests): `{id}/{extra}.json` — `.json` trails the extra.
        assert_eq!(
            split_catalog_path("community.filmfest.cannes/genre=2026.json"),
            ("community.filmfest.cannes", Some("genre=2026"))
        );
        assert_eq!(
            split_catalog_path("community.filmfest.cannes/genre=2026&skip=40.json"),
            ("community.filmfest.cannes", Some("genre=2026&skip=40"))
        );
        // No `.json` at all (defensive): id passes through, extra still split.
        assert_eq!(
            split_catalog_path("community.filmfest.tiff/skip=40"),
            ("community.filmfest.tiff", Some("skip=40"))
        );
    }

    #[test]
    fn resolve_search_built_in_user_and_unknown() {
        let cfg = UserConfig {
            shelves: vec![Shelf {
                id: "a1b2c3".into(),
                name: "Venice".into(),
                search: "venice film festival".into(),
            }],
        };
        // Built-in festival.
        assert_eq!(
            resolve_search("community.filmfest.cannes", &cfg).as_deref(),
            Some("cannes film festival")
        );
        // User shelf.
        assert_eq!(
            resolve_search("community.filmfest.a1b2c3", &cfg).as_deref(),
            Some("venice film festival")
        );
        // Unknown (neither built-in nor in the config).
        assert_eq!(resolve_search("community.filmfest.zzz", &cfg), None);
        // Empty config → only built-ins resolve.
        assert_eq!(
            resolve_search("community.filmfest.a1b2c3", &UserConfig::default()),
            None
        );
    }
}
