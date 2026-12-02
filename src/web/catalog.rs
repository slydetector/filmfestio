//! The AIOStreams catalog surface: the festival map, the catalog query, and
//! the meta builder. Pure read logic over `tmdb_releases` + `tmdb_movies`
//! (the catalog *is* a direct query — no derived index, no per-user state).
//!
//! A shelf is a festival's `type = 1` (Premiere) release rows whose `note`
//! matches the festival's curated search string, joined to the film. Slicing
//! is by **year** (the matched release row's `release_date` year) and **genre**
//! (a case-insensitive match on the film's comma-separated `genres`).

use axum::extract::{Path, State};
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

/// A festival's distinct premiere years, newest first (the `genre` options).
async fn year_options(pool: &SqlitePool, f: Festival) -> Value {
    let years: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT substr(release_date,1,4) FROM tmdb_releases \
         WHERE type = 1 AND lower(note) LIKE ? AND release_date IS NOT NULL \
         ORDER BY 1 DESC",
    )
    .bind(format!("%{}%", f.note_search()))
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    Value::Array(years.into_iter().map(Value::from).collect())
}

/// The four festival catalogs (the manifest's `catalogs` array). Each `genre`
/// extra's `options` are that festival's distinct premiere years (newest first);
/// the `search` and `skip` extras round out the standard set.
pub async fn manifest_catalogs(pool: &SqlitePool, page_size: i64) -> Value {
    let mut catalogs = Vec::with_capacity(Festival::ALL.len());
    for f in Festival::ALL {
        let years = year_options(pool, f).await;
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

/// The catalog query for one festival, optional year + genre, one page.
async fn films(
    pool: &SqlitePool,
    festival: Festival,
    year: Option<&str>,
    genre: Option<&str>,
    skip: i64,
    page_size: i64,
) -> Result<Vec<FilmRow>, sqlx::Error> {
    let search = festival.note_search();
    let mut q = String::from(
        "SELECT DISTINCT m.id, m.title, m.poster_path, m.genres, m.overview, \
         substr(r.release_date, 1, 4) AS year \
         FROM tmdb_releases r JOIN tmdb_movies m ON m.id = r.movie_id \
         WHERE r.type = 1 AND lower(r.note) LIKE ?1 \
          AND r.release_date IS NOT NULL \
          AND (m.runtime IS NULL OR m.runtime >= 60)",
    );
    let mut next = 2usize;
    if year.is_some() {
        q.push_str(&format!(" AND substr(r.release_date, 1, 4) = ?{next}"));
        next += 1;
    }
    if genre.is_some() {
        q.push_str(&format!(" AND lower(m.genres) LIKE ?{next}"));
        next += 1;
    }
    q.push_str(&format!(
        " ORDER BY year DESC, m.title LIMIT ?{next} OFFSET ?{}",
        next + 1
    ));

    let mut query = sqlx::query_as::<_, FilmRow>(sqlx::AssertSqlSafe(q.as_str()));
    query = query.bind(format!("%{search}%"));
    if let Some(y) = year {
        query = query.bind(y);
    }
    if let Some(g) = genre {
        query = query.bind(format!("%{}%", g.to_lowercase()));
    }
    query = query.bind(page_size).bind(skip);
    query.fetch_all(pool).await
}

/// Build the `{ "metas": [ … ] }` payload from catalog rows.
fn to_metas(rows: Vec<FilmRow>) -> Value {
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
    json!({ "metas": metas })
}

/// The catalog core: map the id → festival, parse the extra (year/genre/skip),
/// run the query, and return the metas. Unknown id → 404.
async fn catalog_core(s: &AppState, id: &str, extra: Option<&str>) -> Response {
    let Some(festival) = Festival::from_catalog_id(id) else {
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
        festival,
        year.as_deref(),
        genre.as_deref(),
        skip,
        s.cfg.catalog_page_size,
    )
    .await
    {
        Ok(rows) => JsonResponse(to_metas(rows)).into_response(),
        Err(e) => {
            tracing::error!(%e, festival = ?festival, "catalog query failed");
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
pub async fn catalog(
    State(s): State<AppState>,
    Path((path,)): Path<(String,)>,
) -> impl IntoResponse {
    let (id, extra) = split_catalog_path(&path);
    catalog_core(&s, id, extra).await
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
}
