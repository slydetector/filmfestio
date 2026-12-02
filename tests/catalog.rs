//! I1: the festival catalog surface — the four-catalog manifest, the catalog
//! route, year filtering, pagination, and the meta shape.
//!
//! Data is seeded **directly** via SQL on the pool (bypassing the writer) so
//! the tests are synchronous and self-contained.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use filmfest::config::Config;
use filmfest::state::{CrawlConfig, Daemon};
use filmfest::store::Store;
use filmfest::tmdb::TmdbClient;
use filmfest::web::AppState;
use filmfest::web::router;
use serde_json::Value;
use sqlx::SqlitePool;
use tower::util::ServiceExt;

fn test_cfg(dir: &Path) -> Config {
    Config {
        data_dir: dir.to_path_buf(),
        ..Config::default()
    }
}

async fn make_app(dir: &Path) -> AppState {
    let cfg = test_cfg(dir);
    let store = Store::init(&cfg, None).await.unwrap();
    let tmdb = Arc::new(TmdbClient::with_base("http://127.0.0.1:1/p/exports/", "k"));
    let crawl = CrawlConfig {
        rps: 100,
        workers: 4,
        retries: 1,
        progress_interval: Duration::ZERO,
        crawl_limit: None,
        cache_url: None,
    };
    let daemon = Daemon::new(
        Arc::new(store),
        "http://127.0.0.1:1/p/exports/".into(),
        tmdb,
        crawl,
        Duration::ZERO,
    );
    AppState::new(daemon, filmfest::log::init(), Arc::new(cfg))
}

/// Like `make_app`, but with a custom `catalog_page_size` (the
/// `FILMFEST_CATALOG_PAGE_SIZE` knob) — for the configurable-page-size test.
async fn make_app_with_page_size(dir: &Path, page_size: i64) -> AppState {
    let cfg = Config {
        data_dir: dir.to_path_buf(),
        catalog_page_size: page_size,
        ..Config::default()
    };
    let store = Store::init(&cfg, None).await.unwrap();
    let tmdb = Arc::new(TmdbClient::with_base("http://127.0.0.1:1/p/exports/", "k"));
    let crawl = CrawlConfig {
        rps: 100,
        workers: 4,
        retries: 1,
        progress_interval: Duration::ZERO,
        crawl_limit: None,
        cache_url: None,
    };
    let daemon = Daemon::new(
        Arc::new(store),
        "http://127.0.0.1:1/p/exports/".into(),
        tmdb,
        crawl,
        Duration::ZERO,
    );
    AppState::new(daemon, filmfest::log::init(), Arc::new(cfg))
}

async fn get(app: &AppState, uri: &str) -> (StatusCode, Value) {
    let res = router(app.clone())
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let st = res.status();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        st,
        serde_json::from_slice(&body)
            .unwrap_or(Value::String(String::from_utf8_lossy(&body).into())),
    )
}

// ── seed helpers (direct SQL on the pool; the general movie `release_date` is
//    a fixed 2020 so the year-slicing test proves the year comes from the
//    release row, not the film) ────────────────────────────────────────

async fn insert_movie(
    pool: &SqlitePool,
    id: i64,
    title: &str,
    genres: Option<&str>,
    poster: Option<&str>,
    overview: Option<&str>,
    runtime: Option<i32>,
) {
    sqlx::query(
        "INSERT INTO tmdb_movies (id, title, original_title, release_date, genres, poster_path, overview, \
         runtime, details_json, updated_at, updated_by) \
         VALUES (?1, ?2, ?2, '2020-01-01', ?3, ?4, ?5, ?6, '{}', '2026-01-01T00:00:00Z', 'crawl')",
    )
    .bind(id)
    .bind(title)
    .bind(genres)
    .bind(poster)
    .bind(overview)
    .bind(runtime)
    .execute(pool)
    .await
    .unwrap();
}

/// A `type = 1` (Premiere) release row.
async fn insert_release(pool: &SqlitePool, movie_id: i64, date: &str, note: &str) {
    sqlx::query(
        "INSERT INTO tmdb_releases (movie_id, country, release_date, type, certification, note) \
         VALUES (?1, '', ?2, 1, '', ?3)",
    )
    .bind(movie_id)
    .bind(date)
    .bind(note)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn manifest_lists_four_festivals_with_year_options() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // One Cannes 2026 film; no data for the other three festivals.
    insert_movie(&pool, 1, "Cannes Film", None, None, None, None).await;
    insert_release(&pool, 1, "2026-05-13", "Cannes Film Festival").await;

    let (st, v) = get(&app, "/manifest.json").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["id"], "community.filmfest");
    assert_eq!(v["idPrefixes"][0], "tmdb:");
    assert_eq!(v["resources"][0]["name"], "catalog");

    let cats = v["catalogs"].as_array().unwrap();
    assert_eq!(cats.len(), 4, "exactly the four festival catalogs");
    let ids: Vec<&str> = cats.iter().map(|c| c["id"].as_str().unwrap()).collect();
    assert_eq!(
        ids,
        vec![
            "community.filmfest.cannes",
            "community.filmfest.tiff",
            "community.filmfest.berlinale",
            "community.filmfest.sundance"
        ]
    );

    // The cannes shelf's `genre` options are its premiere years (includes 2026).
    let cannes = &cats[0];
    let genre_extra = cannes["extra"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["name"] == "genre")
        .unwrap();
    let opts: Vec<&str> = genre_extra["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o.as_str().unwrap())
        .collect();
    assert!(
        opts.contains(&"2026"),
        "cannes year options include 2026, got {opts:?}"
    );
    assert!(genre_extra["isRequired"].as_bool() == Some(false));
    // Each catalog also advertises `search` and `skip`.
    let names: Vec<&str> = cannes["extra"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"search") && names.contains(&"skip"));

    // A festival with no data has an empty (but present) year-options list.
    let sundance = &cats[3];
    let s_genre = sundance["extra"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["name"] == "genre")
        .unwrap();
    assert!(
        s_genre["options"].as_array().unwrap().is_empty(),
        "sundance has no premiere years"
    );
}

#[tokio::test]
async fn catalog_returns_festival_films_deduped_and_sorted() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // Two cannes films (2024 + 2026) and one non-cannes film (toronto).
    insert_movie(&pool, 10, "Old Cannes", None, None, None, None).await;
    insert_release(&pool, 10, "2024-05-13", "Cannes Film Festival").await;
    insert_movie(&pool, 11, "New Cannes", None, None, None, None).await;
    insert_release(&pool, 11, "2026-05-13", "Cannes Film Festival").await;
    // 11 also has a *second* cannes release row (dedup check: appears once).
    insert_release(
        &pool,
        11,
        "2026-05-14",
        "Cannes Film Festival, Out of Competition",
    )
    .await;
    insert_movie(&pool, 12, "A Toronto Film", None, None, None, None).await;
    insert_release(
        &pool,
        12,
        "2026-09-09",
        "Toronto International Film Festival",
    )
    .await;

    let (st, v) = get(&app, "/catalog/movie/community.filmfest.cannes.json").await;
    assert_eq!(st, StatusCode::OK);
    let metas = v["metas"].as_array().unwrap();
    let names: Vec<&str> = metas.iter().map(|m| m["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec!["New Cannes", "Old Cannes"],
        "deduped (11 once) + year DESC"
    );
}

#[tokio::test]
async fn catalog_404_for_unknown_id() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let (st, _) = get(&app, "/catalog/movie/community.filmfest.nope.json").await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn catalog_year_filter_uses_release_row_year() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // Every movie's general release_date is 2020 (see insert_movie); the year
    // must come from the release row.
    insert_movie(&pool, 20, "Twenty Twenty Four", None, None, None, None).await;
    insert_release(&pool, 20, "2024-05-13", "Cannes Film Festival").await;
    insert_movie(&pool, 21, "Twenty Twenty Six", None, None, None, None).await;
    insert_release(&pool, 21, "2026-05-13", "Cannes Film Festival").await;

    let (st, v) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes/genre=2026.json",
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let names: Vec<&str> = v["metas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["Twenty Twenty Six"]);
    assert_eq!(v["metas"][0]["releaseInfo"], "2026");

    let (_, v) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes/genre=2024.json",
    )
    .await;
    let names: Vec<&str> = v["metas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["Twenty Twenty Four"]);
}

#[tokio::test]
async fn catalog_excludes_short_films_by_default() {
    // Films with a known runtime under 60 min are excluded; >= 60 (and unknown
    // runtime) are kept. Grounded in the data: ~20% of festival premieres are shorts.
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    insert_movie(&pool, 50, "A Feature Film", None, None, None, Some(120)).await;
    insert_release(&pool, 50, "2026-05-13", "Cannes Film Festival").await;
    insert_movie(&pool, 51, "A Short Film", None, None, None, Some(40)).await;
    insert_release(&pool, 51, "2026-05-13", "Cannes Film Festival").await;
    insert_movie(&pool, 52, "Unknown Runtime Film", None, None, None, None).await;
    insert_release(&pool, 52, "2026-05-13", "Cannes Film Festival").await;

    let (st, v) = get(&app, "/catalog/movie/community.filmfest.cannes.json").await;
    assert_eq!(st, StatusCode::OK);
    let names: Vec<&str> = v["metas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec!["A Feature Film", "Unknown Runtime Film"],
        "the 40-min short is excluded; the feature and unknown-runtime film are kept"
    );
}

#[tokio::test]
async fn catalog_pagination_skips_a_page() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // 45 cannes 2026 films, zero-padded titles so lexicographic == numeric order.
    for i in 1..=45 {
        let id = 100 + i;
        let title = format!("Film {i:02}");
        insert_movie(&pool, id, &title, None, None, None, None).await;
        insert_release(&pool, id, "2026-05-13", "Cannes Film Festival").await;
    }
    // Page 1: the first 40 (Film 01..Film 40).
    let (_, v1) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes/genre=2026.json",
    )
    .await;
    let n1 = v1["metas"].as_array().unwrap().len();
    assert_eq!(n1, 40, "page size is 40");
    assert_eq!(v1["metas"][0]["name"], "Film 01");
    assert_eq!(v1["metas"][39]["name"], "Film 40");
    // Page 2 (skip=40): the remaining 5 (Film 41..Film 45).
    let (_, v2) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes/genre=2026&skip=40.json",
    )
    .await;
    let metas = v2["metas"].as_array().unwrap();
    assert_eq!(metas.len(), 5);
    assert_eq!(metas[0]["name"], "Film 41");
    assert_eq!(metas[4]["name"], "Film 45");
}

#[tokio::test]
async fn catalog_pagination_client_url_shape() {
    // The AIOStreams client builds `{id}.json/{extra}` (`.json` trails the id,
    // not the extra) — the shape that used to 404 on every paged/filtered
    // request because `.json` was stripped before the extra was split off. The
    // other pagination test uses the `{id}/{extra}.json` shape, which always
    // worked; this one pins the client shape end-to-end through the real route.
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    for i in 1..=45 {
        let id = 200 + i;
        let title = format!("Film {i:02}");
        insert_movie(&pool, id, &title, None, None, None, None).await;
        insert_release(&pool, id, "2026-05-13", "Cannes Film Festival").await;
    }
    // Page 1 (client shape, no extra).
    let (st, v1) = get(&app, "/catalog/movie/community.filmfest.cannes.json").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v1["metas"].as_array().unwrap().len(), 40);
    // Page 2 (client shape, `{id}.json/skip=40`): the remaining 5.
    let (st, v2) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes.json/skip=40",
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "client-shape paged request must not 404"
    );
    let metas = v2["metas"].as_array().unwrap();
    assert_eq!(metas.len(), 5);
    assert_eq!(metas[0]["name"], "Film 41");
    assert_eq!(metas[4]["name"], "Film 45");
    // A filtered client-shape request also resolves (year + skip).
    let (st, v3) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes.json/genre=2026&skip=40",
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v3["metas"].as_array().unwrap().len(), 5);
}

#[tokio::test]
async fn catalog_page_size_is_configurable() {
    // `FILMFEST_CATALOG_PAGE_SIZE` is honored end-to-end: the manifest reports
    // it as `pageSize`, and the catalog uses it as the SQL `LIMIT`.
    let dir = tempfile::tempdir().unwrap();
    let page_size: i64 = 5;
    let app = make_app_with_page_size(dir.path(), page_size).await;
    let pool = app.daemon.store().pool();
    for i in 1..=12 {
        let id = 300 + i;
        insert_movie(&pool, id, &format!("Film {i:02}"), None, None, None, None).await;
        insert_release(&pool, id, "2026-05-13", "Cannes Film Festival").await;
    }
    // The manifest reports the configured page size.
    let (_, m) = get(&app, "/manifest.json").await;
    let cannes = m["catalogs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == "community.filmfest.cannes")
        .unwrap();
    assert_eq!(cannes["pageSize"], page_size);
    // The catalog honors it: 12 films over pages of 5 → 5, 5, 2.
    let (_, p1) = get(&app, "/catalog/movie/community.filmfest.cannes.json").await;
    assert_eq!(p1["metas"].as_array().unwrap().len(), 5);
    let (_, p2) = get(&app, "/catalog/movie/community.filmfest.cannes.json/skip=5").await;
    assert_eq!(p2["metas"].as_array().unwrap().len(), 5);
    let (_, p3) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes.json/skip=10",
    )
    .await;
    assert_eq!(p3["metas"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn catalog_year_value_is_percent_decoded() {
    // The AIOStreams client percent-encodes extra values (`encodeURIComponent`); axum
    // decodes the catch-all path, so a percent-encoded year must reach the (active) year
    // filter intact. If decoding failed, `genre=20%326` (not `2026`) would match nothing.
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    insert_movie(
        &pool,
        40,
        "In Two Thousand Twenty Six",
        None,
        None,
        None,
        None,
    )
    .await;
    insert_release(&pool, 40, "2026-05-13", "Cannes Film Festival").await;
    insert_movie(
        &pool,
        41,
        "In Two Thousand Twenty Four",
        None,
        None,
        None,
        None,
    )
    .await;
    insert_release(&pool, 41, "2024-05-13", "Cannes Film Festival").await;

    // %32 = '2': `20%326` decodes to `2026`.
    let (st, v) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes/genre=20%326.json",
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let names: Vec<&str> = v["metas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec!["In Two Thousand Twenty Six"],
        "percent-encoded year decodes to 2026"
    );
}

#[tokio::test]
async fn meta_shape_id_poster_releaseinfo_genres() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // One film with full meta; one with no poster (poster must be omitted).
    insert_movie(
        &pool,
        30,
        "Full Meta",
        Some("Drama,Romance"),
        Some("/abc123.jpg"),
        Some("An overview"),
        Some(120),
    )
    .await;
    insert_release(&pool, 30, "2026-05-13", "Cannes Film Festival").await;
    insert_movie(&pool, 31, "No Poster", None, None, None, None).await;
    insert_release(&pool, 31, "2026-05-13", "Cannes Film Festival").await;

    let (st, v) = get(
        &app,
        "/catalog/movie/community.filmfest.cannes/genre=2026.json",
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let metas = v["metas"].as_array().unwrap();

    let full = metas.iter().find(|m| m["name"] == "Full Meta").unwrap();
    assert_eq!(full["id"], "tmdb:30");
    assert_eq!(full["type"], "movie");
    assert_eq!(full["poster"], "https://image.tmdb.org/t/p/w300/abc123.jpg");
    assert_eq!(full["releaseInfo"], "2026");
    let genres: Vec<&str> = full["genres"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g.as_str().unwrap())
        .collect();
    assert_eq!(genres, vec!["Drama", "Romance"]);
    assert_eq!(full["description"], "An overview");

    let bare = metas.iter().find(|m| m["name"] == "No Poster").unwrap();
    assert_eq!(bare["id"], "tmdb:31");
    assert!(
        bare.get("poster").is_none(),
        "no poster_path → no poster key"
    );
}
