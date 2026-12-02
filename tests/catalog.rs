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
use serde_json::{Value, json};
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

/// Like `make_app`, but with a custom `base_url` (the `FILMFEST_BASE_URL`
/// knob) — for the reverse-proxy / external-URL tests.
async fn make_app_with_base_url(dir: &Path, base_url: &str) -> AppState {
    let cfg = Config {
        data_dir: dir.to_path_buf(),
        base_url: Some(base_url.to_string()),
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

/// POST a JSON body to `uri`; returns `(status, parsed-json)`.
async fn post_json(app: &AppState, uri: &str, body: &Value) -> (StatusCode, Value) {
    let res = router(app.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_string(body).unwrap()))
                .unwrap(),
        )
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

/// GET `uri`; returns `(status, content-type, body-as-string)` (for the HTML
/// configure page).
async fn get_text(app: &AppState, uri: &str) -> (StatusCode, String, String) {
    let res = router(app.clone())
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let st = res.status();
    let ct = res
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (st, ct, String::from_utf8_lossy(&body).into_owned())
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
         runtime, updated_at, updated_by) \
         VALUES (?1, ?2, ?2, '2020-01-01', ?3, ?4, ?5, ?6, '2026-01-01T00:00:00Z', 'crawl')",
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

// ── per-user config (`/{token}/` prefix; the config is stored in the DB) ──

/// Insert a `user_configs` row directly (bypassing the writer) for a test.
async fn insert_user_config(pool: &SqlitePool, token: &str, config_json: &str) {
    sqlx::query(
        "INSERT INTO user_configs (token, config_json, created_at, updated_at) \
         VALUES (?1, ?2, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
    )
    .bind(token)
    .bind(config_json)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn manifest_token_adds_user_shelves_to_built_in_four() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // A "Venice" film (matches the user shelf's search term).
    insert_movie(&pool, 60, "A Venice Film", None, None, None, None).await;
    insert_release(&pool, 60, "2026-09-02", "Venice Film Festival").await;
    // A stored config with one shelf.
    insert_user_config(
        &pool,
        "tok1",
        r#"{"shelves":[{"id":"a1b2c3","name":"Venice","search":"venice film festival"}]}"#,
    )
    .await;

    let (st, v) = get(&app, "/tok1/manifest.json").await;
    assert_eq!(st, StatusCode::OK);

    let cats = v["catalogs"].as_array().unwrap();
    assert_eq!(cats.len(), 5, "built-in four + one user shelf");
    let ids: Vec<&str> = cats.iter().map(|c| c["id"].as_str().unwrap()).collect();
    assert_eq!(
        ids,
        vec![
            "community.filmfest.cannes",
            "community.filmfest.tiff",
            "community.filmfest.berlinale",
            "community.filmfest.sundance",
            "community.filmfest.a1b2c3"
        ]
    );
    // The user shelf has the right name + its own year options (2026).
    let venice = &cats[4];
    assert_eq!(venice["name"], "Venice");
    let genre_extra = venice["extra"]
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
        "venice year options include 2026, got {opts:?}"
    );
}

#[tokio::test]
async fn manifest_token_unknown_token_falls_back_to_built_in_four() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    // No `user_configs` row for "nope" → built-in four only, no 500.
    let (st, v) = get(&app, "/nope/manifest.json").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        v["catalogs"].as_array().unwrap().len(),
        4,
        "unknown token → built-in four only"
    );
}

#[tokio::test]
async fn manifest_token_bad_config_json_falls_back_to_built_in_four() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // Valid token, malformed JSON → built-in four only, no 500.
    insert_user_config(&pool, "bad", "not json").await;
    let (st, v) = get(&app, "/bad/manifest.json").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        v["catalogs"].as_array().unwrap().len(),
        4,
        "bad config_json → built-in four only"
    );
}

#[tokio::test]
async fn catalog_token_returns_user_shelf_films() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // A "Venice" film (matches the shelf's search) and a "Cannes" film (not).
    insert_movie(&pool, 70, "A Venice Film", None, None, None, None).await;
    insert_release(&pool, 70, "2026-09-02", "Venice Film Festival").await;
    insert_movie(&pool, 71, "A Cannes Film", None, None, None, None).await;
    insert_release(&pool, 71, "2026-05-13", "Cannes Film Festival").await;
    insert_user_config(
        &pool,
        "tok1",
        r#"{"shelves":[{"id":"a1b2c3","name":"Venice","search":"venice film festival"}]}"#,
    )
    .await;

    let (st, v) = get(&app, "/tok1/catalog/movie/community.filmfest.a1b2c3.json").await;
    assert_eq!(st, StatusCode::OK);
    let names: Vec<&str> = v["metas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec!["A Venice Film"],
        "only the shelf's search term matches"
    );
}

#[tokio::test]
async fn catalog_token_404_for_unknown_shelf_id() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    insert_user_config(
        &pool,
        "tok1",
        r#"{"shelves":[{"id":"a1b2c3","name":"Venice","search":"venice film festival"}]}"#,
    )
    .await;
    // "zzz" is neither a built-in nor in the stored config → 404.
    let (st, _) = get(&app, "/tok1/catalog/movie/community.filmfest.zzz.json").await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn catalog_token_built_in_matches_no_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    insert_movie(&pool, 80, "A Cannes Film", None, None, None, None).await;
    insert_release(&pool, 80, "2026-05-13", "Cannes Film Festival").await;
    insert_user_config(
        &pool,
        "tok1",
        r#"{"shelves":[{"id":"a1b2c3","name":"Venice","search":"venice film festival"}]}"#,
    )
    .await;
    // Built-in via the token prefix.
    let (_, v_prefixed) = get(&app, "/tok1/catalog/movie/community.filmfest.cannes.json").await;
    // Built-in without the prefix.
    let (_, v_plain) = get(&app, "/catalog/movie/community.filmfest.cannes.json").await;
    assert_eq!(
        v_prefixed["metas"], v_plain["metas"],
        "built-in resolves identically with/without the token prefix"
    );
}

// ── I3: the preview endpoint + the configure/save path ──

#[tokio::test]
async fn search_returns_count_and_films() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    insert_movie(&pool, 1001, "Venice One", None, None, None, None).await;
    insert_release(&pool, 1001, "2024-09-01", "Venice Film Festival").await;
    insert_movie(&pool, 1002, "Venice Two", None, None, None, None).await;
    insert_release(&pool, 1002, "2024-09-02", "Venice Film Festival").await;

    let (st, v) = get(&app, "/api/search?note=venice&limit=20").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["count"], 2);
    let films = v["films"].as_array().unwrap();
    assert_eq!(films.len(), 2);
    // The films are full metas (the tmdb id + name + the year as releaseInfo).
    assert_eq!(films[0]["id"], "tmdb:1001");
    assert_eq!(films[0]["name"], "Venice One");
    assert_eq!(films[0]["releaseInfo"], "2024");
    // The notes breakdown: both films share one note.
    let notes = v["notes"].as_array().unwrap();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0]["note"], "Venice Film Festival");
    assert_eq!(notes[0]["count"], 2);
}

#[tokio::test]
async fn search_notes_breakdown_desc_by_count() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // Three films under "Venice Film Festival", one under "Venice Days" — a
    // broad term that hits two distinct notes.
    for i in 0..3 {
        insert_movie(&pool, 3000 + i, &format!("VFF {i}"), None, None, None, None).await;
        insert_release(&pool, 3000 + i, "2024-09-01", "Venice Film Festival").await;
    }
    insert_movie(&pool, 3100, "Venice Days Film", None, None, None, None).await;
    insert_release(&pool, 3100, "2024-09-05", "Venice Days").await;

    let (st, v) = get(&app, "/api/search?note=venice&limit=20").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["count"], 4);
    // The notes are the distinct matched notes, ordered by count DESC.
    let notes = v["notes"].as_array().unwrap();
    assert_eq!(notes.len(), 2);
    assert_eq!(notes[0]["note"], "Venice Film Festival");
    assert_eq!(notes[0]["count"], 3);
    assert_eq!(notes[1]["note"], "Venice Days");
    assert_eq!(notes[1]["count"], 1);
}

#[tokio::test]
async fn search_empty_note_returns_zero() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    insert_movie(&pool, 1001, "Venice One", None, None, None, None).await;
    insert_release(&pool, 1001, "2024-09-01", "Venice Film Festival").await;

    // No `note` at all → an empty result (no 500, not "match everything").
    let (st, v) = get(&app, "/api/search").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["count"], 0);
    assert!(v["films"].as_array().unwrap().is_empty());

    // An empty `note` → the same.
    let (st, v) = get(&app, "/api/search?note=").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["count"], 0);
}

#[tokio::test]
async fn search_limit_caps_films_but_not_count() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    for i in 0..5 {
        insert_movie(
            &pool,
            2000 + i,
            &format!("Fest {i}"),
            None,
            None,
            None,
            None,
        )
        .await;
        insert_release(&pool, 2000 + i, "2024-01-01", "big fest").await;
    }

    let (st, v) = get(&app, "/api/search?note=fest&limit=2").await;
    assert_eq!(st, StatusCode::OK);
    // The count is the full match total; the films are capped at `limit`.
    assert_eq!(v["count"], 5);
    assert_eq!(v["films"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn search_note_match_is_exact_phrase_not_reordered() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // Exact phrase (matches), reordered words (no match), missing word (no
    // match) — FTS5 phrase semantics, unlike the old `LIKE %term%`.
    insert_movie(&pool, 3000, "Exact Phrase", None, None, None, None).await;
    insert_release(&pool, 3000, "2024-01-01", "Cannes Film Festival").await;
    insert_movie(&pool, 3001, "Reordered", None, None, None, None).await;
    insert_release(&pool, 3001, "2024-01-01", "Film Festival Cannes").await;
    insert_movie(&pool, 3002, "Missing Word", None, None, None, None).await;
    insert_release(&pool, 3002, "2024-01-01", "Cannes Film").await;

    let (st, v) = get(&app, "/api/search?note=cannes%20film%20festival&limit=10").await;
    assert_eq!(st, StatusCode::OK);
    // Only the exact-phrase note matches; reordered + missing-word do not.
    assert_eq!(v["count"], 1, "exact phrase only, not reordered/missing");
    assert_eq!(v["films"][0]["name"], "Exact Phrase");
}

#[tokio::test]
async fn search_note_match_is_case_insensitive() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;
    let pool = app.daemon.store().pool();
    // Uppercase note matches the lowercase term (FTS5 default tokenizer is
    // case-insensitive, like the old `lower(note) LIKE`).
    insert_movie(&pool, 3100, "Upper", None, None, None, None).await;
    insert_release(&pool, 3100, "2024-01-01", "CANNES FILM FESTIVAL").await;

    let (st, v) = get(&app, "/api/search?note=cannes%20film%20festival&limit=10").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["count"], 1, "case-insensitive phrase match");
}

#[tokio::test]
async fn configure_page_serves_html() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;

    let (st, ct, body) = get_text(&app, "/configure").await;
    assert_eq!(st, StatusCode::OK);
    assert!(ct.starts_with("text/html"), "served as HTML: {ct}");
    assert!(body.contains("Configure your festival shelves"));

    // The per-user configure URL serves the same page.
    let (st, _, _) = get_text(&app, "/abc123/configure").await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn save_config_no_token_creates_and_stores() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;

    // POST /api/config with no `token` → a new short token + the URLs.
    let (st, v) = post_json(
        &app,
        "/api/config",
        &json!({
            "shelves": [ { "id": "abc123", "name": "Venice", "search": "venice film festival" } ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let token = v["token"].as_str().unwrap().to_string();
    // The token is short (≤ 12 chars) and URL-safe (no `/`, `+`, `=`).
    assert!(token.len() <= 12, "token too long: {token}");
    assert!(
        token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    );
    assert!(
        v["install_url"]
            .as_str()
            .unwrap()
            .ends_with(&format!("/{token}/manifest.json"))
    );
    assert!(
        v["configure_url"]
            .as_str()
            .unwrap()
            .ends_with(&format!("/{token}/configure"))
    );

    // The config is stored: the token's manifest serves the user's shelf.
    let (st, m) = get(&app, &format!("/{token}/manifest.json")).await;
    assert_eq!(st, StatusCode::OK);
    let ids: Vec<&str> = m["catalogs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["id"].as_str().unwrap())
        .collect();
    assert!(ids.iter().any(|i| i.ends_with("abc123")));
}

#[tokio::test]
async fn save_config_existing_token_updates_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;

    // Create a config (no token) → get the token.
    let (st, v) = post_json(
        &app,
        "/api/config",
        &json!({ "shelves": [ { "id": "s1", "name": "Venice", "search": "venice" } ] }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let token = v["token"].as_str().unwrap().to_string();

    // Update in place (same token, a second shelf) → the same token is returned.
    let (st, v) = post_json(
        &app,
        "/api/config",
        &json!({
            "token": token,
            "shelves": [
                { "id": "s1", "name": "Venice", "search": "venice" },
                { "id": "s2", "name": "Berlin", "search": "berlin" },
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        v["token"].as_str().unwrap(),
        token,
        "the token is stable across edits (stable install URL)"
    );

    // The manifest reflects the update (both shelves present).
    let (st, m) = get(&app, &format!("/{token}/manifest.json")).await;
    assert_eq!(st, StatusCode::OK);
    let ids: Vec<&str> = m["catalogs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["id"].as_str().unwrap())
        .collect();
    assert!(ids.iter().any(|i| i.ends_with("s1")));
    assert!(ids.iter().any(|i| i.ends_with("s2")));
}

#[tokio::test]
async fn save_config_install_url_uses_base_url() {
    let dir = tempfile::tempdir().unwrap();
    // A reverse-proxy external URL (HTTPS, a different host, a path prefix).
    let app = make_app_with_base_url(dir.path(), "https://films.example.com/filmfest").await;

    let (st, v) = post_json(
        &app,
        "/api/config",
        &json!({ "shelves": [ { "id": "s1", "name": "Venice", "search": "venice" } ] }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let token = v["token"].as_str().unwrap();
    // The URLs use the external base URL (not the daemon's bind host:port),
    // including the path prefix.
    assert_eq!(
        v["install_url"].as_str().unwrap(),
        &format!("https://films.example.com/filmfest/{token}/manifest.json")
    );
    assert_eq!(
        v["configure_url"].as_str().unwrap(),
        &format!("https://films.example.com/filmfest/{token}/configure")
    );
}

#[tokio::test]
async fn manifest_logo_uses_base_url() {
    let dir = tempfile::tempdir().unwrap();
    let app = make_app_with_base_url(dir.path(), "https://films.example.com/filmfest/").await;

    let (st, m) = get(&app, "/manifest.json").await;
    assert_eq!(st, StatusCode::OK);
    // The trailing slash is trimmed (no `//logo.png`).
    assert_eq!(m["logo"], "https://films.example.com/filmfest/logo.png");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_requests_log_at_trace() {
    use std::sync::MutexGuard;
    use tracing_subscriber::fmt::MakeWriter;

    // A capturing writer (a thread-local subscriber via `with_default` takes
    // precedence over the global one from `log::init()` for the request's
    // thread), so we can assert the per-request trace lines are emitted.
    struct BufWriter(Arc<std::sync::Mutex<Vec<u8>>>);
    struct GuardWriter<'a>(MutexGuard<'a, Vec<u8>>);
    impl<'a> std::io::Write for GuardWriter<'a> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.0.flush()
        }
    }
    impl<'a> MakeWriter<'a> for BufWriter {
        type Writer = GuardWriter<'a>;
        fn make_writer(&'a self) -> Self::Writer {
            GuardWriter(self.0.lock().unwrap())
        }
    }
    let buf = Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(BufWriter(buf.clone()))
        .with_max_level(tracing::Level::TRACE)
        .finish();

    let dir = tempfile::tempdir().unwrap();
    let app = make_app(dir.path()).await;

    // Run the request with the capturing subscriber as the thread-local default.
    tokio::task::block_in_place(|| {
        tracing::subscriber::with_default(subscriber, || {
            tokio::runtime::Handle::current().block_on(async {
                let (st, _) = get(&app, "/manifest.json").await;
                assert_eq!(st, StatusCode::OK);
            });
        });
    });

    let out = String::from_utf8_lossy(&buf.lock().unwrap()).to_string();
    assert!(
        out.contains("http response"),
        "no response trace line: {out}"
    );
    assert!(
        !out.contains("http request"),
        "request line should not be logged: {out}"
    );
    assert!(out.contains("/manifest.json"), "no uri in trace: {out}");
}
