//! I3 — the CDC pipeline: enumerate `(cursor, yesterday_utc]`, re-fetch every
//! id (200 → upsert `updated_by='cdc'`, 404 → delete the row), then advance the
//! cursor + record the run **only on a non-aborted run**. The cache is OFF here
//! (`build_source` returns the plain client, so no real Valkey is needed); the
//! `Refresh` cache behavior itself is covered in `tmdb_cache.rs`. The pipeline
//! logic (enumerate + upsert/delete + cursor advance) is what I3 tests.

mod common;

use common::{Stub, resp};
use filmfest::config::Config;
use filmfest::state::{CdcRunError, CrawlConfig, Daemon};
use filmfest::store::Store;
use filmfest::tmdb::TmdbClient;
use jiff::tz::TimeZone;
use jiff::{Span, Timestamp};
use std::sync::Arc;
use std::time::Duration;

/// The UTC date `offset` days before today (the window is computed from the
/// real clock in `run_cdc`: `end_day = yesterday`).
fn day(offset: i64) -> String {
    let today = Timestamp::now().to_zoned_datetime(TimeZone::UTC).date();
    (today - Span::new().days(offset)).to_string()
}

/// The exact `/movie/changes` path for one complete day (query order preserved
/// by reqwest; key is always `k`).
fn changes_path(d: &str) -> String {
    format!(
        "/movie/changes?language=en-US&include_image_language=null&start_date={d}&end_date={d}&page=1&api_key=k"
    )
}

/// A changes-list page body (one page, `total_pages: 1`).
fn changes_page(ids: &[i64]) -> Vec<u8> {
    let results: Vec<serde_json::Value> = ids
        .iter()
        .map(|id| serde_json::json!({ "id": *id, "change_key": "k", "action": "updated" }))
        .collect();
    serde_json::json!({
        "id": 0, "page": 1, "results": results, "total_pages": 1, "total_results": ids.len(),
    })
    .to_string()
    .into_bytes()
}

/// The exact movie-detail path for one id.
fn movie_path(id: i64) -> String {
    format!("/movie/{id}?language=en-US&append_to_response=release_dates&api_key=k")
}

/// A minimal valid movie body (every `Raw` field is `#[serde(default)]`).
fn movie_body(id: i64) -> Vec<u8> {
    serde_json::json!({
        "id": id,
        "title": "Film",
        "original_title": "Film",
        "original_language": "en",
        "status": "Released",
        "release_date": "2025-05-01",
        "runtime": 120,
        "release_dates": { "results": [
            { "iso_3166_1": "FR", "release_dates": [
                { "iso_639_1": "fr", "type": 6, "date": "2025-06-01", "note": "Some Fest" }
            ] }
        ] }
    })
    .to_string()
    .into_bytes()
}

/// The `validate_key` path.
const CONFIG: &str = "/configuration?api_key=k";

/// A daemon (cache OFF) against a stub TMDB. Returns the daemon + the store +
/// the temp data dir (must outlive the store).
async fn daemon(stub: &Stub) -> (Arc<Daemon>, Arc<Store>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::init(
            &Config {
                data_dir: dir.path().to_path_buf(),
                ..Config::default()
            },
            None,
        )
        .await
        .unwrap(),
    );
    let client = TmdbClient::with_base(&format!("http://{}", stub.addr), "k");
    let crawl = CrawlConfig {
        rps: 100,
        workers: 4,
        retries: 1,
        progress_interval: Duration::ZERO, // off
        crawl_limit: None,
        cache_url: None, // cache OFF → plain client (no Valkey needed)
    };
    let d = Daemon::new(
        store.clone(),
        "http://seed.example/".to_string(),
        Arc::new(client),
        crawl,
        Duration::ZERO,
    );
    (d, store, dir)
}

/// Establish the `cdc_processed_through` cursor directly (the production path
/// is a prior crawl run; this just opens a window for the test).
async fn set_cursor(store: &Store, d: &str) {
    sqlx::query("UPDATE app_state SET cdc_processed_through = ?1 WHERE id = 1")
        .bind(d)
        .execute(&store.pool())
        .await
        .unwrap();
}

/// Insert a `tmdb_movies` row directly (a prior crawl wrote it) for the delete
/// test.
async fn seed_movie_row(store: &Store, id: i64) {
    sqlx::query(
        "INSERT INTO tmdb_movies (id, title, original_title, original_language, updated_at, updated_by, details_json) \
         VALUES (?1, 'Film', 'Film', 'en', '2026-07-01T00:00:00Z', 'crawl', '{}')",
    )
    .bind(id)
    .execute(&store.pool())
    .await
    .unwrap();
}

/// Stub the happy-path routes: a valid key, an empty prior day, and a change on
/// `yesterday` for the given ids.
async fn stub_changes(stub: &Stub, ids: &[i64]) {
    stub.set(CONFIG, vec![resp(200, b"{}")]).await;
    stub.set(&changes_path(&day(2)), vec![resp(200, &changes_page(&[]))])
        .await;
    stub.set(&changes_path(&day(1)), vec![resp(200, &changes_page(ids))])
        .await;
}

/// I3.1 — a 200 re-fetch upserts the row stamped `updated_by='cdc'`, advances
/// the cursor to the last complete day, and records a `cdc` run row.
#[tokio::test]
async fn cdc_200_upserts_cdc() {
    let stub = Stub::spawn().await;
    stub_changes(&stub, &[5]).await;
    stub.set(&movie_path(5), vec![resp(200, &movie_body(5))])
        .await;

    let (d, store, _dir) = daemon(&stub).await;
    set_cursor(&store, &day(3)).await;

    let rep = d.run_cdc(None).await.expect("cdc run ok");
    assert!(!rep.aborted);
    assert_eq!(rep.ids, 1, "the changed movie was enumerated");
    assert_eq!(rep.upserts, 1, "the 200 was upserted");
    assert_eq!(rep.deletions, 0);
    assert_eq!(rep.window_end_utc, day(1));

    let ub: String = sqlx::query_scalar("SELECT updated_by FROM tmdb_movies WHERE id = 5")
        .fetch_one(&store.pool())
        .await
        .unwrap();
    assert_eq!(ub, "cdc", "the CDC re-fetch stamped updated_by='cdc'");

    let cur: String =
        sqlx::query_scalar("SELECT cdc_processed_through FROM app_state WHERE id = 1")
            .fetch_one(&store.pool())
            .await
            .unwrap();
    assert_eq!(cur, day(1), "the cursor advanced to the last complete day");

    let kind: Option<String> = sqlx::query_scalar("SELECT kind FROM tmdb_runs")
        .fetch_one(&store.pool())
        .await
        .unwrap();
    assert_eq!(kind.as_deref(), Some("cdc"), "a cdc run row was recorded");

    store.close().await.unwrap();
}

/// I3.2 — a 404 re-fetch deletes the row (a deletion, not a `not_found`).
#[tokio::test]
async fn cdc_404_deletes() {
    let stub = Stub::spawn().await;
    stub_changes(&stub, &[5]).await;
    stub.set(&movie_path(5), vec![resp(404, b"{}")]).await;

    let (d, store, _dir) = daemon(&stub).await;
    seed_movie_row(&store, 5).await; // a prior crawl wrote it
    set_cursor(&store, &day(3)).await;

    let rep = d.run_cdc(None).await.expect("cdc run ok");
    assert_eq!(rep.deletions, 1, "the 404 deleted the movie");
    assert_eq!(rep.upserts, 0);

    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies WHERE id = 5")
        .fetch_one(&store.pool())
        .await
        .unwrap();
    assert_eq!(n, 0, "the movie row was deleted");

    store.close().await.unwrap();
}

/// I3.3 — a `NULL` processed-through (no crawl/cdc yet) is a clear `NoCursor`.
#[tokio::test]
async fn cdc_no_cursor() {
    let stub = Stub::spawn().await;
    let (d, store, _dir) = daemon(&stub).await;
    let e = d.run_cdc(None).await.unwrap_err();
    assert!(
        matches!(e, CdcRunError::NoCursor),
        "fresh db → NoCursor: {e:?}"
    );
    store.close().await.unwrap();
}

/// I3.4 — a bad key aborts the run: a failed `cdc` run row is recorded and the
/// cursor is **not** advanced.
#[tokio::test]
async fn cdc_bad_key_aborts_no_advance() {
    let stub = Stub::spawn().await;
    stub.set(CONFIG, vec![resp(401, b"{}")]).await;

    let (d, store, _dir) = daemon(&stub).await;
    set_cursor(&store, &day(3)).await;

    let e = d.run_cdc(None).await.unwrap_err();
    assert!(matches!(e, CdcRunError::Key(_)), "bad key → Key: {e:?}");

    let cur: String =
        sqlx::query_scalar("SELECT cdc_processed_through FROM app_state WHERE id = 1")
            .fetch_one(&store.pool())
            .await
            .unwrap();
    assert_eq!(cur, day(3), "cursor unchanged after an aborted run");

    let status: Option<String> = sqlx::query_scalar(
        "SELECT json_extract(detail, '$.status') FROM tmdb_runs WHERE kind = 'cdc'",
    )
    .fetch_one(&store.pool())
    .await
    .unwrap();
    assert_eq!(
        status.as_deref(),
        Some("failed"),
        "a failed cdc run row was recorded"
    );

    store.close().await.unwrap();
}

/// I3.5 — `limit` caps the enumerated ids (a trial run): only the first id is
/// re-fetched.
#[tokio::test]
async fn cdc_limit_caps_ids() {
    let stub = Stub::spawn().await;
    stub_changes(&stub, &[5, 6]).await;
    stub.set(&movie_path(5), vec![resp(200, &movie_body(5))])
        .await;

    let (d, store, _dir) = daemon(&stub).await;
    set_cursor(&store, &day(3)).await;

    let rep = d.run_cdc(Some(1)).await.expect("cdc run ok");
    assert_eq!(rep.ids, 1, "limit=1 capped the enumerated ids");
    assert_eq!(rep.upserts, 1);

    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies")
        .fetch_one(&store.pool())
        .await
        .unwrap();
    assert_eq!(n, 1, "only the first id was fetched/upserted");

    store.close().await.unwrap();
}
