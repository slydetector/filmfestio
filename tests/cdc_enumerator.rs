//! I1 — the TMDB changes enumerator: pages `/movie/changes` for each complete
//! UTC day in `(processed_through, end_day]`, oldest-first, deduped across
//! days. Tests run against the shared local stub — no network in `cargo test`.

mod common;

use common::{Stub, resp};
use filmfestio::cdc::{EnumError, EnumOpts, enumerate, read_processed_through};
use filmfestio::config::Config;
use filmfestio::store::Store;
use filmfestio::tmdb::{TmdbClient, TmdbError};

/// The exact path the client requests for one day/page (query order is
/// preserved by reqwest). Key is always `k` in these tests.
fn changes_path(day: &str, page: u32) -> String {
    format!(
        "/movie/changes?language=en-US&include_image_language=null&start_date={day}&end_date={day}&page={page}&api_key=k"
    )
}

/// Build a `/movie/changes` list-page body with the given ids + `total_pages`.
fn changes_page(ids: &[i64], total_pages: i32) -> Vec<u8> {
    let results: Vec<serde_json::Value> = ids
        .iter()
        .map(|id| serde_json::json!({ "id": id, "change_key": "k", "action": "updated" }))
        .collect();
    serde_json::json!({
        "id": 0,
        "page": 1,
        "results": results,
        "total_pages": total_pages,
        "total_results": ids.len(),
    })
    .to_string()
    .into_bytes()
}

async fn client(stub: &Stub) -> TmdbClient {
    TmdbClient::with_base(&format!("http://{}", stub.addr), "k")
}

async fn store_in(dir: &std::path::Path) -> Store {
    let cfg = Config {
        data_dir: dir.to_path_buf(),
        ..Config::default()
    };
    Store::init(&cfg, None).await.unwrap()
}

/// I1.1 — a day spanning 2.5 pages (3 pages of ≤100) returns all 250 ids,
/// paging to `total_pages`. (A single day's list is unique — verified — so no
/// within-day dedup; cross-day dedup is I1.2.)
#[tokio::test]
async fn changed_ids_pages_to_completion() {
    let stub = Stub::spawn().await;
    let c = client(&stub).await;

    let p1: Vec<i64> = (1..=100).collect();
    let p2: Vec<i64> = (101..=200).collect();
    let p3: Vec<i64> = (201..=250).collect();

    stub.set(
        &changes_path("2026-11-17", 1),
        vec![resp(200, &changes_page(&p1, 3))],
    )
    .await;
    stub.set(
        &changes_path("2026-11-17", 2),
        vec![resp(200, &changes_page(&p2, 3))],
    )
    .await;
    stub.set(
        &changes_path("2026-11-17", 3),
        vec![resp(200, &changes_page(&p3, 3))],
    )
    .await;

    let cd = c.changed_ids_for_day("2026-11-17").await.unwrap();
    assert_eq!(cd.ids.len(), 250, "250 ids across 3 pages");
    assert_eq!(cd.pages, 3);
}

/// I1.2 — a 3-day gap processes only the complete days `(cursor, end]`,
/// oldest-first, deduped across days; the partial current day is excluded.
#[tokio::test]
async fn enumerate_oldest_first_deduped_excludes_current_day() {
    let stub = Stub::spawn().await;
    let c = client(&stub).await;

    // cdc_processed_through = 2026-11-15, end_day = 2026-11-17 → days 16, 17.
    // Day 16: [1,2,3]; day 17: [3,4,5] (3 is a cross-day duplicate).
    stub.set(
        &changes_path("2026-11-16", 1),
        vec![resp(200, &changes_page(&[1, 2, 3], 1))],
    )
    .await;
    stub.set(
        &changes_path("2026-11-17", 1),
        vec![resp(200, &changes_page(&[3, 4, 5], 1))],
    )
    .await;

    let r = enumerate(&c, "2026-11-15", "2026-11-17", EnumOpts::new())
        .await
        .unwrap();
    assert_eq!(r.ids, vec![1, 2, 3, 4, 5], "oldest-first, deduped");
    assert_eq!(r.total, 5);
    assert_eq!(r.pages, 2);
    assert_eq!(r.window_start_utc, "2026-11-16");
    assert_eq!(r.window_end_utc, "2026-11-17");
    // No route for the current day (2026-11-18): if the loop reached it the
    // stub would 404 → `Http { status: 404 }`. The Ok result proves it didn't.
}

/// I1.3 — a 422 (range too wide) is a clear `InvalidRange`, not a silent empty.
#[tokio::test]
async fn changed_ids_range_too_wide_is_invalidrange() {
    let stub = Stub::spawn().await;
    let c = client(&stub).await;
    stub.set(&changes_path("2026-11-17", 1), vec![resp(422, b"{}")])
        .await;
    let e = c.changed_ids_for_day("2026-11-17").await.unwrap_err();
    assert!(matches!(e, TmdbError::InvalidRange { .. }), "got {e:?}");
}

/// I1.4 — `limit` caps the final list; the enumerator only ever calls
/// `/movie/changes` (no detail endpoint exists in I1).
#[tokio::test]
async fn enumerate_limit_caps_id_list() {
    let stub = Stub::spawn().await;
    let c = client(&stub).await;
    // One day, one page, 100 distinct ids; limit 50 → the first 50.
    stub.set(
        &changes_path("2026-11-17", 1),
        vec![resp(200, &changes_page(&(1..=100).collect::<Vec<_>>(), 1))],
    )
    .await;
    let r = enumerate(
        &c,
        "2026-11-16",
        "2026-11-17",
        EnumOpts::new().with_limit(50),
    )
    .await
    .unwrap();
    assert_eq!(r.ids, (1..=50).collect::<Vec<_>>());
    assert_eq!(r.total, 50);
}

/// I1.5 — a `NULL` processed-through (no bootstrap/crawl yet) is a clear
/// `NoCursor`; the day loop never starts.
#[tokio::test]
async fn read_processed_through_null_is_nocursor() {
    let dir = tempfile::tempdir().unwrap();
    let store = store_in(dir.path()).await;
    let e = read_processed_through(&store.pool()).await.unwrap_err();
    assert!(matches!(e, EnumError::NoCursor), "got {e:?}");
}
