//! TMDB client: fixture parse of detail + release_dates,
//! status-based error classification against the local stub, key
//! validation, and `Retry-After` extraction on 429. No network in cargo
//! test.

mod common;

use common::{Stub, gz_bytes, resp, resp_headers};
use filmfestio::tmdb::{self, TmdbClient, TmdbError};
use std::time::Duration;

/// The real 2026-11-15 response for Minotaur (848700), with
/// `append_to_response=release_dates` — 44 countries, 94 type-1 rows.
const FIXTURE: &str = include_str!("fixtures/minotaur_848700.json");
/// Exact path the client requests (query order is preserved by reqwest).
const MOVIE_PATH: &str = "/movie/848700?language=en-US&append_to_response=release_dates&api_key=k";
const CONFIG_PATH: &str = "/configuration?api_key=k";

#[tokio::test]
async fn parse_minotaur_fixture_to_flat_columns() {
    let p = tmdb::parse_movie(FIXTURE).unwrap();
    let m = &p.movie;
    assert_eq!(m.id, 848700);
    assert_eq!(m.title.as_deref(), Some("Minotaur"));
    assert_eq!(m.original_title.as_deref(), Some("Minotaure"));
    assert_eq!(m.original_language.as_deref(), Some("fr"));
    assert_eq!(m.movie_status.as_deref(), Some("Released"));
    assert_eq!(m.release_date.as_deref(), Some("2026-10-14"));
    assert_eq!(m.runtime, Some(142));
    assert!(!m.video);
    assert_eq!(m.imdb_id.as_deref(), Some("tt37118301"));
    assert!(m.vote_average.is_some_and(|v| (v - 7.39).abs() < 1e-6));
    assert_eq!(m.vote_count, Some(50));
    assert_eq!(m.genres, "Drama,Crime,Thriller");
    assert!(m.production_countries.starts_with("France,"));
    assert_eq!(m.spoken_languages, "Pусский");
    assert_eq!(m.budget, Some(7_500_000));
    assert_eq!(m.revenue, Some(386_999));
}

#[test]
fn parse_minotaur_fixture_premiere_row_count() {
    let p = tmdb::parse_movie(FIXTURE).unwrap();
    let t1 = p.releases.iter().filter(|r| r.release_type == 1).count();
    assert_eq!(t1, 94, "expected 94 type-1 (premiere) rows");
}

#[test]
fn release_rows_normalize_nulls_and_truncate_date() {
    let p = tmdb::parse_movie(FIXTURE).unwrap();
    // First country is AR; its type-1 row has a note and an empty cert.
    let first = p
        .releases
        .iter()
        .find(|r| r.country == "AR" && r.release_type == 1)
        .unwrap();
    assert_eq!(first.release_date, "2026-10-22"); // from 2026-10-22T00:00:00.000Z
    assert!(!first.note.is_empty());
    assert_eq!(first.certification, "");
    // An entry with an empty note stays '' (not null/missing).
    let empty_note = p
        .releases
        .iter()
        .find(|r| r.release_type == 3 && r.certification == "+13")
        .unwrap();
    assert_eq!(empty_note.note, "");
    // Every row carries a concrete YYYY-MM-DD date (no empty dates survive).
    assert!(p.releases.iter().all(|r| r.release_date.len() == 10));
}

#[tokio::test]
async fn http_status_maps_to_typed_error() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    let c = TmdbClient::with_base(&base, "k");

    stub.set(MOVIE_PATH, vec![resp(200, FIXTURE.as_bytes())])
        .await;
    assert!(c.movie(848700).await.is_ok());

    stub.set(MOVIE_PATH, vec![resp(404, b"{}")]).await;
    assert!(matches!(
        c.movie(848700).await,
        Err(TmdbError::NotFound { id: 848700, .. })
    ));

    stub.set(MOVIE_PATH, vec![resp(401, b"{}")]).await;
    assert!(matches!(c.movie(848700).await, Err(TmdbError::Auth { .. })));
    stub.set(MOVIE_PATH, vec![resp(403, b"{}")]).await;
    assert!(matches!(c.movie(848700).await, Err(TmdbError::Auth { .. })));

    stub.set(MOVIE_PATH, vec![resp(500, b"{}")]).await;
    assert!(matches!(
        c.movie(848700).await,
        Err(TmdbError::Server { status: 500, .. })
    ));
}

#[tokio::test]
async fn gzipped_movie_response_decompresses_and_parses() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    let c = TmdbClient::with_base(&base, "k");

    stub.set(
        MOVIE_PATH,
        vec![resp_headers(
            200,
            &gz_bytes(FIXTURE.as_bytes()),
            vec![("Content-Encoding".into(), "gzip".into())],
        )],
    )
    .await;
    let p = c.movie(848700).await.unwrap();
    assert_eq!(p.movie.id, 848700);
    assert_eq!(p.movie.title.as_deref(), Some("Minotaur"));
}

#[tokio::test]
async fn connection_refused_is_network_error() {
    // Bind then drop a listener → the port is closed → connect refused.
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    let c = TmdbClient::with_base(&format!("http://{addr}"), "k");
    assert!(matches!(c.movie(1).await, Err(TmdbError::Network(_))));
}

#[tokio::test]
async fn validate_key_200_ok_and_401_auth() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    let c = TmdbClient::with_base(&base, "k");

    stub.set(CONFIG_PATH, vec![resp(200, b"{}")]).await;
    assert!(c.validate_key().await.is_ok());

    stub.set(CONFIG_PATH, vec![resp(401, b"{}")]).await;
    assert!(matches!(
        c.validate_key().await.unwrap_err(),
        TmdbError::Auth { status: 401, .. }
    ));
}

#[tokio::test]
async fn rate_limited_429_extracts_retry_after() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    let c = TmdbClient::with_base(&base, "k");

    stub.set(
        MOVIE_PATH,
        vec![resp_headers(
            429,
            b"{}",
            vec![("Retry-After".to_string(), "10".to_string())],
        )],
    )
    .await;
    match c.movie(848700).await.unwrap_err() {
        TmdbError::RateLimited { retry_after, .. } => {
            assert_eq!(retry_after, Some(Duration::from_secs(10)));
        }
        other => panic!("expected RateLimited, got {other:?}"),
    }
}

/// A `/movie/changes` page: `total_pages`/`total_results` + `ids`.
fn changes_page(total_pages: i32, total_results: i32, ids: &[i64]) -> String {
    let results: Vec<String> = ids.iter().map(|id| format!("{{\"id\":{id}}}")).collect();
    format!(
        "{{\"total_pages\":{total_pages},\"total_results\":{total_results},\"results\":[{}]}}",
        results.join(",")
    )
}

/// The exact path the client requests for a day's page.
fn changes_path(day: &str, page: u32) -> String {
    format!(
        "/movie/changes?language=en-US&include_image_language=null&start_date={day}&end_date={day}&page={page}&api_key=k"
    )
}

#[tokio::test]
async fn changed_ids_for_day_truncates_on_invalid_page() {
    let stub = Stub::spawn().await;
    let c = TmdbClient::with_base(&format!("http://{}", stub.addr), "k");
    let day = "2026-12-20";
    stub.set(
        &changes_path(day, 1),
        vec![resp(
            200,
            changes_page(5, 500, &(1..101).collect::<Vec<_>>()).as_bytes(),
        )],
    )
    .await;
    stub.set(
        &changes_path(day, 2),
        vec![resp(
            200,
            changes_page(5, 500, &(101..201).collect::<Vec<_>>()).as_bytes(),
        )],
    )
    .await;
    // Page 3: the cap — TMDB 400s with status_code 22 ("Invalid page").
    stub.set(
        &changes_path(day, 3),
        vec![resp(
            400,
            br#"{"status_code":22,"status_message":"Invalid page: max at 500"}"#,
        )],
    )
    .await;

    let r = c.changed_ids_for_day(day).await.unwrap();
    assert!(r.truncated, "expected the day to be truncated");
    assert_eq!(r.pages, 2);
    assert_eq!(r.total_pages, 5);
    assert_eq!(r.total_results, 500);
    assert_eq!(r.ids.len(), 200);
}

#[tokio::test]
async fn changed_ids_for_day_real_400_carries_exchange() {
    let stub = Stub::spawn().await;
    let c = TmdbClient::with_base(&format!("http://{}", stub.addr), "k");
    let day = "2026-12-20";
    // A real 400 (bad date, status_code 23) on page 1 → not the cap → Err with the exchange.
    stub.set(
        &changes_path(day, 1),
        vec![resp(
            400,
            br#"{"status_code":23,"status_message":"Invalid date"}"#,
        )],
    )
    .await;

    let err = c.changed_ids_for_day(day).await.unwrap_err();
    let ex = err.exchange().expect("expected an exchange on the 400");
    assert_eq!(ex.status, 400);
    assert_eq!(ex.method, "GET");
    assert!(
        ex.url.contains("api_key=***"),
        "api_key should be masked: {}",
        ex.url
    );
    assert!(
        ex.url.contains("page=1"),
        "url should include the page: {}",
        ex.url
    );
    assert!(
        ex.body.contains("Invalid date"),
        "body should be retained: {}",
        ex.body
    );
}
