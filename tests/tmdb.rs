//! TMDB client: fixture parse of detail + release_dates,
//! status-based error classification against the local stub, key
//! validation, and `Retry-After` extraction on 429. No network in cargo
//! test.

mod common;

use common::{Stub, resp, resp_headers};
use filmfest::tmdb::{self, TmdbClient, TmdbError};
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
    // details_json is a valid, compact re-serialization of the object.
    let v: serde_json::Value = serde_json::from_str(&m.details_json).unwrap();
    assert_eq!(v.get("id").and_then(|x| x.as_i64()), Some(848700));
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
        Err(TmdbError::NotFound { id: 848700 })
    ));

    stub.set(MOVIE_PATH, vec![resp(401, b"{}")]).await;
    assert!(matches!(c.movie(848700).await, Err(TmdbError::Auth { .. })));
    stub.set(MOVIE_PATH, vec![resp(403, b"{}")]).await;
    assert!(matches!(c.movie(848700).await, Err(TmdbError::Auth { .. })));

    stub.set(MOVIE_PATH, vec![resp(500, b"{}")]).await;
    assert!(matches!(
        c.movie(848700).await,
        Err(TmdbError::Server { status: 500 })
    ));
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
        TmdbError::Auth { status: 401 }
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
        TmdbError::RateLimited { retry_after } => {
            assert_eq!(retry_after, Some(Duration::from_secs(10)));
        }
        other => panic!("expected RateLimited, got {other:?}"),
    }
}
