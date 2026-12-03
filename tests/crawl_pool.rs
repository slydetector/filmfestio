//! Crawl pool: the per-request lifecycle against a local stub — 200 → write,
//! 404 → no write (no retry), 5xx → backoff + retry, 401 → abort, 429 →
//! honor `Retry-After` (else backoff), and bounded-queue backpressure. Uses a
//! real writer over temp SQLite.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{Stub, resp, resp_headers};
use filmfestio::config::Config;
use filmfestio::crawl::pool::{self, CrawlProgress, PoolConfig};
use filmfestio::store::Store;
use filmfestio::tmdb::TmdbClient;
use tokio_util::sync::CancellationToken;

/// Minotaur response (94 type-1 rows) — the 200 fixture. Its body id is 848700,
/// so the writer (which persists the body's id) lands a row for that id.
const FIXTURE: &str = include_str!("fixtures/minotaur_848700.json");
const MOVIE_ID: i64 = 848700;
/// A minimal 200 body with a caller-supplied id (one release) for the
/// backpressure test (fast upserts, distinct ids).
fn small_body(id: i64) -> String {
    format!(
        r#"{{"id":{id},"title":"A","release_date":"2020-01-01","genres":[],"release_dates":{{"results":[{{"iso_3166_1":"US","release_dates":[{{"release_date":"2020-01-01","type":1}}]}}]}}}}"#
    )
}

fn test_cfg(dir: &std::path::Path) -> Config {
    Config {
        data_dir: dir.to_path_buf(),
        ..Config::default()
    }
}

async fn store_in(dir: &std::path::Path) -> Store {
    Store::init(&test_cfg(dir), None).await.unwrap()
}

fn path_for(id: i64) -> String {
    format!("/movie/{id}?language=en-US&append_to_response=release_dates&api_key=k")
}

/// Fast test config: high concurrency, tiny backoff so retries don't slow tests.
fn cfg_test() -> PoolConfig {
    PoolConfig {
        workers: 8,
        retries: 3,
        backoff_base: Duration::from_millis(5),
        delete_on_404: false,
        updated_by: "crawl",
    }
}

async fn run(
    s: &Store,
    stub: &Stub,
    ids: Vec<i64>,
    cfg: &PoolConfig,
) -> (Result<(), String>, Arc<CrawlProgress>) {
    let base = format!("http://{}", stub.addr);
    let client = TmdbClient::with_base(&base, "k");
    let progress = Arc::new(CrawlProgress::new(ids.len() as u64));
    let token = CancellationToken::new(); // not cancelled in the shared helper
    let res = pool::run(ids, &client, &s.writer_tx(), &progress, cfg, &token).await;
    (res, progress)
}

async fn movie_count(s: &Store, id: i64) -> i64 {
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies WHERE id = ?1")
        .bind(id)
        .fetch_one(&s.pool())
        .await
        .unwrap();
    n
}

#[tokio::test]
async fn fetch_200_writes_movie_with_releases() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    stub.set(&path_for(MOVIE_ID), vec![resp(200, FIXTURE.as_bytes())])
        .await;

    let (res, progress) = run(&s, &stub, vec![MOVIE_ID], &cfg_test()).await;
    res.unwrap();

    let title: Option<String> = sqlx::query_scalar("SELECT title FROM tmdb_movies WHERE id = ?1")
        .bind(MOVIE_ID)
        .fetch_one(&s.pool())
        .await
        .unwrap();
    assert_eq!(title.as_deref(), Some("Minotaur"));
    let nrel: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_releases WHERE movie_id = ?1")
        .bind(MOVIE_ID)
        .fetch_one(&s.pool())
        .await
        .unwrap();
    assert!(nrel > 0, "releases written");
    assert_eq!(progress.ok(), 1);
    assert_eq!(progress.done(), 1);
    s.close().await.unwrap();
}

#[tokio::test]
async fn fetch_404_writes_nothing_and_does_not_retry() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    // 404 then a 200: if the pool retried the 404 it would consume the 200 and
    // write the movie. No retry → the 200 is never requested → no movie.
    stub.set(
        &path_for(MOVIE_ID),
        vec![resp(404, b"{}"), resp(200, FIXTURE.as_bytes())],
    )
    .await;

    let (res, progress) = run(&s, &stub, vec![MOVIE_ID], &cfg_test()).await;
    res.unwrap();

    assert_eq!(movie_count(&s, MOVIE_ID).await, 0, "no row on 404");
    assert_eq!(progress.not_found(), 1);
    s.close().await.unwrap();
}

/// With `delete_on_404` (CDC), a 404 deletes an existing row (a deletion),
/// not a `not_found`.
#[tokio::test]
async fn fetch_404_deletes_row_when_delete_on_404() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    // A 200 (first run → upsert), then a 404 (second run → delete).
    stub.set(
        &path_for(MOVIE_ID),
        vec![resp(200, FIXTURE.as_bytes()), resp(404, b"{}")],
    )
    .await;
    let cfg_delete = PoolConfig {
        workers: 8,
        retries: 3,
        backoff_base: Duration::from_millis(5),
        delete_on_404: true,
        updated_by: "crawl",
    };
    let (res, _) = run(&s, &stub, vec![MOVIE_ID], &cfg_test()).await; // 200 → upsert
    res.unwrap();
    assert_eq!(movie_count(&s, MOVIE_ID).await, 1, "seeded a row");
    let (res, progress) = run(&s, &stub, vec![MOVIE_ID], &cfg_delete).await; // 404 → delete
    res.unwrap();
    assert_eq!(movie_count(&s, MOVIE_ID).await, 0, "404 deleted the row");
    assert_eq!(progress.deletions(), 1);
    assert_eq!(
        progress.not_found(),
        0,
        "a CDC 404 is a deletion, not not_found"
    );
    s.close().await.unwrap();
}

#[tokio::test]
async fn fetch_5xx_retries_then_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    stub.set(
        &path_for(MOVIE_ID),
        vec![
            resp(500, b"{}"),
            resp(500, b"{}"),
            resp(200, FIXTURE.as_bytes()),
        ],
    )
    .await;

    let (res, progress) = run(&s, &stub, vec![MOVIE_ID], &cfg_test()).await;
    res.unwrap();

    assert_eq!(movie_count(&s, MOVIE_ID).await, 1, "fetched after retries");
    assert_eq!(progress.ok(), 1);
    s.close().await.unwrap();
}

#[tokio::test]
async fn fetch_401_aborts_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    stub.set(&path_for(1), vec![resp(401, b"{}")]).await;

    let (res, _progress) = run(&s, &stub, vec![1], &cfg_test()).await;
    let err = res.unwrap_err();
    assert!(
        err.contains("401"),
        "abort reason carries the status: {err}"
    );
    s.close().await.unwrap();
}

#[tokio::test]
async fn fetch_exhausted_retries_fails_one_and_continues() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    // id 1: 500 on every attempt (1 initial + 3 retries = 4) → failed.
    stub.set(&path_for(1), vec![resp(500, b"{}"); 4]).await;
    // id 2: 200 (its own id in the body) → ok (the crawl continued).
    let body2 = small_body(2);
    stub.set(&path_for(2), vec![resp(200, body2.as_bytes())])
        .await;

    let (res, progress) = run(&s, &stub, vec![1, 2], &cfg_test()).await;
    res.unwrap();

    assert_eq!(movie_count(&s, 1).await, 0, "failed id not written");
    assert_eq!(
        movie_count(&s, 2).await,
        1,
        "crawl continued to the next id"
    );
    assert_eq!(progress.failed(), 1);
    assert_eq!(progress.ok(), 1);
    s.close().await.unwrap();
}

#[tokio::test]
async fn fetch_429_honors_retry_after() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    stub.set(
        &path_for(MOVIE_ID),
        vec![
            resp_headers(
                429,
                b"{}",
                vec![("Retry-After".to_string(), "1".to_string())],
            ),
            resp(200, FIXTURE.as_bytes()),
        ],
    )
    .await;

    let start = Instant::now();
    let (res, progress) = run(&s, &stub, vec![MOVIE_ID], &cfg_test()).await;
    let elapsed = start.elapsed();
    res.unwrap();

    assert!(
        elapsed >= Duration::from_millis(900),
        "429 with Retry-After:1 should sleep ~1s, got {elapsed:?}"
    );
    assert_eq!(movie_count(&s, MOVIE_ID).await, 1, "fetched after the 429");
    assert_eq!(progress.ok(), 1);
    assert_eq!(progress.rate_limited(), 1, "one 429 observed");
    s.close().await.unwrap();
}

#[tokio::test]
async fn fetch_429_without_retry_after_falls_back_to_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    stub.set(
        &path_for(MOVIE_ID),
        vec![resp(429, b"{}"), resp(200, FIXTURE.as_bytes())],
    )
    .await;

    let (res, progress) = run(&s, &stub, vec![MOVIE_ID], &cfg_test()).await;
    res.unwrap();

    // No Retry-After → exponential backoff (tiny in the test) → retried → 200.
    assert_eq!(movie_count(&s, MOVIE_ID).await, 1);
    assert_eq!(progress.ok(), 1);
    s.close().await.unwrap();
}

#[tokio::test]
async fn backpressure_bounded_queue_no_loss() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    // 200 ids, each 200 with its own id in the body. The Store's writer channel
    // (bounded at 64) fills, so workers block on send; all 200 must still land.
    for id in 1..=200i64 {
        let body = small_body(id);
        stub.set(&path_for(id), vec![resp(200, body.as_bytes())])
            .await;
    }

    let ids: Vec<i64> = (1..=200).collect();
    let (res, progress) = run(&s, &stub, ids, &cfg_test()).await;
    res.unwrap();

    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_movies")
        .fetch_one(&s.pool())
        .await
        .unwrap();
    assert_eq!(n, 200, "no upserts lost under backpressure");
    assert_eq!(progress.ok(), 200);
    s.close().await.unwrap();
}

/// A pre-cancelled token makes the pool skip every id (no fetch) and return
/// promptly — the shutdown path (cancel → drain → close) relies on this.
#[tokio::test]
async fn cancelled_token_skips_all_and_returns_promptly() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let stub = Stub::spawn().await;
    for id in 1..=50i64 {
        let body = small_body(id);
        stub.set(&path_for(id), vec![resp(200, body.as_bytes())])
            .await;
    }

    let token = CancellationToken::new();
    token.cancel(); // cancelled before the run starts
    let base = format!("http://{}", stub.addr);
    let client = TmdbClient::with_base(&base, "k");
    let progress = Arc::new(CrawlProgress::new(50));

    let start = Instant::now();
    let res = pool::run(
        (1..=50).collect(),
        &client,
        &s.writer_tx(),
        &progress,
        &cfg_test(),
        &token,
    )
    .await;
    let elapsed = start.elapsed();
    res.unwrap();

    assert_eq!(progress.done(), 0, "no id fetched when cancelled");
    assert_eq!(
        movie_count(&s, MOVIE_ID).await,
        0,
        "nothing written when cancelled"
    );
    assert!(
        elapsed < Duration::from_millis(500),
        "returned promptly: {elapsed:?}"
    );
    s.close().await.unwrap();
}

/// The progress log line format (done/total, pct, rate, eta, tallies).
#[tokio::test]
async fn progress_line_format() {
    let p = CrawlProgress::new(10);
    let line = pool::progress_line(&p, 12.0, Some(8.0), Some(85.0), "crawl");
    assert!(line.starts_with("crawl in progress: 0/10 (0%)"), "{line}");
    assert!(line.contains("rate="), "{line}");
    assert!(line.contains("eta="), "{line}");
    assert!(
        line.contains("ok=0 not_found=0 deletions=0 failed=0 rate_limited=0"),
        "{line}"
    );
    assert!(line.contains("batch_size=8.0"), "{line}");
    assert!(line.contains("cache_hit=85.0%"), "{line}");
}

#[tokio::test]
async fn progress_line_omits_batch_when_none() {
    let p = CrawlProgress::new(10);
    let line = pool::progress_line(&p, 12.0, None, None, "crawl");
    assert!(line.contains("batch_size=0.0"), "{line}");
    assert!(line.contains("cache_hit=0.0%"), "{line}");
}
