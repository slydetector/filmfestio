//! Streaming: the full ingest (`stream::run`) end-to-end against the
//! local stub — deletion, app_state recording, idempotent re-run, date
//! fallback visibility, malformed tolerance, failed-run recording, retry
//! recording, and truncated-stream failure.

mod common;

use common::{Stub, gz_bytes, resp, truncated};
use filmfest::config::Config;
use filmfest::seed::acquire::DownloadOpts;
use filmfest::seed::dates::plan_dates;
use filmfest::seed::stream::{self, IngestReport, SeedStreamError, record_failure};
use filmfest::store::Store;
use jiff::Timestamp;
use jiff::civil::Date;

fn test_cfg(dir: &std::path::Path) -> Config {
    Config {
        tmdb_api_key: "k".into(),
        port: 0,
        host: "0.0.0.0".into(),
        data_dir: dir.to_path_buf(),
        max_seed_records: None,
        tmdb_rps_limit: 100.0,
        tmdb_workers: 4,
        tmdb_retries: 1,
        tmdb_progress_interval_secs: 0,
        tmdb_crawl_limit: None,
    }
}

async fn store_in(dir: &std::path::Path) -> Store {
    Store::init(&test_cfg(dir), None).await.unwrap()
}

fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

fn path_for(date: &Date) -> String {
    date.strftime("/p/exports/movie_ids_%m_%d_%Y.json.gz")
        .to_string()
}

/// NDJSON body: one `{"id":N,"original_title":"T N","popularity":N.5}` line per id.
fn ndjson(ids: &[i64]) -> Vec<u8> {
    let s: Vec<String> = ids
        .iter()
        .map(|id| format!("{{\"id\":{id},\"original_title\":\"T{id}\",\"popularity\":{id}.5}}"))
        .collect();
    s.join("\n").into_bytes()
}

/// One streaming ingest from the stub (today's date plan, immediate opts).
async fn run_seed(
    store: &Store,
    base: &str,
    today: Date,
    max: Option<u64>,
) -> Result<IngestReport, SeedStreamError> {
    stream::run(
        &reqwest::Client::new(),
        store,
        base,
        None,
        today,
        &DownloadOpts::immediate(),
        max,
    )
    .await
}

async fn preseed_movies(s: &Store, ids: &[i64], with_releases_for: Option<i64>) {
    for id in ids {
        sqlx::query(
            "INSERT INTO tmdb_movies (id, title, details_json, updated_at, updated_by)
             VALUES (?1, ?2, '{}', '2026-01-01T00:00:00Z', 'crawl')",
        )
        .bind(*id)
        .bind(format!("T{id}"))
        .execute(&s.pool())
        .await
        .unwrap();
    }
    if let Some(id) = with_releases_for {
        for (i, (country, date_)) in [("US", "2026-01-01"), ("FR", "2026-02-02")]
            .into_iter()
            .enumerate()
        {
            sqlx::query(
                "INSERT INTO tmdb_releases (movie_id, country, release_date, type, certification, note)
                 VALUES (?1, ?2, ?3, 1, '', ?4)",
            )
            .bind(id)
            .bind(country)
            .bind(date_)
            .bind(format!("fest {i}"))
            .execute(&s.pool())
            .await
            .unwrap();
        }
    }
}

async fn latest_run_detail(s: &Store) -> serde_json::Value {
    let detail: String = sqlx::query_scalar(
        "SELECT detail FROM tmdb_runs WHERE kind='seed' ORDER BY id DESC LIMIT 1",
    )
    .fetch_one(&s.pool())
    .await
    .unwrap();
    serde_json::from_str(&detail).unwrap()
}

#[tokio::test]
async fn ingest_deletes_vanished_movies() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    let s = store_in(dir.path()).await;
    preseed_movies(&s, &[1, 2, 3], Some(1)).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    let p0 = path_for(&plan[0]);

    // Seed A: movies 1, 2, 3 present (movie 1 has release children).
    stub.set(
        &p0,
        vec![resp(200, &gz_bytes(ndjson(&[1, 2, 3]).as_slice()))],
    )
    .await;
    let rep_a = run_seed(&s, &stub.base(), today, None).await.unwrap();
    assert_eq!(rep_a.deletions, 0, "first ingest deletes nothing");

    // Seed B: {2, 3, 4} — movie 1 vanishes (re-serve plan[0]).
    stub.set(
        &p0,
        vec![resp(200, &gz_bytes(ndjson(&[2, 3, 4]).as_slice()))],
    )
    .await;
    let rep_b = run_seed(&s, &stub.base(), today, None).await.unwrap();
    assert_eq!(rep_b.row_count, 3);
    assert_eq!(rep_b.deletions, 1);
    assert_eq!(rep_b.deleted_sample, vec![1]);

    // Movie 1 and its releases are gone; 2, 3 intact.
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM tmdb_movies ORDER BY id")
        .fetch_all(&s.pool())
        .await
        .unwrap();
    assert_eq!(ids, vec![2, 3]);
    let rel: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_releases WHERE movie_id = 1")
        .fetch_one(&s.pool())
        .await
        .unwrap();
    assert_eq!(rel, 0, "releases cascade with their movie");

    // tmdb_runs row + app_state point at the latest seed.
    let (ids_col, dels, deleted_ids): (i64, i64, String) = sqlx::query_as(
        "SELECT ids, deletions, deleted_ids FROM tmdb_runs WHERE kind='seed' ORDER BY id DESC LIMIT 1",
    )
    .fetch_one(&s.pool())
    .await
    .unwrap();
    assert_eq!((ids_col, dels), (3, 1));
    assert_eq!(deleted_ids, "[1]");
    let date_: Option<String> = sqlx::query_scalar("SELECT seed_date FROM app_state WHERE id = 1")
        .fetch_one(&s.pool())
        .await
        .unwrap();
    assert_eq!(date_, Some(today.strftime("%Y-%m-%d").to_string()));
    s.close().await.unwrap();
}

#[tokio::test]
async fn ingest_records_app_state_and_seed_count() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    stub.set(
        &path_for(&plan[0]),
        vec![resp(200, &gz_bytes(ndjson(&[1, 2, 3]).as_slice()))],
    )
    .await;
    let rep = run_seed(&s, &stub.base(), today, None).await.unwrap();
    assert_eq!(rep.row_count, 3);

    let (seed_date, seed_file, seed_row_count, ingested_at): (
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT seed_date, seed_file, seed_row_count, seed_ingested_at
             FROM app_state WHERE id = 1",
    )
    .fetch_one(&s.pool())
    .await
    .unwrap();
    assert_eq!(seed_date, Some(today.strftime("%Y-%m-%d").to_string()));
    assert_eq!(seed_file.as_deref(), Some("movie_ids_11_15_2026.json.gz"));
    assert_eq!(seed_row_count, Some(3));
    assert!(ingested_at.is_some(), "seed_ingested_at must be stamped");
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_seed_ids")
        .fetch_one(&s.pool())
        .await
        .unwrap();
    assert_eq!(n, 3, "tmdb_seed_ids must equal the row count");
    s.close().await.unwrap();
}

#[tokio::test]
async fn ingest_is_idempotent_on_rerun() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    // Two full bodies — the re-run re-fetches (no file cache in streaming).
    let body = gz_bytes(ndjson(&[1, 2, 3]).as_slice());
    stub.set(
        &path_for(&plan[0]),
        vec![resp(200, &body), resp(200, &body)],
    )
    .await;
    let r1 = run_seed(&s, &stub.base(), today, None).await.unwrap();
    let r2 = run_seed(&s, &stub.base(), today, None).await.unwrap();
    assert_eq!(r2.deletions, 0, "re-run of the same seed deletes nothing");
    assert_eq!(r2.row_count, r1.row_count);
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_runs WHERE kind='seed'")
        .fetch_one(&s.pool())
        .await
        .unwrap();
    assert_eq!(runs, 2, "second run records a second tmdb_runs row");
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tmdb_seed_ids")
        .fetch_one(&s.pool())
        .await
        .unwrap();
    assert_eq!(n, 3);
    s.close().await.unwrap();
}

#[tokio::test]
async fn date_fallback_visible_in_report_and_run() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    // plan[0] unavailable → plan[1] served.
    stub.set(&path_for(&plan[0]), vec![resp(403, b"")]).await;
    stub.set(
        &path_for(&plan[1]),
        vec![resp(200, &gz_bytes(ndjson(&[7]).as_slice()))],
    )
    .await;

    let rep = run_seed(&s, &stub.base(), today, None).await.unwrap();
    assert_eq!(
        rep.date_used,
        plan[1].strftime("%Y-%m-%d").to_string(),
        "report carries the actually used date"
    );
    let detail = latest_run_detail(&s).await;
    let tried = detail["tried_dates"].as_array().unwrap();
    assert_eq!(tried.len(), 2);
    assert_eq!(tried[0]["date"], plan[0].strftime("%Y-%m-%d").to_string());
    assert_eq!(tried[0]["status"], "403");
    assert_eq!(tried[1]["status"], "200");
    s.close().await.unwrap();
}

#[tokio::test]
async fn malformed_lines_ingest_with_samples() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    // 4 good lines interleaved with 5 bad lines.
    let body = "\
{\"id\":1,\"original_title\":\"A\",\"popularity\":1.0}
not json
{\"id\":2,\"original_title\":\"B\",\"popularity\":2.0}
{oops
{\"id\":3,\"original_title\":\"C\",\"popularity\":3.0}
,,
{\"popularity\":9.0}
###
{\"id\":4,\"original_title\":\"D\",\"popularity\":4.0}
";
    stub.set(
        &path_for(&plan[0]),
        vec![resp(200, &gz_bytes(body.as_bytes()))],
    )
    .await;

    let rep = run_seed(&s, &stub.base(), today, None).await.unwrap();
    assert_eq!(rep.row_count, 4, "row count = good lines only");
    assert_eq!(rep.malformed, 5);
    let detail = latest_run_detail(&s).await;
    assert_eq!(detail["malformed"], 5);
    let samples = detail["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 3, "up to 3 samples kept");
    s.close().await.unwrap();
}

#[tokio::test]
async fn failed_run_keeps_last_good_seed_and_records_failure() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::spawn().await;
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    let p0 = path_for(&plan[0]);

    // Last good seed.
    stub.set(
        &p0,
        vec![resp(200, &gz_bytes(ndjson(&[1, 2, 3]).as_slice()))],
    )
    .await;
    run_seed(&s, &stub.base(), today, None).await.unwrap();

    // A later run fails (every date 404).
    for date in &plan {
        stub.set(&path_for(date), vec![resp(404, b"")]).await;
    }
    let err = run_seed(&s, &stub.base(), today, None).await.unwrap_err();
    record_failure(&s, Timestamp::now(), &err.to_string())
        .await
        .unwrap();

    // app_state untouched by the failure.
    let (date_, count): (Option<String>, Option<i64>) =
        sqlx::query_as("SELECT seed_date, seed_row_count FROM app_state WHERE id = 1")
            .fetch_one(&s.pool())
            .await
            .unwrap();
    assert_eq!(date_, Some(today.strftime("%Y-%m-%d").to_string()));
    assert_eq!(count, Some(3));
    // The failed run is recorded.
    let detail = latest_run_detail(&s).await;
    assert_eq!(detail["status"], "failed");
    s.close().await.unwrap();
}

#[tokio::test]
async fn retries_recorded_in_run_detail() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    // 500, 500, then success → 3 attempts.
    stub.set(
        &path_for(&plan[0]),
        vec![
            resp(500, b""),
            resp(500, b""),
            resp(200, &gz_bytes(ndjson(&[9]).as_slice())),
        ],
    )
    .await;

    let rep = run_seed(&s, &stub.base(), today, None).await.unwrap();
    assert_eq!(rep.row_count, 1);
    let detail = latest_run_detail(&s).await;
    assert_eq!(
        detail["attempts"], 3,
        "detail.attempts must record the retries"
    );
    assert_eq!(detail["status"], "ok");
    s.close().await.unwrap();
}

#[tokio::test]
async fn truncated_stream_records_failure() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    // A large seed, truncated mid-body (Content-Length says more is coming).
    let big: Vec<i64> = (1..=300).collect();
    stub.set(
        &path_for(&plan[0]),
        vec![truncated(200, &gz_bytes(ndjson(&big).as_slice()))],
    )
    .await;

    let err = run_seed(&s, &stub.base(), today, None).await.unwrap_err();
    record_failure(&s, Timestamp::now(), &err.to_string())
        .await
        .unwrap();

    // No good seed was ever committed; the failed run is recorded.
    let (date_, count): (Option<String>, Option<i64>) =
        sqlx::query_as("SELECT seed_date, seed_row_count FROM app_state WHERE id = 1")
            .fetch_one(&s.pool())
            .await
            .unwrap();
    assert!(date_.is_none(), "no seed date should be set on failure");
    assert!(count.is_none());
    let detail = latest_run_detail(&s).await;
    assert_eq!(detail["status"], "failed");
    s.close().await.unwrap();
}
