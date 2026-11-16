//! I4: seed ingest end-to-end — fixture deletion, app_state recording,
//! idempotent re-run, date fallback visibility, malformed tolerance,
//! failed-run recording, retry recording.

mod common;

use std::path::Path;

use common::{Stub, gz_bytes, resp};
use filmfest::config::Config;
use filmfest::seed::AcquiredSeed;
use filmfest::seed::dates::plan_dates;
use filmfest::seed::download::{DateOutcome, DownloadOpts, SeedFile};
use filmfest::seed::ingest::{ingest, record_failure};
use filmfest::seed::parse::{ParsedSeed, parse_seed};
use filmfest::store::Store;
use filmfest::store::writer::SeedRow;
use jiff::Timestamp;
use jiff::civil::Date;

fn test_cfg(dir: &Path) -> Config {
    Config {
        tmdb_api_key: "k".into(),
        port: 0,
        host: "0.0.0.0".into(),
        data_dir: dir.to_path_buf(),
        max_seed_records: None,
    }
}

async fn store_in(dir: &Path) -> Store {
    Store::init(&test_cfg(dir), None).await.unwrap()
}

fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

fn file_name(date: &Date) -> String {
    date.strftime("movie_ids_%m_%d_%Y.json.gz").to_string()
}

/// In-memory acquired seed (no HTTP): `rows` are the good lines.
fn acquired(
    dir: &Path,
    date: Date,
    rows: &[i64],
    malformed: u64,
    samples: Vec<String>,
) -> AcquiredSeed {
    let path = dir.join(file_name(&date));
    let ndjson: Vec<String> = rows
        .iter()
        .map(|id| format!("{{\"id\":{id},\"popularity\":{id}.5}}"))
        .collect();
    let body = ndjson.join("\n");
    std::fs::write(&path, gz_bytes(body.as_bytes())).unwrap();
    AcquiredSeed {
        file: SeedFile {
            date,
            url: format!("https://example/p/exports/{}", file_name(&date)),
            path,
            bytes: 0,
            attempts: 1,
            tried: vec![DateOutcome {
                date,
                status: "200".into(),
            }],
        },
        parsed: ParsedSeed {
            rows: rows
                .iter()
                .map(|id| SeedRow {
                    id: *id,
                    popularity: *id as f64 * 0.5,
                })
                .collect(),
            total_lines: rows.len() as u64 + malformed,
            malformed,
            samples,
        },
    }
}

async fn preseed_movies(s: &Store, ids: &[i64], with_releases_for: Option<i64>) {
    for id in ids {
        sqlx::query(
            "INSERT INTO tmdb_movies (id, title, details_json, fetch_status, present_in_seed)
             VALUES (?1, ?2, '{}', 'not_fetched', 1)",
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
    let s = store_in(dir.path()).await;
    // Seed A: movies 1, 2, 3 present (movie 1 has release children).
    preseed_movies(&s, &[1, 2, 3], Some(1)).await;
    let a = acquired(dir.path(), d(2026, 11, 15), &[1, 2, 3], 0, vec![]);
    let rep_a = ingest(&s, a).await.unwrap();
    assert_eq!(rep_a.deletions, 0, "first ingest deletes nothing");

    // Seed B: {2, 3, 4} — movie 1 vanishes.
    let b = acquired(dir.path(), d(2026, 11, 14), &[2, 3, 4], 0, vec![]);
    let rep_b = ingest(&s, b).await.unwrap();
    assert_eq!(rep_b.date_used, "2026-11-14");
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

    // tmdb_runs row: kind='seed', ids, deletions, deleted_ids=[1].
    let (ids_col, dels, deleted_ids): (i64, i64, String) = sqlx::query_as(
        "SELECT ids, deletions, deleted_ids FROM tmdb_runs WHERE kind='seed' ORDER BY id DESC LIMIT 1",
    )
    .fetch_one(&s.pool())
    .await
    .unwrap();
    assert_eq!((ids_col, dels), (3, 1));
    assert_eq!(deleted_ids, "[1]");
    // app_state.seed_date = B.
    let (date_, file): (Option<String>, Option<String>) =
        sqlx::query_as("SELECT seed_date, seed_file FROM app_state WHERE id = 1")
            .fetch_one(&s.pool())
            .await
            .unwrap();
    assert_eq!(date_.as_deref(), Some("2026-11-14"));
    assert_eq!(file.as_deref(), Some("movie_ids_11_14_2026.json.gz"));
    s.close().await.unwrap();
}

#[tokio::test]
async fn ingest_records_app_state_and_seed_count() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let a = acquired(dir.path(), d(2026, 11, 15), &[1, 2, 3], 0, vec![]);
    ingest(&s, a).await.unwrap();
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
    assert_eq!(seed_date.as_deref(), Some("2026-11-15"));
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
    let s = store_in(dir.path()).await;
    let a = acquired(dir.path(), d(2026, 11, 15), &[1, 2, 3], 0, vec![]);
    let r1 = ingest(&s, a).await.unwrap();
    let a2 = acquired(dir.path(), d(2026, 11, 15), &[1, 2, 3], 0, vec![]);
    let r2 = ingest(&s, a2).await.unwrap();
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
    let seed_dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    // plan[0] unavailable → plan[1] served.
    let p0 = plan[0]
        .strftime("/p/exports/movie_ids_%m_%d_%Y.json.gz")
        .to_string();
    let p1 = plan[1]
        .strftime("/p/exports/movie_ids_%m_%d_%Y.json.gz")
        .to_string();
    stub.set(&p0, vec![resp(403, b"")]).await;
    stub.set(
        &p1,
        vec![resp(200, &gz_bytes(b"{\"id\":7,\"popularity\":1.0}\n"))],
    )
    .await;

    let acquired = filmfest::seed::acquire(
        &reqwest::Client::new(),
        seed_dir.path(),
        &stub.base(),
        None,
        today,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();
    assert_eq!(acquired.file.date, plan[1], "download fell back one day");

    let rep = ingest(&s, acquired).await.unwrap();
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
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    let date = d(2026, 11, 15);

    // 3 good lines + 5 bad lines, parsed through the real parser.
    let body = "\
{\"id\":1,\"popularity\":1.0}
not json
{\"id\":2,\"popularity\":2.0}
{oops
{\"id\":3,\"popularity\":3.0}
,,
{\"popularity\":9.0}
###
{\"id\":4,\"popularity\":4.0}
";
    let path = dir.path().join(file_name(&date));
    std::fs::write(&path, gz_bytes(body.as_bytes())).unwrap();
    let parsed = parse_seed(&path).unwrap();
    assert_eq!(parsed.rows.len(), 4);
    assert_eq!(parsed.malformed, 5);

    let acquired = AcquiredSeed {
        file: SeedFile {
            date,
            url: "u".into(),
            path: path.clone(),
            bytes: 0,
            attempts: 1,
            tried: vec![DateOutcome {
                date,
                status: "200".into(),
            }],
        },
        parsed,
    };
    let rep = ingest(&s, acquired).await.unwrap();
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
    let s = store_in(dir.path()).await;
    // Last good seed.
    let a = acquired(dir.path(), d(2026, 11, 15), &[1, 2, 3], 0, vec![]);
    ingest(&s, a).await.unwrap();

    // A later run fails (e.g. acquisition: no date available).
    record_failure(
        &s,
        Timestamp::now(),
        "no seed file available — tried 5 dates",
    )
    .await
    .unwrap();

    // app_state untouched by the failure.
    let (date_, count): (Option<String>, Option<i64>) =
        sqlx::query_as("SELECT seed_date, seed_row_count FROM app_state WHERE id = 1")
            .fetch_one(&s.pool())
            .await
            .unwrap();
    assert_eq!(date_.as_deref(), Some("2026-11-15"));
    assert_eq!(count, Some(3));
    // The failed run is recorded.
    let detail = latest_run_detail(&s).await;
    assert_eq!(detail["status"], "failed");
    assert!(
        detail["error"]
            .as_str()
            .unwrap()
            .contains("no seed file available")
    );
    s.close().await.unwrap();
}

#[tokio::test]
async fn retries_recorded_in_run_detail() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let seed_dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;

    let today = d(2026, 11, 15);
    let plan = plan_dates(None, today);
    let p0 = plan[0]
        .strftime("/p/exports/movie_ids_%m_%d_%Y.json.gz")
        .to_string();
    // 500, 500, then success → 3 attempts.
    stub.set(
        &p0,
        vec![
            resp(500, b""),
            resp(500, b""),
            resp(200, &gz_bytes(b"{\"id\":9,\"popularity\":1.0}\n")),
        ],
    )
    .await;

    let acquired = filmfest::seed::acquire(
        &reqwest::Client::new(),
        seed_dir.path(),
        &stub.base(),
        None,
        today,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();
    assert_eq!(acquired.file.attempts, 3);

    let rep = ingest(&s, acquired).await.unwrap();
    assert_eq!(rep.row_count, 1);
    let detail = latest_run_detail(&s).await;
    assert_eq!(
        detail["attempts"], 3,
        "detail.attempts must record the retries"
    );
    assert_eq!(detail["status"], "ok");
    s.close().await.unwrap();
}
