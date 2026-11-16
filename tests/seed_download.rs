//! Seed download against the local stub server (tests/common): date
//! fallback, retries, .part handling, reuse.

mod common;

use common::{Stub, resp, truncated};
use filmfest::seed::download::{DateOutcome, DownloadOpts, SeedFile, download};
use jiff::civil::Date;

fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

fn path_for(date: &Date) -> String {
    date.strftime("/p/exports/movie_ids_%m_%d_%Y.json.gz")
        .to_string()
}

#[tokio::test]
async fn date_fallback_403_then_200() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);
    stub.set(&path_for(&plan[0]), vec![resp(403, b"")]).await;
    stub.set(&path_for(&plan[1]), vec![resp(200, b"ok-seed")])
        .await;

    let f: SeedFile = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(f.date, plan[1], "must fall back to the prior day");
    assert_eq!(f.attempts, 1);
    assert_eq!(
        f.tried,
        vec![
            DateOutcome {
                date: plan[0],
                status: "403".into()
            },
            DateOutcome {
                date: plan[1],
                status: "200".into()
            },
        ]
    );
    assert_eq!(std::fs::read(&f.path).unwrap(), b"ok-seed");
}

#[tokio::test]
async fn retries_500_500_200_records_attempts() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);
    stub.set(
        &path_for(&plan[0]),
        vec![resp(500, b""), resp(500, b""), resp(200, b"seed-data")],
    )
    .await;

    let f = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(f.date, plan[0]);
    assert_eq!(f.attempts, 3, "two 500s then success");
    assert_eq!(f.tried.len(), 1);
    assert_eq!(f.tried[0].status, "200");
    assert_eq!(std::fs::read(&f.path).unwrap(), b"seed-data");
}

#[tokio::test]
async fn exhausts_all_dates() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan: Vec<_> = filmfest::seed::dates::plan_dates(None, today)[..5].to_vec();
    for date in &plan {
        stub.set(&path_for(date), vec![resp(404, b"")]).await;
    }

    let err = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.tried.len(), 5);
    assert!(err.to_string().contains("no seed file available"));
    for t in &err.tried {
        assert_eq!(t.status, "404");
    }
}

#[tokio::test]
async fn leftover_part_is_redownloaded() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);

    // Simulate a killed run: junk in the .part, no completed file.
    let seeds = dir.path().join("seeds");
    std::fs::create_dir_all(&seeds).unwrap();
    let part = seeds.join(format!(
        "movie_ids_{:02}_{:02}_{:04}.json.gz.part",
        plan[0].month(),
        plan[0].day(),
        plan[0].year()
    ));
    std::fs::write(&part, b"stale partial junk").unwrap();

    stub.set(&path_for(&plan[0]), vec![resp(200, b"fresh-complete-body")])
        .await;

    let f = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(std::fs::read(&f.path).unwrap(), b"fresh-complete-body");
    assert!(!part.exists(), "the .part must be renamed away");
}

#[tokio::test]
async fn truncated_stream_is_retried() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);
    // Attempt 1: truncated body (Content-Length says more is coming);
    // attempt 2: full body.
    stub.set(
        &path_for(&plan[0]),
        vec![truncated(200, b"0123456789"), resp(200, b"complete-body")],
    )
    .await;

    let f = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(f.attempts, 2);
    assert_eq!(std::fs::read(&f.path).unwrap(), b"complete-body");
}

#[tokio::test]
async fn completed_file_is_reused_without_download() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);

    let seeds = dir.path().join("seeds");
    std::fs::create_dir_all(&seeds).unwrap();
    let name = format!(
        "movie_ids_{:02}_{:02}_{:04}.json.gz",
        plan[0].month(),
        plan[0].day(),
        plan[0].year()
    );
    std::fs::write(seeds.join(&name), b"previous-seed").unwrap();
    // Note: no stub route for this path — any request would 404.

    let f = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(f.date, plan[0]);
    assert_eq!(f.attempts, 0);
    assert_eq!(
        f.tried,
        vec![DateOutcome {
            date: plan[0],
            status: "reused".into()
        }]
    );
    assert_eq!(f.bytes, b"previous-seed".len() as u64);
}
