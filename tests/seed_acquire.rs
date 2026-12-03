//! Seed acquisition against the local stub server (tests/common): date
//! fallback, retries, exhaustion. `resolve` returns a live 200 response —
//! no file is written (the body is streamed into the pipeline).

mod common;

use common::{Stub, resp};
use filmfestio::seed::acquire::{self, DateOutcome, DownloadOpts};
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
    let today = d(2026, 11, 15);
    let plan = filmfestio::seed::dates::plan_dates(None, today);
    stub.set(&path_for(&plan[0]), vec![resp(403, b"")]).await;
    stub.set(&path_for(&plan[1]), vec![resp(200, b"ok-seed")])
        .await;

    let r = acquire::resolve(
        &reqwest::Client::new(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(r.date, plan[1], "must fall back to the prior day");
    assert_eq!(r.attempts, 1);
    assert_eq!(
        r.tried,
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
}

#[tokio::test]
async fn retries_500_500_200_records_attempts() {
    let stub = Stub::spawn().await;
    let today = d(2026, 11, 15);
    let plan = filmfestio::seed::dates::plan_dates(None, today);
    stub.set(
        &path_for(&plan[0]),
        vec![resp(500, b""), resp(500, b""), resp(200, b"seed-data")],
    )
    .await;

    let r = acquire::resolve(
        &reqwest::Client::new(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(r.date, plan[0]);
    assert_eq!(r.attempts, 3, "two 500s then success");
    assert_eq!(r.tried.len(), 1);
    assert_eq!(r.tried[0].status, "200");
}

#[tokio::test]
async fn exhausts_all_dates() {
    let stub = Stub::spawn().await;
    let today = d(2026, 11, 15);
    let plan: Vec<_> = filmfestio::seed::dates::plan_dates(None, today)[..5].to_vec();
    for date in &plan {
        stub.set(&path_for(date), vec![resp(404, b"")]).await;
    }

    let err = acquire::resolve(
        &reqwest::Client::new(),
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
