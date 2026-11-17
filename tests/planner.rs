//! Integration tests for the job planner — the resumability primitive:
//! first run = all seed ids, partial corpus = only unfetched, ordering by
//! popularity, and `limit`/`dry-run` bounds.

use filmfest::config::Config;
use filmfest::crawl::planner::{self, PlanOptions};
use filmfest::store::Store;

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

/// Insert seed rows directly (the planner reads `tmdb_seed_ids`).
async fn seed_ids(store: &Store, ids: &[(i64, f64)]) {
    for (id, pop) in ids {
        sqlx::query("INSERT INTO tmdb_seed_ids (id, popularity) VALUES (?1, ?2)")
            .bind(*id)
            .bind(*pop)
            .execute(&store.pool())
            .await
            .unwrap();
    }
}

/// Insert a settled `tmdb_movies` row (the crawl writes one on a 200; row
/// existence is what the planner excludes).
async fn fetched(store: &Store, id: i64) {
    sqlx::query(
        "INSERT INTO tmdb_movies (id, details_json, updated_at, updated_by) \
         VALUES (?1, '{}', '2026-01-01T00:00:00Z', 'crawl')",
    )
    .bind(id)
    .execute(&store.pool())
    .await
    .unwrap();
}

#[tokio::test]
async fn first_run_returns_all_seed_ids() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    seed_ids(&s, &[(1, 1.0), (2, 2.0), (3, 3.0), (4, 4.0), (5, 5.0)]).await;

    let plan = planner::plan(&s.pool(), PlanOptions::new()).await.unwrap();
    assert_eq!(plan.total, 5);
    assert_eq!(plan.ids.len(), 5);
}

#[tokio::test]
async fn partial_corpus_returns_only_unfetched() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    seed_ids(&s, &[(1, 1.0), (2, 2.0), (3, 3.0), (4, 4.0)]).await;
    fetched(&s, 2).await;
    fetched(&s, 4).await;

    let plan = planner::plan(&s.pool(), PlanOptions::new()).await.unwrap();
    let mut ids = plan.ids.clone();
    ids.sort();
    assert_eq!(ids, vec![1, 3]);
    assert_eq!(plan.total, 2);
}

#[tokio::test]
async fn ordering_is_popularity_descending() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    seed_ids(&s, &[(1, 0.5), (2, 9.0), (3, 2.0), (4, 5.0)]).await;

    let plan = planner::plan(&s.pool(), PlanOptions::new()).await.unwrap();
    // popularity desc: 9.0 → 5.0 → 2.0 → 0.5
    assert_eq!(plan.ids, vec![2, 4, 3, 1]);
}

#[tokio::test]
async fn limit_bounds_list_and_dry_run_counts() {
    let dir = tempfile::tempdir().unwrap();
    let s = store_in(dir.path()).await;
    seed_ids(&s, &[(1, 1.0), (2, 2.0), (3, 3.0), (4, 4.0), (5, 5.0)]).await;

    let limited = planner::plan(&s.pool(), PlanOptions::new().with_limit(2))
        .await
        .unwrap();
    assert_eq!(limited.ids.len(), 2);
    assert_eq!(limited.total, 2);

    let dry = planner::plan(&s.pool(), PlanOptions::new().dry_run())
        .await
        .unwrap();
    assert!(dry.ids.is_empty());
    assert_eq!(dry.total, 5);
}
