//! Job planner (I3) — decides *which* ids to fetch and *in what order*, from
//! the DB. The resumability primitive: a run (or re-seed) fetches only the
//! ids with no fetched `tmdb_movies` row. Ordering is popularity-descending,
//! so the highest-value coverage lands early if the run is interrupted.

use sqlx::SqlitePool;

/// A planned fetch list: the ids in order, plus the total (the crawl's
/// `total` for progress/ETA).
#[derive(Debug, Clone)]
pub struct Plan {
    pub ids: Vec<i64>,
    pub total: usize,
}

/// Planner options.
#[derive(Debug, Clone, Copy, Default)]
pub struct PlanOptions {
    /// Cap the list (trial runs); `None` = no cap.
    pub limit: Option<usize>,
    /// `true` = return only the count, no ids.
    pub dry_run: bool,
}

impl PlanOptions {
    pub fn new() -> Self {
        Self::default()
    }
    /// Cap the list to `limit` ids.
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }
    /// Return only the count (no ids).
    pub fn dry_run(mut self) -> Self {
        self.dry_run = true;
        self
    }
}

/// The single mode: every seed id with no fetched `tmdb_movies` row,
/// popularity-descending. A 404 and a failed fetch both write no row, so
/// both re-fetch on the next run (accepted until proven a problem).
const PLAN_SQL: &str = "SELECT s.id \
                        FROM tmdb_seed_ids s \
                        LEFT JOIN tmdb_movies m ON m.id = s.id \
                        WHERE m.id IS NULL \
                        ORDER BY s.popularity DESC";

/// Plan the fetch list from the DB.
pub async fn plan(pool: &SqlitePool, opts: PlanOptions) -> Result<Plan, sqlx::Error> {
    if opts.dry_run {
        let sql = format!("SELECT COUNT(*) FROM ({PLAN_SQL})");
        let total: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(pool)
            .await?;
        return Ok(Plan {
            ids: Vec::new(),
            total: total as usize,
        });
    }

    let ids: Vec<i64> = match opts.limit {
        Some(n) => {
            let sql = format!("{PLAN_SQL} LIMIT {n}");
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        }
        None => sqlx::query_scalar(PLAN_SQL),
    }
    .fetch_all(pool)
    .await?;
    Ok(Plan {
        total: ids.len(),
        ids,
    })
}
