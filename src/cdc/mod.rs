//! CDC (change data capture) — page TMDB's `/movie/changes` for the complete
//! UTC days since the last processed-through day, and re-fetch every id that
//! changed. The enumerator (this module, I1) is pure API paging + a day loop:
//! no writer, no pool, no DB writes. The pipeline (I3) re-fetches the list and
//! applies upserts / 404-deletes.
//!
//! ## UTC day model
//!
//! All day dates in the CDC are **UTC calendar days** — the host's local
//! timezone is deliberately ignored. TMDB's list endpoint
//! (`/movie/changes?start_date&end_date`) uses UTC calendar days (verified
//! live): `start_date=D&end_date=D` returns the ids that changed on UTC day `D`
//! — a future day returns 0, the current day its partial changes, the prior day
//! its complete changes. "Today" (UTC) is a *partial* day until it rolls over,
//! so the CDC processes only **complete** UTC days: the window is
//! `(cdc_processed_through_utc, end_day_utc]`, where the caller passes
//! `end_day_utc = today_utc − 1` (yesterday) — a by-design 1-day lag, with no
//! duplicated work. UTC midnight is not local midnight (e.g. US/Central: UTC
//! midnight = 18:00 CST). Every date-typed field/variable is suffixed `_utc`.

use std::collections::HashSet;

use jiff::Span;
use jiff::civil::Date;
use sqlx::SqlitePool;
use thiserror::Error;

use crate::tmdb::{TmdbClient, TmdbError};

/// The deduped change-ids for the complete UTC days in
/// `(cdc_processed_through_utc, end_day_utc]`, oldest-first, plus the total
/// (the CDC run's `total` for progress/ETA) and the window bounds.
#[derive(Debug, Clone)]
pub struct EnumResult {
    /// Deduped movie ids, oldest-first (a day's ids precede the next day's).
    pub ids: Vec<i64>,
    /// `ids.len()` — the CDC run's `total`.
    pub total: usize,
    /// Total list-endpoint pages fetched across all days.
    pub pages: u32,
    /// The first day in the window (`cdc_processed_through_utc + 1`).
    pub window_start_utc: String,
    /// The last day in the window (`end_day_utc`).
    pub window_end_utc: String,
    /// Days whose change list hit TMDB's page cap (data loss, logged by the caller).
    pub truncated_days: Vec<DayTruncation>,
}

/// A day whose change list hit TMDB's page cap — the changes past the cap are
/// dropped (data loss). Logged at ERROR and recorded in the run's detail JSON.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DayTruncation {
    /// The UTC day (`YYYY-MM-DD`).
    pub day: String,
    /// TMDB's reported `total_results` for the day.
    pub total_results: u32,
    /// List pages fetched (the cap, e.g. 1000).
    pub pages_fetched: u32,
    /// `pages_fetched * 100` — items fetched.
    pub items_fetched: u32,
    /// `total_results - items_fetched` — estimated items dropped.
    pub est_lost: u32,
    /// Unique movie ids fetched for this day.
    pub unique_ids_got: u32,
}

/// The single source for a completed CDC run's run row, logs, and API response
/// (mirrors `CrawlReport`).
#[derive(Debug, Clone)]
pub struct CdcReport {
    /// First complete UTC day in the window.
    pub window_start_utc: String,
    /// Last complete UTC day in the window (the new cursor on success).
    pub window_end_utc: String,
    /// Total list-endpoint pages fetched across all days.
    pub pages: u32,
    /// `ids.len()` — the enumerated change count.
    pub ids: i64,
    /// 200 re-fetches upserted (`updated_by='cdc'`).
    pub upserts: i64,
    /// 404s that deleted a row.
    pub deletions: i64,
    /// Sample of deleted ids (≤ 100) for the `deleted_ids` column.
    pub deleted_sample: Vec<i64>,
    pub not_found: i64,
    pub failures: i64,
    pub duration_ms: i64,
    /// `true` when the run aborted (bad key / run error) before completion.
    pub aborted: bool,
    /// Days whose change list hit TMDB's page cap (data loss).
    pub truncated_days: Vec<DayTruncation>,
}

/// Enumerator options.
#[derive(Debug, Clone, Copy, Default)]
pub struct EnumOpts {
    /// Cap the final id list (trial runs); `None` = no cap.
    pub limit: Option<usize>,
}

impl EnumOpts {
    pub fn new() -> Self {
        Self::default()
    }
    /// Cap the final id list to `limit` ids.
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }
}

/// Enumeration failure: a bad date, no cursor, a TMDB error, or a DB error.
#[derive(Debug, Error)]
pub enum EnumError {
    /// `cdc_processed_through_utc` or `end_day_utc` is not a `YYYY-MM-DD` date.
    #[error("bad UTC day date `{day}`: {source}")]
    BadDate { day: String, source: jiff::Error },
    /// The processed-through cursor is not set (no bootstrap/crawl yet).
    #[error("no processed-through cursor set — run a crawl before cdc")]
    NoCursor,
    /// A TMDB call failed (Auth, RateLimited, Server, InvalidRange, Network…).
    #[error("TMDB error: {0}")]
    Tmdb(#[from] TmdbError),
    /// A DB read failed.
    #[error("db: {0}")]
    Db(#[from] sqlx::Error),
}

/// Read the processed-through cursor — the last fully-processed UTC day — from
/// `app_state`. A `NULL` (no bootstrap/crawl yet) is a clear
/// [`EnumError::NoCursor`], not a silent empty run.
pub async fn read_processed_through(pool: &SqlitePool) -> Result<String, EnumError> {
    let value: Option<String> =
        sqlx::query_scalar("SELECT cdc_processed_through FROM app_state WHERE id = 1")
            .fetch_one(pool)
            .await?;
    value.ok_or(EnumError::NoCursor)
}

/// Page `/movie/changes` for each complete UTC day in
/// `(cdc_processed_through_utc, end_day_utc]` (oldest first), concatenating and
/// deduping across days (an id changed on two days appears once). `end_day_utc`
/// is the last **complete** UTC day — the caller passes `today_utc − 1`; the
/// partial current day is excluded by construction (its changes land the next
/// day). `opts.limit` caps the final list.
pub async fn enumerate(
    client: &TmdbClient,
    cdc_processed_through_utc: &str,
    end_day_utc: &str,
    opts: EnumOpts,
) -> Result<EnumResult, EnumError> {
    let start = parse_day(cdc_processed_through_utc)?;
    let end = parse_day(end_day_utc)?;
    // The intended window bounds are fixed up front (the limit only caps how
    // many ids we materialize, not the window).
    let window_start_utc = (start + Span::new().days(1)).to_string();
    let window_end_utc = end.to_string();

    let mut ids: Vec<i64> = Vec::new();
    let mut seen: HashSet<i64> = HashSet::new();
    let mut pages: u32 = 0;
    let mut truncated_days: Vec<DayTruncation> = Vec::new();
    let mut done = false;

    let mut day = start + Span::new().days(1);
    while day <= end && !done {
        let day_str = day.to_string();
        let day_changes = client.changed_ids_for_day(&day_str).await?;
        pages += day_changes.pages;
        // A day that hit TMDB's page cap is truncated (data loss) — record it
        // so the run can log the loss at ERROR and still advance the cursor.
        if day_changes.truncated {
            let items_fetched = day_changes.pages * 100;
            truncated_days.push(DayTruncation {
                day: day_str.clone(),
                total_results: day_changes.total_results,
                pages_fetched: day_changes.pages,
                items_fetched,
                est_lost: day_changes.total_results.saturating_sub(items_fetched),
                unique_ids_got: day_changes.ids.len() as u32,
            });
        }
        for id in day_changes.ids {
            if seen.insert(id) {
                ids.push(id);
                if let Some(limit) = opts.limit
                    && ids.len() >= limit
                {
                    done = true;
                    break;
                }
            }
        }
        day += Span::new().days(1);
    }

    Ok(EnumResult {
        total: ids.len(),
        pages,
        window_start_utc,
        window_end_utc,
        ids,
        truncated_days,
    })
}

/// Parse a `YYYY-MM-DD` UTC day, mapping jiff's error to [`EnumError::BadDate`].
fn parse_day(day: &str) -> Result<Date, EnumError> {
    day.parse()
        .map_err(|source: jiff::Error| EnumError::BadDate {
            day: day.to_string(),
            source,
        })
}
