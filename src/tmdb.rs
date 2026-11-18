//! TMDB API client (M2): one request per movie, a typed parse of the
//! `detail` + `release_dates` object into a flat write payload, status-based
//! error classification, and up-front key validation. No crawl logic — that
//! lives in `src/crawl`.
//!
//! Every movie call is `GET /movie/{id}?language=en-US&append_to_response=
//! release_dates` — one request returns the full detail object *plus*
//! `release_dates`. Auth is the v3 `?api_key=<key>` query param on every call;
//! the key is never persisted.

use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use thiserror::Error;

use crate::ratelimit::RateLimiter;

/// Production TMDB v3 API base.
pub const API_BASE: &str = "https://api.themoviedb.org/3";

/// Classification of a TMDB call's outcome. The crawl pool acts
/// on the variant: `NotFound` → no write (stays unfetched), `Auth` → abort
/// the run, `RateLimited` → honor `retry_after` (else backoff),
/// `Server`/`Network` → backoff, `BadBody` → no write (stays unfetched).
#[derive(Debug, Error)]
pub enum TmdbError {
    /// 404 — the id was in the seed but the movie is gone (race with TMDB
    /// deletion). Not an error; the pool writes nothing (the id stays
    /// unfetched), no retry.
    #[error("movie {id} not found")]
    NotFound { id: i64 },
    /// 401/403 — bad (or revoked) API key. Fail fast, abort the run.
    #[error("bad TMDB API key (HTTP {status})")]
    Auth { status: u16 },
    /// 429 — rate limited. `retry_after` is the server's advised wait
    /// (`Retry-After` header, then the body's `retry_after`), if any.
    #[error("rate limited")]
    RateLimited { retry_after: Option<Duration> },
    /// 5xx — transient server error; retry with backoff.
    #[error("TMDB server error (HTTP {status})")]
    Server { status: u16 },
    /// 422 — the `/movie/changes` date range is too wide (TMDB accepts at most
    /// a 14-day window). A clear, non-silent failure — not an empty list.
    #[error("TMDB /movie/changes: date range too wide (HTTP 422)")]
    InvalidRange,
    /// A non-2xx status no other variant covers (e.g. 400, 404).
    #[error("TMDB HTTP {status}")]
    Http { status: u16 },
    /// Connection-level failure (DNS, reset, timeout).
    #[error("network error: {0}")]
    Network(String),
    /// 200, but the body did not parse as a movie object.
    #[error("bad response body: {0}")]
    BadBody(String),
    /// `airgapped` cache mode: the id is not in the local cache (no API call
    /// made). Treated like `NotFound`: no write, no retry, counted `not_found`.
    #[error("movie {id} not in cache (offline)")]
    NotCached { id: i64 },
    /// The response cache (Valkey) could not be read/written.
    #[error("cache error: {0}")]
    Cache(String),
    /// The run was cancelled (SIGINT) mid-fetch. Not a failure — the id stays
    /// unfetched; the pool drains and the run is recorded as aborted-by-cancel.
    #[error("crawl cancelled")]
    Cancelled,
}

/// The TMDB fetch boundary, abstracted so the crawl pool can run against the
/// live client or a caching decorator (I7) without knowing which.
#[allow(async_fn_in_trait)]
pub trait TmdbSource: Send + Sync {
    /// One movie: detail + release_dates in a single call.
    async fn movie(&self, id: i64) -> Result<MoviePayload, TmdbError>;
    /// Validate the API key (one cheap call). `Ok(())` when valid.
    async fn validate_key(&self) -> Result<(), TmdbError>;
}

/// One `tmdb_releases` row (PK: movie_id, release_date, country, type,
/// certification, note). `certification`/`note` are `''`-normalized at the
/// boundary (NOT NULL in the schema); `release_date` is `YYYY-MM-DD`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseRow {
    pub country: String,
    pub release_date: String,
    /// 1 premiere, 2 theatrical, 3 digital, 4 physical, 5 tv.
    pub release_type: i32,
    pub certification: String,
    pub note: String,
}

/// Denormalized `tmdb_movies` columns produced by a successful fetch. The
/// writer adds `updated_at` + `updated_by`. Nullable columns are `Option`;
/// the NOT-NULL lists are comma-joined `name` strings (deterministic — as
/// returned).
#[derive(Debug, Clone, PartialEq)]
pub struct MovieCols {
    pub id: i64,
    pub title: Option<String>,
    pub original_title: Option<String>,
    pub original_language: Option<String>,
    pub movie_status: Option<String>,
    /// Primary release, `YYYY-MM-DD`.
    pub release_date: Option<String>,
    pub runtime: Option<i32>,
    pub video: bool,
    pub imdb_id: Option<String>,
    pub vote_average: Option<f64>,
    pub vote_count: Option<i32>,
    pub popularity: Option<f64>,
    pub overview: Option<String>,
    pub tagline: Option<String>,
    pub genres: String,
    pub production_companies: String,
    pub production_countries: String,
    pub spoken_languages: String,
    pub budget: Option<i64>,
    pub revenue: Option<i64>,
    pub homepage: Option<String>,
    pub poster_path: Option<String>,
    pub backdrop_path: Option<String>,
    /// The full detail object, re-serialized compact (lossless).
    pub details_json: String,
}

/// A parsed movie: the flat columns plus its (dedup-at-insert) release rows.
#[derive(Debug, Clone, PartialEq)]
pub struct MoviePayload {
    pub movie: MovieCols,
    pub releases: Vec<ReleaseRow>,
}

/// The change-ids for one complete UTC day (unique — a day's list has one entry
/// per changed movie), plus how many list pages were fetched (feeds the
/// enumeration's total page count).
#[derive(Debug, Clone)]
pub struct ChangedIdsForDay {
    pub ids: Vec<i64>,
    pub pages: u32,
}

/// The client. `base` is injectable so tests point it at the stub. Holds the
/// shared rate limiter so `movie_body` paces the real API call — a cache hit
/// (I7) never reaches the client and is therefore never paced.
pub struct TmdbClient {
    http: reqwest::Client,
    base: String,
    api_key: String,
    limiter: Arc<RateLimiter>,
}

impl TmdbSource for TmdbClient {
    async fn movie(&self, id: i64) -> Result<MoviePayload, TmdbError> {
        TmdbClient::movie(self, id).await
    }
    async fn validate_key(&self) -> Result<(), TmdbError> {
        TmdbClient::validate_key(self).await
    }
}

impl TmdbClient {
    /// Production client (base = [`API_BASE`]), pacing `movie` at `limiter`.
    pub fn new(api_key: &str, limiter: Arc<RateLimiter>) -> Self {
        Self::with_base_limited(API_BASE, api_key, limiter)
    }

    /// Client with an explicit base URL + the shared rate limiter.
    pub fn with_base_limited(base: &str, api_key: &str, limiter: Arc<RateLimiter>) -> Self {
        let http = reqwest::Client::builder()
            // 30 s bounds a single stalled request, not the whole crawl.
            .timeout(Duration::from_secs(30))
            .build()
            .expect("client builder");
        Self {
            http,
            base: base.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            limiter,
        }
    }

    /// Client with an explicit base URL and a no-pacing limiter (tests/stubs).
    pub fn with_base(base: &str, api_key: &str) -> Self {
        Self::with_base_limited(base, api_key, Arc::new(RateLimiter::unbounded()))
    }

    /// One movie: detail + release_dates in a single call (paced).
    pub async fn movie(&self, id: i64) -> Result<MoviePayload, TmdbError> {
        let body = self.movie_body(id).await?;
        parse_movie(&body)
    }

    /// One movie, returning the raw 200 response body (the JSON string). This
    /// is the "rate-limit the origin" point: it paces via the shared limiter.
    /// A cache hit (I7) never reaches it.
    pub async fn movie_body(&self, id: i64) -> Result<String, TmdbError> {
        self.limiter.acquire().await;
        let url = format!(
            "{}/movie/{id}?language=en-US&append_to_response=release_dates&api_key={}",
            self.base, self.api_key
        );
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| TmdbError::Network(e.to_string()))?;
        classify_body(resp, id).await
    }

    /// Validate the API key with one cheap call. 200 → Ok;
    /// 401/403 → [`TmdbError::Auth`].
    pub async fn validate_key(&self) -> Result<(), TmdbError> {
        let resp = self
            .http
            .get(format!(
                "{}/configuration?api_key={}",
                self.base, self.api_key
            ))
            .send()
            .await
            .map_err(|e| TmdbError::Network(e.to_string()))?;
        let status = resp.status().as_u16();
        match status {
            s if (200..300).contains(&s) => Ok(()),
            401 | 403 => Err(TmdbError::Auth { status }),
            429 => {
                let retry_after = parse_retry_after(resp).await;
                Err(TmdbError::RateLimited { retry_after })
            }
            s => Err(TmdbError::Server { status: s }),
        }
    }

    /// The change-ids for one complete **UTC calendar day** (`utc_day`,
    /// `YYYY-MM-DD`). Pages
    /// `/movie/changes?language=en-US&include_image_language=null&start_date=
    /// {utc_day}&end_date={utc_day}&page=N` to completion, returning the id list
    /// (in order — a day's list is unique) + the page count.
    ///
    /// This method is the boundary that maps our "complete UTC day D" to
    /// TMDB's date params. Today that mapping is the identity — the list
    /// endpoint's `start_date`/`end_date` are UTC calendar days (verified: a
    /// future day returns 0, the current day its partial changes, the prior
    /// day its complete changes). If TMDB's convention changes, only this
    /// method changes; no code outside it does TMDB date math.
    pub async fn changed_ids_for_day(&self, utc_day: &str) -> Result<ChangedIdsForDay, TmdbError> {
        let mut ids: Vec<i64> = Vec::new();
        let mut page = 1;
        let mut pages = 0;
        loop {
            self.limiter.acquire().await;
            let url = format!(
                "{}/movie/changes?language=en-US&include_image_language=null&start_date={utc_day}&end_date={utc_day}&page={page}&api_key={}",
                self.base, self.api_key
            );
            let resp = self
                .http
                .get(&url)
                .send()
                .await
                .map_err(|e| TmdbError::Network(e.to_string()))?;
            let status = resp.status().as_u16();
            let body = match status {
                401 | 403 => return Err(TmdbError::Auth { status }),
                422 => return Err(TmdbError::InvalidRange),
                429 => {
                    let retry_after = parse_retry_after(resp).await;
                    return Err(TmdbError::RateLimited { retry_after });
                }
                s if (500..600).contains(&s) => return Err(TmdbError::Server { status: s }),
                s if (200..300).contains(&s) => resp
                    .text()
                    .await
                    .map_err(|e| TmdbError::Network(e.to_string()))?,
                s => return Err(TmdbError::Http { status: s }),
            };
            let raw: RawChangesPage =
                serde_json::from_str(&body).map_err(|e| TmdbError::BadBody(e.to_string()))?;
            // A single day's list is unique (one entry per changed movie —
            // verified); cross-day dedup lives in `enumerate`.
            for entry in raw.results {
                ids.push(entry.id);
            }
            pages += 1;
            if page >= raw.total_pages.max(1) {
                break;
            }
            page += 1;
        }
        Ok(ChangedIdsForDay { ids, pages })
    }
}

/// Turn a completed response into the raw 200 body or a classified error.
/// (Parsing is split out to `parse_movie` so the cache can re-parse a stored
/// body without an HTTP call.)
async fn classify_body(resp: reqwest::Response, id: i64) -> Result<String, TmdbError> {
    let status = resp.status().as_u16();
    match status {
        404 => return Err(TmdbError::NotFound { id }),
        401 | 403 => return Err(TmdbError::Auth { status }),
        429 => {
            let retry_after = parse_retry_after(resp).await;
            return Err(TmdbError::RateLimited { retry_after });
        }
        s if (200..300).contains(&s) => {}
        s => return Err(TmdbError::Server { status: s }),
    }
    let body = resp
        .text()
        .await
        .map_err(|e| TmdbError::Network(e.to_string()))?;
    Ok(body)
}

/// Read the server's advised wait from a 429: the `Retry-After` header
/// (seconds, or an HTTP-date) then the body's `retry_after` (seconds). Capped
/// at 60 s so one odd value can't stall a worker for minutes.
async fn parse_retry_after(resp: reqwest::Response) -> Option<Duration> {
    const CAP: Duration = Duration::from_secs(60);
    // Seconds header ("Retry-After: 10"). The HTTP-date form is rare; a
    // non-numeric value falls through to the body check / None.
    if let Some(h) = resp.headers().get(reqwest::header::RETRY_AFTER)
        && let Ok(s) = h.to_str()
        && let Ok(secs) = s.trim().parse::<u64>()
    {
        return Some(Duration::from_secs(secs).min(CAP));
    }
    // Body form: {"retry_after": 10}.
    if let Ok(body) = resp.text().await
        && let Ok(v) = serde_json::from_str::<serde_json::Value>(&body)
        && let Some(n) = v.get("retry_after").and_then(|x| x.as_u64())
    {
        return Some(Duration::from_secs(n).min(CAP));
    }
    None
}

/// Parse a TMDB movie response body (detail + release_dates) into a flat
/// write payload. Pure — no HTTP — so it is fixture-testable.
pub fn parse_movie(body: &str) -> Result<MoviePayload, TmdbError> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|e| TmdbError::BadBody(e.to_string()))?;
    // Compact re-serialization of the whole object = the lossless payload.
    let details_json = value.to_string();
    let raw: Raw = serde_json::from_value(value).map_err(|e| TmdbError::BadBody(e.to_string()))?;

    let movie = MovieCols {
        id: raw.id,
        title: nz(raw.title),
        original_title: nz(raw.original_title),
        original_language: nz(raw.original_language),
        movie_status: nz(raw.status),
        release_date: nz(raw.release_date),
        runtime: raw.runtime,
        video: raw.video.unwrap_or(false),
        imdb_id: nz(raw.imdb_id),
        vote_average: raw.vote_average,
        vote_count: raw.vote_count,
        popularity: raw.popularity,
        overview: nz(raw.overview),
        tagline: nz(raw.tagline),
        genres: join_names(raw.genres),
        production_companies: join_names(raw.production_companies),
        production_countries: join_names(raw.production_countries),
        spoken_languages: join_names(raw.spoken_languages),
        budget: raw.budget,
        revenue: raw.revenue,
        homepage: nz(raw.homepage),
        poster_path: nz(raw.poster_path),
        backdrop_path: nz(raw.backdrop_path),
        details_json,
    };
    let releases = raw
        .release_dates
        .map(|rd| {
            rd.results
                .into_iter()
                .flat_map(|c| {
                    let country = nz(c.iso).unwrap_or_default();
                    c.release_dates.into_iter().filter_map(move |e| {
                        let release_type = e.rtype?;
                        let release_date = e
                            .release_date
                            .as_deref()
                            .map(|s| s.get(0..10).unwrap_or(s))
                            .filter(|s| !s.is_empty())?
                            .to_string();
                        Some(ReleaseRow {
                            country: country.clone(),
                            release_date,
                            release_type,
                            certification: nz(e.certification).unwrap_or_default(),
                            note: nz(e.note).unwrap_or_default(),
                        })
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    Ok(MoviePayload { movie, releases })
}

/// Empty/blank string → `None` (a nullable column gets SQL NULL, not `''`).
fn nz(s: Option<String>) -> Option<String> {
    s.filter(|x| !x.trim().is_empty())
}

/// `[{name}, …]` → `"a,b,c"` (deterministic: as returned); missing → `""`.
fn join_names(items: Option<Vec<Named>>) -> String {
    items
        .map(|v| {
            v.into_iter()
                .filter_map(|n| nz(n.name))
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default()
}

// --- Raw TMDB response shapes (deserialize only; unknown fields ignored) ---

#[derive(Deserialize)]
struct Raw {
    #[serde(default)]
    id: i64,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    original_title: Option<String>,
    #[serde(default)]
    original_language: Option<String>,
    #[serde(default, rename = "status")]
    status: Option<String>,
    #[serde(default)]
    release_date: Option<String>,
    #[serde(default)]
    runtime: Option<i32>,
    #[serde(default)]
    video: Option<bool>,
    #[serde(default)]
    imdb_id: Option<String>,
    #[serde(default)]
    vote_average: Option<f64>,
    #[serde(default)]
    vote_count: Option<i32>,
    #[serde(default)]
    popularity: Option<f64>,
    #[serde(default)]
    overview: Option<String>,
    #[serde(default)]
    tagline: Option<String>,
    #[serde(default)]
    genres: Option<Vec<Named>>,
    #[serde(default)]
    production_companies: Option<Vec<Named>>,
    #[serde(default)]
    production_countries: Option<Vec<Named>>,
    #[serde(default)]
    spoken_languages: Option<Vec<Named>>,
    #[serde(default)]
    budget: Option<i64>,
    #[serde(default)]
    revenue: Option<i64>,
    #[serde(default)]
    homepage: Option<String>,
    #[serde(default)]
    poster_path: Option<String>,
    #[serde(default)]
    backdrop_path: Option<String>,
    #[serde(default)]
    release_dates: Option<RawReleaseDates>,
}

#[derive(Deserialize)]
struct Named {
    #[serde(default)]
    name: Option<String>,
}

#[derive(Deserialize)]
struct RawReleaseDates {
    // TMDB uses `results` (not `countries`) for the per-country list.
    #[serde(default)]
    results: Vec<RawCountry>,
}

#[derive(Deserialize)]
struct RawCountry {
    #[serde(default, rename = "iso_3166_1")]
    iso: Option<String>,
    #[serde(default)]
    release_dates: Vec<RawEntry>,
}

#[derive(Deserialize)]
struct RawEntry {
    #[serde(default)]
    release_date: Option<String>,
    #[serde(default, rename = "type")]
    rtype: Option<i32>,
    #[serde(default)]
    certification: Option<String>,
    #[serde(default)]
    note: Option<String>,
}

/// `/movie/changes` list page: we only need the per-entry `id` and the paging
/// bound (`total_pages`). Unknown fields (change_key, time, data, …) ignored.
#[derive(Deserialize)]
struct RawChangesPage {
    #[serde(default)]
    total_pages: i32,
    #[serde(default)]
    results: Vec<RawChangeEntry>,
}

#[derive(Deserialize)]
struct RawChangeEntry {
    #[serde(default)]
    id: i64,
}
