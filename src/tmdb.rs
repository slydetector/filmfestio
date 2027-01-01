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

/// Cap on the response body retained in a [`TmdbExchange`] (bytes). TMDB error
/// bodies are ~100 B; this bounds one large 200 from bloating an error log.
const EXCHANGE_BODY_CAP: usize = 4096;

/// The full request/response for a TMDB API call, attached to [`TmdbError`] so
/// an error log is self-diagnosing (no guessing). The `api_key` in the URL is
/// masked (it's a secret); the body is capped; `set-cookie` is dropped.
#[derive(Debug, Clone)]
pub struct TmdbExchange {
    /// HTTP method (all TMDB calls are GET).
    pub method: &'static str,
    /// Full request URL, `api_key` masked.
    pub url: String,
    /// Response status code.
    pub status: u16,
    /// Response headers, one `Name: value` per line.
    pub headers: String,
    /// Response body, capped at [`EXCHANGE_BODY_CAP`] bytes.
    pub body: String,
}

impl TmdbExchange {
    /// Build from the request URL + a completed response's status/headers/body.
    /// The body is read once by the caller and passed in (a `reqwest` body is
    /// consumed on read). Masks the API key; caps the body.
    fn from_parts(
        url: &str,
        status: u16,
        headers: &reqwest::header::HeaderMap,
        body: &str,
    ) -> Self {
        Self {
            method: "GET",
            url: mask_api_key(url),
            status,
            headers: format_headers(headers),
            body: cap_body(body, EXCHANGE_BODY_CAP),
        }
    }
}

/// Mask the `api_key` query param (a secret) in a URL. All TMDB URLs end in
/// `api_key=<key>`, so everything from the last `api_key=` on is replaced.
fn mask_api_key(url: &str) -> String {
    match url.rfind("api_key=") {
        Some(i) => format!("{}api_key=***", &url[..i]),
        None => url.to_string(),
    }
}

/// Format response headers as `Name: value` lines; drop `set-cookie` (opaque,
/// potentially sensitive); non-UTF-8 values become `<non-utf8>`.
fn format_headers(headers: &reqwest::header::HeaderMap) -> String {
    headers
        .iter()
        .filter(|(k, _)| k.as_str() != "set-cookie")
        .map(|(k, v)| format!("{}: {}", k.as_str(), v.to_str().unwrap_or("<non-utf8>")))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Cap a string at `max` bytes on a char boundary, noting how many were cut.
fn cap_body(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…[+{} bytes]", &s[..end], s.len() - end)
}

/// True when a 400 body is TMDB's "Invalid page" error (`status_code: 22`) —
/// the page-cap signal (a page past the max, e.g. 1000). Distinguishes the cap
/// from a real 400 (bad date, etc.), which still fails the run.
fn is_invalid_page(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get("status_code").and_then(|c| c.as_i64()))
        == Some(22)
}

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
    NotFound { id: i64, ex: TmdbExchange },
    /// 401/403 — bad (or revoked) API key. Fail fast, abort the run.
    #[error("bad TMDB API key (HTTP {status})")]
    Auth { status: u16, ex: TmdbExchange },
    /// 429 — rate limited. `retry_after` is the server's advised wait
    /// (`Retry-After` header, then the body's `retry_after`), if any.
    #[error("rate limited")]
    RateLimited {
        retry_after: Option<Duration>,
        ex: TmdbExchange,
    },
    /// 5xx — transient server error; retry with backoff.
    #[error("TMDB server error (HTTP {status})")]
    Server { status: u16, ex: TmdbExchange },
    /// 422 — the `/movie/changes` date range is too wide (TMDB accepts at most
    /// a 14-day window). A clear, non-silent failure — not an empty list.
    #[error("TMDB /movie/changes: date range too wide (HTTP 422)")]
    InvalidRange { ex: TmdbExchange },
    /// A non-2xx status no other variant covers (e.g. 400, 404).
    #[error("TMDB HTTP {status}")]
    Http { status: u16, ex: TmdbExchange },
    /// Connection-level failure (DNS, reset, timeout).
    #[error("network error: {0}")]
    Network(String),
    /// 200, but the body did not parse as a movie object.
    #[error("bad response body: {0}")]
    BadBody(String),
    /// The response cache (Valkey) could not be read/written.
    #[error("cache error: {0}")]
    Cache(String),
    /// The run was cancelled (SIGINT) mid-fetch. Not a failure — the id stays
    /// unfetched; the pool drains and the run is recorded as aborted-by-cancel.
    #[error("crawl cancelled")]
    Cancelled,
}

impl TmdbError {
    /// The request/response context, when this is an HTTP-level error.
    pub fn exchange(&self) -> Option<&TmdbExchange> {
        match self {
            Self::NotFound { ex, .. }
            | Self::Auth { ex, .. }
            | Self::RateLimited { ex, .. }
            | Self::Server { ex, .. }
            | Self::InvalidRange { ex }
            | Self::Http { ex, .. } => Some(ex),
            _ => None,
        }
    }

    /// Log this error at ERROR level with the full request/response context
    /// (when available), so the log is self-diagnosing — no guessing.
    pub fn log_error(&self, context: &str) {
        match self.exchange() {
            Some(ex) => tracing::error!(
                %context,
                status = ex.status,
                url = %ex.url,
                headers = %ex.headers,
                body = %ex.body,
                "TMDB API error"
            ),
            None => tracing::error!(%context, error = %self, "TMDB API error"),
        }
    }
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
    /// The changed movie ids fetched (one entry per changed movie).
    pub ids: Vec<i64>,
    /// List pages fetched.
    pub pages: u32,
    /// TMDB's reported `total_pages` for the day.
    pub total_pages: u32,
    /// TMDB's reported `total_results` for the day.
    pub total_results: u32,
    /// `true` when the day hit TMDB's page cap before `total_pages` — `ids` is
    /// partial and the tail is dropped (data loss, logged by the caller).
    pub truncated: bool,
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
            // Advertise `Accept-Encoding: gzip` and decompress transparently,
            // so a compressed reply still reaches `.text()` as JSON.
            .gzip(true)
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
        classify_body(resp, id, &url).await
    }

    /// Validate the API key with one cheap call. 200 → Ok;
    /// 401/403 → [`TmdbError::Auth`].
    pub async fn validate_key(&self) -> Result<(), TmdbError> {
        let url = format!("{}/configuration?api_key={}", self.base, self.api_key);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| TmdbError::Network(e.to_string()))?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let body = resp
            .text()
            .await
            .map_err(|e| TmdbError::Network(e.to_string()))?;
        match status {
            s if (200..300).contains(&s) => Ok(()),
            401 | 403 => Err(TmdbError::Auth {
                status,
                ex: TmdbExchange::from_parts(&url, status, &headers, &body),
            }),
            429 => {
                let retry_after = parse_retry_after(&headers, &body);
                Err(TmdbError::RateLimited {
                    retry_after,
                    ex: TmdbExchange::from_parts(&url, status, &headers, &body),
                })
            }
            s => Err(TmdbError::Server {
                status: s,
                ex: TmdbExchange::from_parts(&url, status, &headers, &body),
            }),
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
        let mut pages = 0u32;
        let mut total_pages = 0u32;
        let mut total_results = 0u32;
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
            let headers = resp.headers().clone();
            let body = resp
                .text()
                .await
                .map_err(|e| TmdbError::Network(e.to_string()))?;
            match status {
                s if (200..300).contains(&s) => {
                    let raw: RawChangesPage = serde_json::from_str(&body)
                        .map_err(|e| TmdbError::BadBody(e.to_string()))?;
                    total_pages = raw.total_pages.max(0) as u32;
                    total_results = raw.total_results.max(0) as u32;
                    // A single day's list is unique (one entry per changed
                    // movie — verified); cross-day dedup lives in `enumerate`.
                    for entry in raw.results {
                        ids.push(entry.id);
                    }
                    pages += 1;
                    if page >= total_pages.max(1) {
                        break;
                    }
                    page += 1;
                }
                400 => {
                    // The page cap: TMDB 400s with `status_code: 22` ("Invalid
                    // page") past the max page. Treat as end-of-list (truncated)
                    // — return what we have — not a failure, so the run isn't
                    // stuck re-fetching the same day. A real 400 (bad date, …)
                    // still fails.
                    if page > 1 && is_invalid_page(&body) {
                        return Ok(ChangedIdsForDay {
                            ids,
                            pages,
                            total_pages,
                            total_results,
                            truncated: true,
                        });
                    }
                    return Err(TmdbError::Http {
                        status: 400,
                        ex: TmdbExchange::from_parts(&url, status, &headers, &body),
                    });
                }
                401 | 403 => {
                    return Err(TmdbError::Auth {
                        status,
                        ex: TmdbExchange::from_parts(&url, status, &headers, &body),
                    });
                }
                422 => {
                    return Err(TmdbError::InvalidRange {
                        ex: TmdbExchange::from_parts(&url, status, &headers, &body),
                    });
                }
                429 => {
                    let retry_after = parse_retry_after(&headers, &body);
                    return Err(TmdbError::RateLimited {
                        retry_after,
                        ex: TmdbExchange::from_parts(&url, status, &headers, &body),
                    });
                }
                s if (500..600).contains(&s) => {
                    return Err(TmdbError::Server {
                        status: s,
                        ex: TmdbExchange::from_parts(&url, status, &headers, &body),
                    });
                }
                s => {
                    return Err(TmdbError::Http {
                        status: s,
                        ex: TmdbExchange::from_parts(&url, status, &headers, &body),
                    });
                }
            }
        }
        Ok(ChangedIdsForDay {
            ids,
            pages,
            total_pages,
            total_results,
            truncated: false,
        })
    }
}

/// Turn a completed response into the raw 200 body or a classified error.
/// (Parsing is split out to `parse_movie` so the cache can re-parse a stored
/// body without an HTTP call.)
async fn classify_body(resp: reqwest::Response, id: i64, url: &str) -> Result<String, TmdbError> {
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let body = resp
        .text()
        .await
        .map_err(|e| TmdbError::Network(e.to_string()))?;
    match status {
        404 => {
            return Err(TmdbError::NotFound {
                id,
                ex: TmdbExchange::from_parts(url, status, &headers, &body),
            });
        }
        401 | 403 => {
            return Err(TmdbError::Auth {
                status,
                ex: TmdbExchange::from_parts(url, status, &headers, &body),
            });
        }
        429 => {
            let retry_after = parse_retry_after(&headers, &body);
            return Err(TmdbError::RateLimited {
                retry_after,
                ex: TmdbExchange::from_parts(url, status, &headers, &body),
            });
        }
        s if (200..300).contains(&s) => {}
        s => {
            return Err(TmdbError::Server {
                status: s,
                ex: TmdbExchange::from_parts(url, status, &headers, &body),
            });
        }
    }
    Ok(body)
}

/// Read the server's advised wait from a 429: the `Retry-After` header
/// (seconds, or an HTTP-date) then the body's `retry_after` (seconds). Capped
/// at 60 s so one odd value can't stall a worker for minutes. Pure — the body
/// is read by the caller (a `reqwest` body is consumed on read).
fn parse_retry_after(headers: &reqwest::header::HeaderMap, body: &str) -> Option<Duration> {
    const CAP: Duration = Duration::from_secs(60);
    // Seconds header ("Retry-After: 10"). The HTTP-date form is rare; a
    // non-numeric value falls through to the body check / None.
    if let Some(h) = headers.get(reqwest::header::RETRY_AFTER)
        && let Ok(s) = h.to_str()
        && let Ok(secs) = s.trim().parse::<u64>()
    {
        return Some(Duration::from_secs(secs).min(CAP));
    }
    // Body form: {"retry_after": 10}.
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(body)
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
    total_results: i32,
    #[serde(default)]
    results: Vec<RawChangeEntry>,
}

#[derive(Deserialize)]
struct RawChangeEntry {
    #[serde(default)]
    id: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_invalid_page_detects_status_code_22() {
        assert!(is_invalid_page(
            r#"{"status_code":22,"status_message":"Invalid page"}"#
        ));
        assert!(!is_invalid_page(
            r#"{"status_code":23,"status_message":"Invalid date"}"#
        ));
        assert!(!is_invalid_page(
            r#"{"status_code":7,"status_message":"Invalid API key"}"#
        ));
        assert!(!is_invalid_page("not json"));
        assert!(!is_invalid_page(r#"{"results":[]}"#));
    }

    #[test]
    fn mask_api_key_hides_the_secret() {
        let url = "https://api.themoviedb.org/3/movie/changes?start_date=2026-12-20&page=1&api_key=abc123";
        assert_eq!(
            mask_api_key(url),
            "https://api.themoviedb.org/3/movie/changes?start_date=2026-12-20&page=1&api_key=***"
        );
        // No api_key → unchanged.
        assert_eq!(mask_api_key("https://x/y?z=1"), "https://x/y?z=1");
    }

    #[test]
    fn cap_body_bounds_long_bodies_on_char_boundary() {
        assert_eq!(cap_body("abc", 10), "abc");
        let long = "a".repeat(100);
        let capped = cap_body(&long, 10);
        assert!(capped.starts_with("aaaaaaaaaa"));
        assert!(capped.ends_with("[+90 bytes]"));
        // Multibyte: the cap lands on a char boundary (no panic).
        let multi = "é".repeat(100);
        assert!(cap_body(&multi, 11).starts_with("ééééé"));
    }
}
