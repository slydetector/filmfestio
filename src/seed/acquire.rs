//! Seed acquisition: walk the date plan, one date at a time, and return
//! the first date that has a file — as a live, not-yet-consumed HTTP
//! `Response` to stream from. No file is written to disk (the body is
//! piped straight into the parse/load pipeline, `seed::stream`).
//!
//! 403/404 (any 4xx) falls back to the prior day; 5xx/network errors
//! retry ×3 with backoff + jitter for that date.

use std::time::Duration;

use jiff::civil::Date;
use thiserror::Error;

/// Per-date retry schedule. Production: 5s/15s/45s + ≤500ms jitter
/// Tests inject zeros — no wall-clock in cargo test.
#[derive(Debug, Clone)]
pub struct DownloadOpts {
    /// Delay before retry i (0-based). Fewer entries = fewer retries.
    pub backoff: Vec<Duration>,
    /// Random 0..jitter added to each backoff delay.
    pub jitter: Duration,
}

impl DownloadOpts {
    /// Production values.
    pub fn production() -> Self {
        Self {
            backoff: vec![
                Duration::from_secs(5),
                Duration::from_secs(15),
                Duration::from_secs(45),
            ],
            jitter: Duration::from_millis(500),
        }
    }

    /// No delays, no jitter — for tests.
    pub fn immediate() -> Self {
        Self {
            backoff: vec![Duration::ZERO, Duration::ZERO, Duration::ZERO],
            jitter: Duration::ZERO,
        }
    }
}

/// One date's outcome, recorded for the `tried` report (surfaces in
/// `tmdb_runs.detail` and the UI).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DateOutcome {
    pub date: Date,
    /// e.g. "404", "500", "network: <msg>", "200".
    pub status: String,
}

/// A date that has a seed file, plus the live response to stream from.
#[derive(Debug)]
pub struct ResolvedSeed {
    pub date: Date,
    pub url: String,
    /// 200 OK; body not yet consumed. The stream pipeline reads it.
    pub response: reqwest::Response,
    /// Attempts made against `date` (1 = first try succeeded).
    pub attempts: u32,
    /// Every date consulted, in order, up to and including `date`.
    pub tried: Vec<DateOutcome>,
}

/// Every date in the plan was exhausted.
#[derive(Debug, Error)]
#[error(
    "no seed file available — tried {} dates:\n  {}",
    tried.len(),
    tried
        .iter()
        .map(|t| format!("{} → {}", t.date, t.status))
        .collect::<Vec<_>>()
        .join("\n  ")
)]
pub struct AcquireError {
    pub tried: Vec<DateOutcome>,
}

/// reqwest client with the production 60 s timeout. The timeout
/// bounds a single stalled read, not the whole (large) download.
pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        // The seed file is itself gzip; `stream` decodes it. Keep
        // auto-decompression off so a `Content-Encoding: gzip` reply is
        // not decoded twice.
        .gzip(false)
        .build()
        .expect("client builder")
}

fn file_name(date: &Date) -> String {
    date.strftime("movie_ids_%m_%d_%Y.json.gz").to_string()
}

fn url_for(base: &str, date: &Date) -> String {
    format!("{base}{}", file_name(date))
}

/// Resolve the first date in `plan` that has a file, per the
/// fallback/retry policy. Returns a live 200 `Response` (stream from it)
/// plus the metadata the run report needs.
pub async fn resolve(
    client: &reqwest::Client,
    base: &str,
    plan: &[Date],
    opts: &DownloadOpts,
) -> Result<ResolvedSeed, AcquireError> {
    let mut tried: Vec<DateOutcome> = Vec::new();
    for date in plan {
        let url = url_for(base, date);
        let mut attempt = 0u32;
        let outcome: Result<reqwest::Response, String> = loop {
            attempt += 1;
            match try_fetch(client, &url).await {
                Ok(response) => break Ok(response),
                Err(OnceError::Gone(status)) => break Err(status),
                Err(OnceError::Retryable(status)) => {
                    if (attempt as usize) >= opts.backoff.len() {
                        break Err(status);
                    }
                    let delay = opts.backoff[(attempt - 1) as usize] + jitter(opts.jitter);
                    tracing::debug!(
                        %date,
                        %status,
                        attempt,
                        delay_ms = delay.as_millis() as u64,
                        "seed fetch retrying"
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        };
        match outcome {
            Ok(response) => {
                tried.push(DateOutcome {
                    date: *date,
                    status: "200".into(),
                });
                return Ok(ResolvedSeed {
                    date: *date,
                    url,
                    response,
                    attempts: attempt,
                    tried,
                });
            }
            Err(status) => tried.push(DateOutcome {
                date: *date,
                status,
            }),
        }
    }
    Err(AcquireError { tried })
}

enum OnceError {
    /// Definitive for this date (any 4xx) — fall back to the next date.
    Gone(String),
    /// Transient (5xx / network) — retry this date.
    Retryable(String),
}

/// One GET attempt. On 2xx returns the live response; 4xx is definitive
/// for the date; 5xx/network is retryable.
async fn try_fetch(client: &reqwest::Client, url: &str) -> Result<reqwest::Response, OnceError> {
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| OnceError::Retryable(format!("network: {e}")))?;

    let status = resp.status().as_u16();
    if (400..500).contains(&status) {
        return Err(OnceError::Gone(status.to_string()));
    }
    if (200..300).contains(&status) {
        return Ok(resp);
    }
    Err(OnceError::Retryable(status.to_string()))
}

fn jitter(max: Duration) -> Duration {
    if max.is_zero() {
        return Duration::ZERO;
    }
    let ms = rand::random::<u64>() % max.as_millis() as u64;
    Duration::from_millis(ms)
}
