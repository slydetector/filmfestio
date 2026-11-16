//! Seed download: walk the date plan, one date at a time; 403/404 falls
//! back to the prior day, 5xx/network errors retry ×3 with backoff +
//! jitter for that date. Streams to a `.part` file, renames on success —
//! a leftover `.part` is always re-downloaded, completed files are reused.

use std::path::Path;
use std::time::Duration;

use jiff::civil::Date;
use thiserror::Error;

/// Per-date retry schedule. Production: 5s/15s/45s + ≤500ms jitter
/// (08_m1_increments I3). Tests inject zeros — no wall-clock in cargo test.
#[derive(Debug, Clone)]
pub struct DownloadOpts {
    /// Delay before retry i (0-based). Fewer entries = fewer retries.
    pub backoff: Vec<Duration>,
    /// Random 0..jitter added to each backoff delay.
    pub jitter: Duration,
}

impl DownloadOpts {
    /// Production values (08 I3).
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

/// One date's outcome, recorded for the `tried` report (I4 surfaces it
/// in `tmdb_runs.detail` and the UI).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DateOutcome {
    pub date: Date,
    /// e.g. "404", "500", "reused", "200", "network: <msg>"
    pub status: String,
}

/// A successfully acquired seed file on local disk.
#[derive(Debug, Clone)]
pub struct SeedFile {
    pub date: Date,
    pub url: String,
    pub path: std::path::PathBuf,
    pub bytes: u64,
    /// Attempts made against `date` (1 = first try succeeded; 0 = reused
    /// a previously completed file).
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
pub struct SeedAcquisitionError {
    pub tried: Vec<DateOutcome>,
}

/// reqwest client with the production 60 s request timeout (08 I3).
pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builder")
}

fn file_name(date: &Date) -> String {
    date.strftime("movie_ids_%m_%d_%Y.json.gz").to_string()
}

fn url_for(base: &str, date: &Date) -> String {
    format!("{base}{}", file_name(date))
}

/// Download the first date in `plan` that is available, per the
/// fallback/retry policy. Never returns a partial file. `base` is the
/// export-bucket root (production: `SEED_BASE_URL`; tests: local stub).
pub async fn download(
    client: &reqwest::Client,
    data_dir: &Path,
    base: &str,
    plan: &[Date],
    opts: &DownloadOpts,
) -> Result<SeedFile, SeedAcquisitionError> {
    let seeds_dir = data_dir.join("seeds");
    std::fs::create_dir_all(&seeds_dir).map_err(|e| SeedAcquisitionError {
        tried: vec![DateOutcome {
            date: plan[0],
            status: format!("io: {e}"),
        }],
    })?;

    let mut tried: Vec<DateOutcome> = Vec::new();
    for date in plan {
        let final_path = seeds_dir.join(file_name(date));
        let url = url_for(base, date);

        // Completed file from a previous run: reuse, no download.
        if final_path.metadata().map(|m| m.len() > 0).unwrap_or(false) {
            let outcome = DateOutcome {
                date: *date,
                status: "reused".into(),
            };
            let bytes = final_path.metadata().unwrap().len();
            tried.push(outcome.clone());
            return Ok(SeedFile {
                date: *date,
                url,
                path: final_path,
                bytes,
                attempts: 0,
                tried,
            });
        }

        // A leftover .part from a killed run is re-downloaded, never reused.
        let part_path = seeds_dir.join(format!("{}.part", file_name(date)));
        let _ = std::fs::remove_file(&part_path);

        let mut attempt = 0u32;
        let last_status: String = loop {
            attempt += 1;
            match fetch_once(client, &url, &part_path).await {
                Ok(bytes) => {
                    std::fs::rename(&part_path, &final_path).map_err(|e| {
                        SeedAcquisitionError {
                            tried: tried.clone(),
                        }
                        .with_extra(DateOutcome {
                            date: *date,
                            status: format!("io: {e}"),
                        })
                    })?;
                    tried.push(DateOutcome {
                        date: *date,
                        status: "200".into(),
                    });
                    return Ok(SeedFile {
                        date: *date,
                        url,
                        path: final_path,
                        bytes,
                        attempts: attempt,
                        tried,
                    });
                }
                Err(OnceError::Gone(status)) => {
                    // 403/404 (or any other 4xx): the file simply is not
                    // there for this date — fall back to the prior day.
                    break status;
                }
                Err(OnceError::Retryable(status)) => {
                    let is_last = attempt as usize >= opts.backoff.len();
                    if !is_last {
                        let delay = opts.backoff[attempt as usize - 1] + jitter(opts.jitter);
                        tracing::debug!(
                            %date,
                            status = %status,
                            attempt,
                            delay_ms = delay.as_millis() as u64,
                            "seed download retrying"
                        );
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    break status;
                }
            }
        };
        tried.push(DateOutcome {
            date: *date,
            status: last_status,
        });
    }

    Err(SeedAcquisitionError { tried })
}

enum OnceError {
    /// Definitive for this date (4xx) — fall back to the next date.
    Gone(String),
    /// Transient (5xx / network) — retry this date.
    Retryable(String),
}

/// One GET attempt. On success streams the body to `part` and returns the
/// byte count; the file is left in place for the caller to rename.
async fn fetch_once(client: &reqwest::Client, url: &str, part: &Path) -> Result<u64, OnceError> {
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| OnceError::Retryable(format!("network: {e}")))?;

    let status = resp.status();
    if status.as_u16() == 403 || status.as_u16() == 404 {
        return Err(OnceError::Gone(status.as_u16().to_string()));
    }
    if (400..500).contains(&status.as_u16()) {
        return Err(OnceError::Gone(status.as_u16().to_string()));
    }
    if !status.is_success() {
        return Err(OnceError::Retryable(status.as_u16().to_string()));
    }

    let mut stream = resp.bytes_stream();
    let mut out = std::io::BufWriter::new(
        std::fs::File::options()
            .create(true)
            .write(true)
            .truncate(true)
            .open(part)
            .map_err(|e| OnceError::Retryable(format!("io: {e}")))?,
    );
    let mut bytes = 0u64;
    use futures_util::StreamExt as _;
    use std::io::Write as _;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| OnceError::Retryable(format!("network: {e}")))?;
        out.write_all(&chunk)
            .map_err(|e| OnceError::Retryable(format!("io: {e}")))?;
        bytes += chunk.len() as u64;
    }
    out.flush()
        .map_err(|e| OnceError::Retryable(format!("io: {e}")))?;
    Ok(bytes)
}

fn jitter(max: Duration) -> Duration {
    if max.is_zero() {
        return Duration::ZERO;
    }
    let ms = rand::random::<u64>() % max.as_millis() as u64;
    Duration::from_millis(ms)
}

impl SeedAcquisitionError {
    fn with_extra(mut self, extra: DateOutcome) -> Self {
        self.tried.push(extra);
        self
    }
}
