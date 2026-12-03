//! Env-var-only configuration (no config files in M1).
//!
//! | Var                 | Default       | Meaning                          |
//! |---------------------|---------------|----------------------------------|
//! | `TMDB_API_KEY`      | — (required)  | TMDB v3 API key                  |
//! | `FILMFESTIO_PORT`     | `7000`        | HTTP bind port                   |
//! | `FILMFESTIO_HOST`     | `0.0.0.0`     | HTTP bind host                   |
//! | `FILMFESTIO_BASE_URL`  | (unset = `http://{host}:{port}`) | The external base URL (behind a reverse proxy); used for the install/configure URLs + the manifest logo |
//! | `FILMFESTIO_DATA_DIR` | `filmfestio-data/` | Data dir (SQLite db lives here)|
//! | `FILMFESTIO_CATALOG_PAGE_SIZE` | `40`  | Catalog items per page (the SQL `LIMIT`); raise it to fit a whole festival on one page (e.g. for a full-catalog shuffle in AIOStreams) |
//! | `FILMFESTIO_MAX_SEED_RECORDS` | (unset = all) | Dev/testing: process only the first N seed records |
//! | `FILMFESTIO_TMDB_RPS_LIMIT`   | `38`          | TMDB request-per-second cap (the single shared limiter) |
//! | `FILMFESTIO_TMDB_WORKERS`     | `24`          | Concurrent in-flight TMDB fetches in the crawl pool |
//! | `FILMFESTIO_TMDB_RETRIES`     | `5`           | Retries per id for 429/5xx/network before counting it failed |
//! | `FILMFESTIO_TMDB_PROGRESS_INTERVAL_SECS` | `10`  | Log-ticker interval; `0` = off |
//! | `FILMFESTIO_TMDB_CRAWL_LIMIT`  | (unset = all) | Dev/testing: cap items crawled per run (overrides per-run `limit` only if that is absent) |
//! | `FILMFESTIO_WRITE_BATCH`       | `100`         | Writer: max movies per SQLite transaction (deliberate buffer, committed together) |
//! | `FILMFESTIO_WRITE_BATCH_IDLE_MS` | `5`         | Writer: flush a partial batch after this much idle time (so slow tails don't stall) |
//! | `FILMFESTIO_TMDB_CACHE_URL`  | (unset = off) | TMDB response cache (Valkey) URL — its **presence** turns the cache on |
//! | `FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY` | `30m` | Fire time: UTC midnight + this delay (`30m`, `2h30m`, …; `0 ≤ d < 24h`) |
//!
//! The daily CDC scheduler always runs. Before a crawl sets the cursor it's a
//! graceful no-op (`NoCursor`); after, it keeps the catalog current.
//!
//! The CDC re-fetches on the crawl's client + workers (single-flight with the
//! crawl, so they share `FILMFESTIO_TMDB_RPS_LIMIT` and `FILMFESTIO_TMDB_WORKERS`).
//!
//! Logging: `RUST_LOG` only (default `filmfestio=debug`) — no project-specific variable.

use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use jiff::{Span, SpanRelativeTo};

#[derive(Debug)]
pub struct Config {
    // Used by the TMDB client; unused by the skeleton.
    #[allow(dead_code)]
    pub tmdb_api_key: String,
    pub port: u16,
    pub host: String,
    /// The external base URL (where the addon is reachable, e.g. behind a
    /// reverse proxy). Used to build the install/configure URLs + the manifest
    /// logo. `None` → fall back to `http://{host}:{port}` (direct access).
    pub base_url: Option<String>,
    pub data_dir: PathBuf,
    /// Catalog items per page (the SQL `LIMIT` in the catalog query). Raise it
    /// to fit a whole festival on one page (e.g. for a full-catalog shuffle in
    /// AIOStreams, which shuffles per page).
    pub catalog_page_size: i64,
    /// `None` = whole seed file. `Some(n)` = first n records only
    /// (dev/testing — the real seed is 1.3M lines).
    pub max_seed_records: Option<u64>,

    // Crawl (M2).
    pub tmdb_rps_limit: f64,
    pub tmdb_workers: usize,
    pub tmdb_retries: u32,
    pub tmdb_progress_interval_secs: u64,
    /// Dev/testing cap on items crawled per run. A per-run `limit` (from the
    /// `start-crawl` action) takes precedence when present.
    pub tmdb_crawl_limit: Option<u64>,

    // Writer batching (M2.I8): deliberate buffer, committed per transaction.
    /// Max movies per SQLite transaction. The writer accumulates up to this
    /// many upserts, then commits them together (amortizes the commit).
    pub write_batch: usize,
    /// Flush a partial batch after this many idle ms (so a slow tail / the end
    /// of the crawl doesn't stall waiting for a full batch).
    pub write_batch_idle_ms: u64,

    // Response cache.
    /// Valkey URL for the TMDB response cache. **Presence** turns the cache on
    /// (`readwrite` for the crawl, `refresh` for CDC); `None` = off (plain API).
    pub tmdb_cache_url: Option<String>,

    // CDC (M3.I4): the daily changes-increment scheduler (always on).
    /// The CDC fire time: UTC midnight + this delay (e.g. `30m`).
    pub cdc_delay: Duration,
}

type Lookup = dyn Fn(&str) -> Option<String>;

impl Config {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(&|k| std::env::var(k).ok())
    }

    pub fn from_lookup(look: &Lookup) -> Result<Self, String> {
        let tmdb_api_key = look("TMDB_API_KEY")
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| "TMDB_API_KEY is required (TMDB v3 API key)".to_string())?;

        let port = parse_u16(look, "FILMFESTIO_PORT", 7000)?;
        let host = look("FILMFESTIO_HOST").unwrap_or_else(|| "0.0.0.0".into());
        let base_url = parse_opt_string(look, "FILMFESTIO_BASE_URL");
        let data_dir =
            PathBuf::from(look("FILMFESTIO_DATA_DIR").unwrap_or_else(|| "filmfestio-data/".into()));
        let catalog_page_size = parse_i64(
            look,
            "FILMFESTIO_CATALOG_PAGE_SIZE",
            crate::web::catalog::PAGE_SIZE,
        )?;
        let max_seed_records = parse_opt_u64(look, "FILMFESTIO_MAX_SEED_RECORDS")?;
        let tmdb_rps_limit = parse_f64(look, "FILMFESTIO_TMDB_RPS_LIMIT", 38.0)?;
        let tmdb_workers = parse_usize(look, "FILMFESTIO_TMDB_WORKERS", 24)?;
        let tmdb_retries = parse_u32(look, "FILMFESTIO_TMDB_RETRIES", 5)?;
        let tmdb_progress_interval_secs =
            parse_u64(look, "FILMFESTIO_TMDB_PROGRESS_INTERVAL_SECS", 10)?;
        let tmdb_crawl_limit = parse_opt_u64(look, "FILMFESTIO_TMDB_CRAWL_LIMIT")?;
        let write_batch = parse_usize(look, "FILMFESTIO_WRITE_BATCH", 100)?;
        let write_batch_idle_ms = parse_u64(look, "FILMFESTIO_WRITE_BATCH_IDLE_MS", 5)?;
        let tmdb_cache_url = parse_opt_string(look, "FILMFESTIO_TMDB_CACHE_URL");
        let cdc_delay = parse_duration(look, "FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY", 30 * 60)?;

        Ok(Self {
            tmdb_api_key,
            port,
            host,
            base_url,
            data_dir,
            catalog_page_size,
            max_seed_records,
            tmdb_rps_limit,
            tmdb_workers,
            tmdb_retries,
            tmdb_progress_interval_secs,
            tmdb_crawl_limit,
            write_batch,
            write_batch_idle_ms,
            tmdb_cache_url,
            cdc_delay,
        })
    }
}

impl Default for Config {
    /// A sensible test/dev baseline: a valid config (dummy key, ephemeral port,
    /// fast crawl params, cache off). Tests override `data_dir` (and a field or
    /// two) via `Config { data_dir, ..Config::default() }`; production builds
    /// from the environment via `from_env`.
    fn default() -> Self {
        Self {
            tmdb_api_key: "k".into(),
            port: 0,
            host: "0.0.0.0".into(),
            base_url: None,
            data_dir: PathBuf::from("filmfestio-data/"),
            catalog_page_size: crate::web::catalog::PAGE_SIZE,
            max_seed_records: None,
            tmdb_rps_limit: 100.0,
            tmdb_workers: 4,
            tmdb_retries: 1,
            tmdb_progress_interval_secs: 0,
            tmdb_crawl_limit: None,
            write_batch: 1,
            write_batch_idle_ms: 0,
            tmdb_cache_url: None,
            cdc_delay: Duration::from_secs(30 * 60),
        }
    }
}

fn parse_opt_u64(look: &Lookup, key: &str) -> Result<Option<u64>, String> {
    let Some(v) = look(key) else {
        return Ok(None);
    };
    if v.trim().is_empty() {
        return Ok(None);
    }
    v.trim()
        .parse::<u64>()
        .map(Some)
        .map_err(|_| format!("{key} must be a positive integer record count, got `{v}`"))
}

/// A string var: `None` when absent or blank (e.g. the cache-URL toggle).
fn parse_opt_string(look: &Lookup, key: &str) -> Option<String> {
    look(key)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn parse_u16(look: &Lookup, key: &str, default: u16) -> Result<u16, String> {
    let Some(v) = look(key) else {
        return Ok(default);
    };
    if v.trim().is_empty() {
        return Ok(default);
    }
    v.parse::<u16>()
        .map_err(|_| format!("{key} must be a port number (1-65535), got `{v}`"))
}

fn parse_f64(look: &Lookup, key: &str, default: f64) -> Result<f64, String> {
    let Some(v) = look(key) else {
        return Ok(default);
    };
    if v.trim().is_empty() {
        return Ok(default);
    }
    v.trim()
        .parse::<f64>()
        .map_err(|_| format!("{key} must be a number, got `{v}`"))
}

fn parse_usize(look: &Lookup, key: &str, default: usize) -> Result<usize, String> {
    let Some(v) = look(key) else {
        return Ok(default);
    };
    if v.trim().is_empty() {
        return Ok(default);
    }
    v.trim()
        .parse::<usize>()
        .map_err(|_| format!("{key} must be a positive integer, got `{v}`"))
}

fn parse_u32(look: &Lookup, key: &str, default: u32) -> Result<u32, String> {
    let Some(v) = look(key) else {
        return Ok(default);
    };
    if v.trim().is_empty() {
        return Ok(default);
    }
    v.trim()
        .parse::<u32>()
        .map_err(|_| format!("{key} must be a positive integer, got `{v}`"))
}

fn parse_u64(look: &Lookup, key: &str, default: u64) -> Result<u64, String> {
    let Some(v) = look(key) else {
        return Ok(default);
    };
    if v.trim().is_empty() {
        return Ok(default);
    }
    v.trim()
        .parse::<u64>()
        .map_err(|_| format!("{key} must be a positive integer, got `{v}`"))
}

/// A positive integer (>= 1) — e.g. the catalog page size.
fn parse_i64(look: &Lookup, key: &str, default: i64) -> Result<i64, String> {
    let Some(v) = look(key) else {
        return Ok(default);
    };
    if v.trim().is_empty() {
        return Ok(default);
    }
    let n: i64 = v
        .trim()
        .parse::<i64>()
        .map_err(|_| format!("{key} must be an integer, got `{v}`"))?;
    if n < 1 {
        return Err(format!("{key} must be >= 1, got `{n}`"));
    }
    Ok(n)
}

/// A human-friendly duration (`30m`, `2h30m`, `90s`, …) in `0 ≤ d < 24h`.
fn parse_duration(look: &Lookup, key: &str, default_secs: u64) -> Result<Duration, String> {
    let default = Duration::from_secs(default_secs);
    let Some(v) = look(key) else {
        return Ok(default);
    };
    let s = v.trim().to_string();
    if s.is_empty() {
        return Ok(default);
    }
    let span = Span::from_str(&s)
        .map_err(|_| format!("{key} must be a duration like `30m` or `2h30m`, got `{s}`"))?;
    let secs = span
        .to_duration(SpanRelativeTo::days_are_24_hours())
        .map_err(|e| format!("{key}: invalid duration `{s}`: {e}"))?
        .as_secs_f64();
    if secs < 0.0 {
        return Err(format!("{key} must be non-negative, got `{s}`"));
    }
    if secs >= 24.0 * 3600.0 {
        return Err(format!("{key} must be < 24h, got `{s}`"));
    }
    Ok(Duration::from_secs(secs as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn cfg(vars: &[(&str, &str)]) -> Result<Config, String> {
        let m: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_lookup(&move |k| m.get(k).cloned())
    }

    #[test]
    fn defaults() {
        let c = cfg(&[("TMDB_API_KEY", "k")]).unwrap();
        assert_eq!(c.port, 7000);
        assert_eq!(c.host, "0.0.0.0");
        assert_eq!(c.data_dir, PathBuf::from("filmfestio-data/"));
    }

    #[test]
    fn overrides() {
        let c = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_PORT", "8080"),
            ("FILMFESTIO_HOST", "0.0.0.0"),
        ])
        .unwrap();
        assert_eq!(c.port, 8080);
        assert_eq!(c.host, "0.0.0.0");
    }

    #[test]
    fn base_url_parse() {
        // Unset → None (the helper falls back to http://{host}:{port}).
        let c = cfg(&[("TMDB_API_KEY", "k")]).unwrap();
        assert_eq!(c.base_url, None);
        // Set → Some (a full external URL, including a path prefix).
        let c = cfg(&[
            ("TMDB_API_KEY", "k"),
            (
                "FILMFESTIO_BASE_URL",
                "https://films.example.com/filmfestio",
            ),
        ])
        .unwrap();
        assert_eq!(
            c.base_url,
            Some("https://films.example.com/filmfestio".into())
        );
        // Blank → None (treated as unset).
        let c = cfg(&[("TMDB_API_KEY", "k"), ("FILMFESTIO_BASE_URL", "  ")]).unwrap();
        assert_eq!(c.base_url, None);
    }

    #[test]
    fn missing_api_key_fails() {
        let e = cfg(&[]).unwrap_err();
        assert!(e.contains("TMDB_API_KEY"), "{e}");
    }

    #[test]
    fn empty_api_key_fails() {
        let e = cfg(&[("TMDB_API_KEY", "  ")]).unwrap_err();
        assert!(e.contains("TMDB_API_KEY"), "{e}");
    }

    #[test]
    fn max_seed_records_parse() {
        let c = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_MAX_SEED_RECORDS", "500"),
        ])
        .unwrap();
        assert_eq!(c.max_seed_records, Some(500));
        let c = cfg(&[("TMDB_API_KEY", "k")]).unwrap();
        assert_eq!(c.max_seed_records, None);
    }

    #[test]
    fn bad_max_seed_records_fails() {
        let e = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_MAX_SEED_RECORDS", "many"),
        ])
        .unwrap_err();
        assert!(e.contains("FILMFESTIO_MAX_SEED_RECORDS"), "{e}");
    }

    #[test]
    fn bad_port_fails() {
        let e = cfg(&[("TMDB_API_KEY", "k"), ("FILMFESTIO_PORT", "nope")]).unwrap_err();
        assert!(e.contains("FILMFESTIO_PORT"), "{e}");
    }

    #[test]
    fn catalog_page_size_default_and_override() {
        let c = cfg(&[("TMDB_API_KEY", "k")]).unwrap();
        assert_eq!(c.catalog_page_size, 40);
        let c = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_CATALOG_PAGE_SIZE", "5000"),
        ])
        .unwrap();
        assert_eq!(c.catalog_page_size, 5000);
    }

    #[test]
    fn bad_catalog_page_size_fails() {
        // Zero is rejected (a 0-item page is useless).
        let e = cfg(&[("TMDB_API_KEY", "k"), ("FILMFESTIO_CATALOG_PAGE_SIZE", "0")]).unwrap_err();
        assert!(e.contains("FILMFESTIO_CATALOG_PAGE_SIZE"), "{e}");
        // Non-integer is rejected.
        let e = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_CATALOG_PAGE_SIZE", "many"),
        ])
        .unwrap_err();
        assert!(e.contains("FILMFESTIO_CATALOG_PAGE_SIZE"), "{e}");
    }

    #[test]
    fn crawl_defaults() {
        let c = cfg(&[("TMDB_API_KEY", "k")]).unwrap();
        assert_eq!(c.tmdb_rps_limit, 38.0);
        assert_eq!(c.tmdb_workers, 24);
        assert_eq!(c.tmdb_retries, 5);
        assert_eq!(c.tmdb_progress_interval_secs, 10);
        assert_eq!(c.tmdb_crawl_limit, None);
        assert_eq!(c.write_batch, 100);
        assert_eq!(c.write_batch_idle_ms, 5);
        assert_eq!(c.tmdb_cache_url, None);
    }

    #[test]
    fn crawl_overrides() {
        let c = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_TMDB_RPS_LIMIT", "10"),
            ("FILMFESTIO_TMDB_WORKERS", "4"),
            ("FILMFESTIO_TMDB_RETRIES", "2"),
            ("FILMFESTIO_TMDB_PROGRESS_INTERVAL_SECS", "0"),
            ("FILMFESTIO_TMDB_CRAWL_LIMIT", "500"),
            ("FILMFESTIO_WRITE_BATCH", "50"),
            ("FILMFESTIO_WRITE_BATCH_IDLE_MS", "20"),
            ("FILMFESTIO_TMDB_CACHE_URL", "redis://valkey:6379/0"),
        ])
        .unwrap();
        assert_eq!(c.tmdb_rps_limit, 10.0);
        assert_eq!(c.tmdb_workers, 4);
        assert_eq!(c.tmdb_retries, 2);
        assert_eq!(c.tmdb_progress_interval_secs, 0);
        assert_eq!(c.tmdb_crawl_limit, Some(500));
        assert_eq!(c.write_batch, 50);
        assert_eq!(c.write_batch_idle_ms, 20);
        assert_eq!(c.tmdb_cache_url, Some("redis://valkey:6379/0".into()));
    }

    #[test]
    fn bad_crawl_rps_fails() {
        let e = cfg(&[("TMDB_API_KEY", "k"), ("FILMFESTIO_TMDB_RPS_LIMIT", "many")]).unwrap_err();
        assert!(e.contains("FILMFESTIO_TMDB_RPS_LIMIT"), "{e}");
    }

    #[test]
    fn cdc_defaults() {
        let c = cfg(&[("TMDB_API_KEY", "k")]).unwrap();
        assert_eq!(c.cdc_delay, std::time::Duration::from_secs(30 * 60));
    }

    #[test]
    fn cdc_overrides() {
        let c = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY", "2h30m"),
        ])
        .unwrap();
        assert_eq!(
            c.cdc_delay,
            std::time::Duration::from_secs((2 * 60 + 30) * 60)
        );
    }

    #[test]
    fn bad_cdc_delay_24h_fails() {
        let e = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY", "25h0m"),
        ])
        .unwrap_err();
        assert!(e.contains("FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY"), "{e}");
    }

    #[test]
    fn bad_cdc_delay_format_fails() {
        let e = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY", "soon"),
        ])
        .unwrap_err();
        assert!(e.contains("FILMFESTIO_CDC_POST_MIDNIGHT_UTC_DELAY"), "{e}");
    }
}
