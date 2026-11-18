//! Env-var-only configuration (no config files in M1).
//!
//! | Var                 | Default       | Meaning                          |
//! |---------------------|---------------|----------------------------------|
//! | `TMDB_API_KEY`      | — (required)  | TMDB v3 API key                  |
//! | `FILMFEST_PORT`     | `7000`        | HTTP bind port                   |
//! | `FILMFEST_HOST`     | `0.0.0.0`     | HTTP bind host                   |
//! | `FILMFEST_DATA_DIR` | `filmfest-data/` | Data dir (SQLite db lives here)|
//! | `FILMFEST_MAX_SEED_RECORDS` | (unset = all) | Dev/testing: process only the first N seed records |
//! | `FILMFEST_TMDB_RPS_LIMIT`   | `38`          | TMDB request-per-second cap (the single shared limiter) |
//! | `FILMFEST_TMDB_WORKERS`     | `24`          | Concurrent in-flight TMDB fetches in the crawl pool |
//! | `FILMFEST_TMDB_RETRIES`     | `5`           | Retries per id for 429/5xx/network before counting it failed |
//! | `FILMFEST_TMDB_PROGRESS_INTERVAL_SECS` | `10`  | Log-ticker interval; `0` = off |
//! | `FILMFEST_TMDB_CRAWL_LIMIT`  | (unset = all) | Dev/testing: cap items crawled per run (overrides per-run `limit` only if that is absent) |
//! | `FILMFEST_WRITE_BATCH`       | `100`         | Writer: max movies per SQLite transaction (deliberate buffer, committed together) |
//! | `FILMFEST_WRITE_BATCH_IDLE_MS` | `5`         | Writer: flush a partial batch after this much idle time (so slow tails don't stall) |
//!
//! Logging: `RUST_LOG` only (default `filmfest=debug`) — no project-specific variable.

use std::path::PathBuf;

use crate::cache::CacheMode;

#[derive(Debug)]
pub struct Config {
    // Used by the TMDB client; unused by the skeleton.
    #[allow(dead_code)]
    pub tmdb_api_key: String,
    pub port: u16,
    pub host: String,
    pub data_dir: PathBuf,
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

    // Response cache (M2.I7).
    /// Default cache mode: `off` | `auto` | `only`. A per-run `cache` (from
    /// `start-crawl`) takes precedence when present.
    pub tmdb_cache_mode: CacheMode,
    /// Valkey URL for the response cache (used by auto/only).
    pub tmdb_cache_url: String,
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

        let port = parse_u16(look, "FILMFEST_PORT", 7000)?;
        let host = look("FILMFEST_HOST").unwrap_or_else(|| "0.0.0.0".into());
        let data_dir =
            PathBuf::from(look("FILMFEST_DATA_DIR").unwrap_or_else(|| "filmfest-data/".into()));
        let max_seed_records = parse_opt_u64(look, "FILMFEST_MAX_SEED_RECORDS")?;
        let tmdb_rps_limit = parse_f64(look, "FILMFEST_TMDB_RPS_LIMIT", 38.0)?;
        let tmdb_workers = parse_usize(look, "FILMFEST_TMDB_WORKERS", 24)?;
        let tmdb_retries = parse_u32(look, "FILMFEST_TMDB_RETRIES", 5)?;
        let tmdb_progress_interval_secs =
            parse_u64(look, "FILMFEST_TMDB_PROGRESS_INTERVAL_SECS", 10)?;
        let tmdb_crawl_limit = parse_opt_u64(look, "FILMFEST_TMDB_CRAWL_LIMIT")?;
        let write_batch = parse_usize(look, "FILMFEST_WRITE_BATCH", 100)?;
        let write_batch_idle_ms = parse_u64(look, "FILMFEST_WRITE_BATCH_IDLE_MS", 5)?;
        let tmdb_cache_mode = look("FILMFEST_TMDB_CACHE")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .map_or(Ok(CacheMode::Off), |v| {
                CacheMode::parse(&v).ok_or_else(|| {
                    format!(
                        "FILMFEST_TMDB_CACHE must be off|readwrite|readonly|airgapped, got {v:?}"
                    )
                })
            })?;
        let tmdb_cache_url =
            look("FILMFEST_TMDB_CACHE_URL").unwrap_or_else(|| "redis://127.0.0.1:6379/0".into());

        Ok(Self {
            tmdb_api_key,
            port,
            host,
            data_dir,
            max_seed_records,
            tmdb_rps_limit,
            tmdb_workers,
            tmdb_retries,
            tmdb_progress_interval_secs,
            tmdb_crawl_limit,
            write_batch,
            write_batch_idle_ms,
            tmdb_cache_mode,
            tmdb_cache_url,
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
            data_dir: PathBuf::from("filmfest-data/"),
            max_seed_records: None,
            tmdb_rps_limit: 100.0,
            tmdb_workers: 4,
            tmdb_retries: 1,
            tmdb_progress_interval_secs: 0,
            tmdb_crawl_limit: None,
            write_batch: 1,
            write_batch_idle_ms: 0,
            tmdb_cache_mode: CacheMode::default(),
            tmdb_cache_url: "redis://127.0.0.1:6379/0".into(),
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
        assert_eq!(c.data_dir, PathBuf::from("filmfest-data/"));
    }

    #[test]
    fn overrides() {
        let c = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFEST_PORT", "8080"),
            ("FILMFEST_HOST", "0.0.0.0"),
        ])
        .unwrap();
        assert_eq!(c.port, 8080);
        assert_eq!(c.host, "0.0.0.0");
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
        let c = cfg(&[("TMDB_API_KEY", "k"), ("FILMFEST_MAX_SEED_RECORDS", "500")]).unwrap();
        assert_eq!(c.max_seed_records, Some(500));
        let c = cfg(&[("TMDB_API_KEY", "k")]).unwrap();
        assert_eq!(c.max_seed_records, None);
    }

    #[test]
    fn bad_max_seed_records_fails() {
        let e = cfg(&[("TMDB_API_KEY", "k"), ("FILMFEST_MAX_SEED_RECORDS", "many")]).unwrap_err();
        assert!(e.contains("FILMFEST_MAX_SEED_RECORDS"), "{e}");
    }

    #[test]
    fn bad_port_fails() {
        let e = cfg(&[("TMDB_API_KEY", "k"), ("FILMFEST_PORT", "nope")]).unwrap_err();
        assert!(e.contains("FILMFEST_PORT"), "{e}");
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
        assert_eq!(c.tmdb_cache_mode, CacheMode::Off);
        assert_eq!(c.tmdb_cache_url, "redis://127.0.0.1:6379/0");
    }

    #[test]
    fn crawl_overrides() {
        let c = cfg(&[
            ("TMDB_API_KEY", "k"),
            ("FILMFEST_TMDB_RPS_LIMIT", "10"),
            ("FILMFEST_TMDB_WORKERS", "4"),
            ("FILMFEST_TMDB_RETRIES", "2"),
            ("FILMFEST_TMDB_PROGRESS_INTERVAL_SECS", "0"),
            ("FILMFEST_TMDB_CRAWL_LIMIT", "500"),
            ("FILMFEST_WRITE_BATCH", "50"),
            ("FILMFEST_WRITE_BATCH_IDLE_MS", "20"),
            ("FILMFEST_TMDB_CACHE", "readwrite"),
            ("FILMFEST_TMDB_CACHE_URL", "redis://valkey:6379/0"),
        ])
        .unwrap();
        assert_eq!(c.tmdb_rps_limit, 10.0);
        assert_eq!(c.tmdb_workers, 4);
        assert_eq!(c.tmdb_retries, 2);
        assert_eq!(c.tmdb_progress_interval_secs, 0);
        assert_eq!(c.tmdb_crawl_limit, Some(500));
        assert_eq!(c.write_batch, 50);
        assert_eq!(c.write_batch_idle_ms, 20);
        assert_eq!(c.tmdb_cache_mode, CacheMode::ReadWrite);
        assert_eq!(c.tmdb_cache_url, "redis://valkey:6379/0");
    }

    #[test]
    fn bad_crawl_rps_fails() {
        let e = cfg(&[("TMDB_API_KEY", "k"), ("FILMFEST_TMDB_RPS_LIMIT", "many")]).unwrap_err();
        assert!(e.contains("FILMFEST_TMDB_RPS_LIMIT"), "{e}");
    }

    #[test]
    fn bad_cache_mode_fails() {
        let e = cfg(&[("TMDB_API_KEY", "k"), ("FILMFEST_TMDB_CACHE", "maybe")]).unwrap_err();
        assert!(e.contains("FILMFEST_TMDB_CACHE"), "{e}");
    }
}
