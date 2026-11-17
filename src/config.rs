//! Env-var-only configuration (no config files in M1).
//!
//! | Var                 | Default       | Meaning                          |
//! |---------------------|---------------|----------------------------------|
//! | `TMDB_API_KEY`      | — (required)  | TMDB v3 API key                  |
//! | `FILMFEST_PORT`     | `7000`        | HTTP bind port                   |
//! | `FILMFEST_HOST`     | `0.0.0.0`     | HTTP bind host                   |
//! | `FILMFEST_DATA_DIR` | `filmfest-data/` | Data dir (SQLite db lives here)|
//! | `FILMFEST_MAX_SEED_RECORDS` | (unset = all) | Dev/testing: process only the first N seed records |
//!
//! Logging: `RUST_LOG` only (default `filmfest=debug`) — no project-specific variable.

use std::path::PathBuf;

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

        Ok(Self {
            tmdb_api_key,
            port,
            host,
            data_dir,
            max_seed_records,
        })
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
}
