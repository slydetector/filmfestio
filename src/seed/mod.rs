//! Seed acquisition: date planning, download (date fallback + retries),
//! and NDJSON parsing. Pure input stage — no DB writes (I4 ingests).

pub mod dates;
pub mod download;
pub mod ingest;
pub mod parse;

/// Base URL of the TMDB daily seed export bucket (researched
/// docs/03_data_sources.md §"Exports"; https verified 2026-11-16).
pub const SEED_BASE_URL: &str = "https://files.tmdb.org/p/exports/";

use download::{SeedAcquisitionError, SeedFile};
use jiff::civil::Date;
use parse::{ParseError, ParsedSeed};
use std::path::Path;
use thiserror::Error;

/// Everything I4 needs to ingest one seed.
pub struct AcquiredSeed {
    pub file: SeedFile,
    pub parsed: ParsedSeed,
}

#[derive(Debug, Error)]
pub enum SeedError {
    #[error("seed acquisition failed: {0}")]
    Acquisition(#[from] SeedAcquisitionError),
    #[error("seed parse failed: {0}")]
    Parse(#[from] ParseError),
}

/// Acquire the seed file for the first available date in the plan, then
/// parse it. `base` is the export-bucket root (production:
/// [`SEED_BASE_URL`]; tests: a local stub). `requested` is the requested
/// date (None = today, UTC).
pub async fn acquire(
    client: &reqwest::Client,
    data_dir: &Path,
    base: &str,
    requested: Option<Date>,
    today: Date,
    opts: &download::DownloadOpts,
) -> Result<AcquiredSeed, SeedError> {
    let plan = dates::plan_dates(requested, today);
    let file = download::download(client, data_dir, base, &plan, opts)
        .await
        .map_err(SeedError::Acquisition)?;
    let parsed = parse::parse_seed(&file.path).map_err(SeedError::Parse)?;
    Ok(AcquiredSeed { file, parsed })
}
