//! Seed acquisition + ingest, as one streaming pipeline.
//!
//! `acquire` resolves the first available date to a live HTTP response;
//! `stream` pipes that body through gzip → line framing → parse →
//! 5 000-row batches straight into the writer's streaming load. No
//! on-disk seed file, no full-file materialization.

pub mod acquire;
pub mod dates;
pub mod stream;

/// Base URL of the TMDB daily seed export bucket (researched
/// docs/03_data_sources.md §"Exports"; https verified 2026-11-16).
pub const SEED_BASE_URL: &str = "https://files.tmdb.org/p/exports/";
