//! TMDB response cache: a persistent, O(1) store of raw TMDB movie-detail
//! responses, so a fully-warm corpus re-crawls with zero API calls at local
//! speed. The backend is abstract (`MovieCache`); the production backend is
//! Valkey (`valkey.rs`). The `CachingSource` decorator sits in front of the
//! live client and has two policies: **`readwrite`** (a hit re-parses the
//! stored body — no API call, no pacing; a miss fetches + stores) and
//! **`refresh`** (always fetch — a cached hit would be stale — overwrite on
//! 200, `DEL` on 404). "Off" is not a mode: it is `cache: None`, in which case
//! both policies degenerate to plain API calls.
//!
//! "Rate-limit the origin, not the cache": the live `TmdbClient` owns the rate
//! limiter and paces only real API calls, so a cache hit never touches it.

use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use thiserror::Error;

use crate::tmdb::{self, MoviePayload, TmdbClient, TmdbError, TmdbSource};

pub mod valkey;

/// How a run uses the response cache.
///
/// | Mode | Read | Write | Pacing |
/// |------|------|-------|--------|
/// | `readwrite` | serve from cache on a hit | TMDB on a miss + store (write-through) | hits free, misses paced |
/// | `refresh` | **no read** — always TMDB | overwrite on 200, `DEL` on 404 | every fetch paced |
///
/// `readwrite` is the **crawl** policy (serve-from-cache to save API calls).
/// `refresh` is the **CDC** policy: the id *changed*, so a cached hit would be
/// stale — always fetch, overwrite the entry on 200, and `DEL` it on 404
/// (self-heal a removed movie). "Off" is not a mode: it is `cache: None`, in
/// which case both policies are plain API calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CacheMode {
    #[default]
    ReadWrite,
    Refresh,
}

impl CacheMode {
    /// Parse a value: `readwrite` | `refresh` (case-insensitive).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "readwrite" => Some(Self::ReadWrite),
            "refresh" => Some(Self::Refresh),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadWrite => "readwrite",
            Self::Refresh => "refresh",
        }
    }
}

/// A persistent, O(1) store of raw TMDB movie-detail response bodies, keyed by
/// movie id. [`get`] returns the **compressed** body; [`put`] stores the raw
/// body (compressed before writing).
#[allow(async_fn_in_trait)]
pub trait MovieCache: Send + Sync {
    /// The stored (compressed) body for `id`, or `None` when absent.
    async fn get(&self, id: i64) -> Result<Option<Vec<u8>>, CacheError>;
    /// Store the raw (uncompressed) body for `id`.
    async fn put(&self, id: i64, body: &str) -> Result<(), CacheError>;
    /// Remove the entry for `id`. A delete of an absent key is a no-op.
    async fn delete(&self, id: i64) -> Result<(), CacheError>;
}

/// Failure talking to the cache backend.
#[derive(Debug, Error)]
pub enum CacheError {
    #[error("cache I/O: {0}")]
    Io(String),
    #[error("cache compression: {0}")]
    Zlib(String),
}

/// Per-window cache hit/miss tally, shared between the [`CachingSource`] (which
/// increments on every fetch) and the progress ticker (which reads-and-resets
/// each interval to report the window hit-rate). Mirrors the writer's
/// `BatchStats` pattern.
#[derive(Debug, Default)]
pub struct CacheStats {
    hits: AtomicU64,
    misses: AtomicU64,
}

impl CacheStats {
    pub fn new() -> Self {
        Self::default()
    }
    /// A fetch served from the cache (no API call).
    pub fn hit(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
    }
    /// A fetch that went to the origin (API), i.e. a cache miss / no cache.
    pub fn miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }
    /// Read-and-reset the window totals → the hit rate as a percentage, or
    /// `None` when no fetch landed in the window.
    pub fn take_hit_rate(&self) -> Option<f64> {
        let hits = self.hits.swap(0, Ordering::Relaxed);
        let misses = self.misses.swap(0, Ordering::Relaxed);
        let total = hits + misses;
        (total > 0).then_some(hits as f64 / total as f64 * 100.0)
    }
}

/// The caching decorator. `mode` selects `readwrite`/`refresh`; `cache` is
/// `None` when the cache is off (both policies then make plain API calls).
pub struct CachingSource<C: MovieCache> {
    inner: Arc<TmdbClient>,
    cache: Option<Arc<C>>,
    mode: CacheMode,
    stats: Arc<CacheStats>,
}

impl<C: MovieCache> CachingSource<C> {
    pub fn new(inner: Arc<TmdbClient>, cache: Option<Arc<C>>, mode: CacheMode) -> Self {
        Self {
            inner,
            cache,
            mode,
            stats: Arc::new(CacheStats::new()),
        }
    }
    /// Share a [`CacheStats`] handle so the progress ticker can report the
    /// window hit-rate (the crawl injects its handle here).
    pub fn with_stats(mut self, stats: Arc<CacheStats>) -> Self {
        self.stats = stats;
        self
    }
}

impl<C: MovieCache + Send + Sync + 'static> TmdbSource for CachingSource<C> {
    async fn movie(&self, id: i64) -> Result<MoviePayload, TmdbError> {
        match self.mode {
            CacheMode::ReadWrite => {
                // Best-effort read: on a backend error, fall through to the API.
                if let Some(cache) = &self.cache
                    && let Ok(Some(compressed)) = cache.get(id).await
                {
                    self.stats.hit();
                    return decompress_body(&compressed);
                }
                self.stats.miss();
                let body = self.inner.movie_body(id).await?; // paced; NotFound propagates
                if let Some(cache) = &self.cache {
                    let _ = cache.put(id, &body).await; // best-effort store
                }
                tmdb::parse_movie(&body)
            }
            CacheMode::Refresh => {
                // Bypass the read: the id changed, so a cached hit would be
                // stale — always fetch (paced).
                self.stats.miss();
                let body = match self.inner.movie_body(id).await {
                    Ok(b) => b,
                    // 404: the movie is gone → drop the stale entry (self-heal),
                    // then propagate so the pool deletes the DB row.
                    Err(TmdbError::NotFound { ex, .. }) => {
                        if let Some(cache) = &self.cache {
                            let _ = cache.delete(id).await;
                        }
                        return Err(TmdbError::NotFound { id, ex });
                    }
                    Err(e) => return Err(e),
                };
                if let Some(cache) = &self.cache {
                    let _ = cache.put(id, &body).await; // best-effort overwrite
                }
                tmdb::parse_movie(&body)
            }
        }
    }

    async fn validate_key(&self) -> Result<(), TmdbError> {
        self.inner.validate_key().await
    }
}

/// Decompress a stored body and re-parse it into a payload.
fn decompress_body(compressed: &[u8]) -> Result<MoviePayload, TmdbError> {
    let body = zlib_decompress(compressed).map_err(|e| TmdbError::Cache(e.to_string()))?;
    tmdb::parse_movie(&body)
}

/// zlib-compress a body (the storage format; Valkey stores opaque bytes).
pub fn zlib_compress(body: &str) -> Result<Vec<u8>, CacheError> {
    let mut enc = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(body.as_bytes())
        .map_err(|e| CacheError::Zlib(e.to_string()))?;
    enc.finish().map_err(|e| CacheError::Zlib(e.to_string()))
}

/// zlib-decompress a stored body.
pub fn zlib_decompress(data: &[u8]) -> Result<String, CacheError> {
    let mut dec = flate2::read::ZlibDecoder::new(data);
    let mut out = Vec::new();
    dec.read_to_end(&mut out)
        .map_err(|e| CacheError::Zlib(e.to_string()))?;
    String::from_utf8(out).map_err(|e| CacheError::Zlib(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_mode_parse() {
        assert_eq!(CacheMode::parse("readwrite"), Some(CacheMode::ReadWrite));
        assert_eq!(CacheMode::parse("refresh"), Some(CacheMode::Refresh));
        assert_eq!(CacheMode::parse("READWRITE"), Some(CacheMode::ReadWrite));
        assert_eq!(CacheMode::parse("off"), None);
        assert_eq!(CacheMode::parse("readonly"), None);
        assert_eq!(CacheMode::parse("airgapped"), None);
        assert_eq!(CacheMode::parse("nope"), None);
        assert_eq!(CacheMode::default(), CacheMode::ReadWrite);
    }

    #[test]
    fn zlib_roundtrip_and_shrinkage() {
        let body = "{\"title\":\"Minotaur\"}".repeat(50); // ~1.2 KB of repetition
        let compressed = zlib_compress(&body).unwrap();
        assert!(
            compressed.len() < body.len(),
            "compressed ({}) must be smaller than raw ({})",
            compressed.len(),
            body.len()
        );
        assert_eq!(zlib_decompress(&compressed).unwrap(), body);
    }
}
