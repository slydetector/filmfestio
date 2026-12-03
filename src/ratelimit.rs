//! Shared token-bucket rate limiter — paces all crawl fetch workers to a
//! configured rate.
//!
//! The bucket — not the worker count — is the pacing mechanism. Every worker
//! `acquire()`s one token before a request; with the bucket shared across
//! workers via `Arc`, the aggregate is held to the configured rate no matter how
//! many workers run. 429 handling (honor `Retry-After`, fall back to backoff)
//! lives in the crawl pool; this module is pure pacing.
//!
//! Backed by [`governor`] (GCRA — a single-atomic compare-and-swap, no Mutex, no
//! background timer thread). The seed download (M1) is on a different host and
//! does not draw from this bucket.

use std::num::NonZeroU32;
use std::sync::Arc;

use governor::{DefaultDirectRateLimiter, Quota, RateLimiter as GovRateLimiter};

/// Production rate: 38 rps — a hair under TMDB's ~40 rps free-plan ceiling.
/// Overridden by `FILMFESTIO_TMDB_RPS_LIMIT` (config wiring).
pub const DEFAULT_RPS: u32 = 38;
/// Burst capacity: 50 — an initial burst of up to 50 requests before pacing
/// engages.
pub const DEFAULT_BURST: usize = 50;

/// A shared, async token-bucket limiter. `Arc`-held across all workers; each
/// `acquire()` consumes one token, awaiting only when the bucket is empty.
pub struct RateLimiter {
    inner: DefaultDirectRateLimiter,
    capacity: usize,
}

impl RateLimiter {
    /// A limiter refilling `rate` tokens/s with an initial burst of `capacity`.
    /// Both `rate` and `capacity` must be >= 1.
    pub fn new(rate: u32, capacity: usize) -> Self {
        assert!(rate >= 1, "rate must be >= 1, got {rate}");
        assert!(capacity >= 1, "capacity must be >= 1, got {capacity}");
        let quota = Quota::per_second(NonZeroU32::new(rate).expect("rate >= 1"))
            .allow_burst(NonZeroU32::new(capacity as u32).expect("capacity >= 1"));
        Self {
            inner: GovRateLimiter::direct(quota),
            capacity,
        }
    }

    /// Production defaults: 38 rps, burst 50.
    pub fn production() -> Self {
        Self::new(DEFAULT_RPS, DEFAULT_BURST)
    }

    /// A high-rate limiter that effectively never paces (tests + stubs). A
    /// real `RateLimiter` requires `rate >= 1`, so "unbounded" is a very high
    /// rate rather than zero.
    pub fn unbounded() -> Self {
        Self::new(1_000_000, 1_000_000)
    }

    /// Production defaults, `Arc`-ready for sharing across workers.
    pub fn production_shared() -> Arc<Self> {
        Arc::new(Self::production())
    }

    /// Consume one token, awaiting when the bucket is empty. Fast-path (no
    /// sleep) while tokens remain.
    pub async fn acquire(&self) {
        self.inner.until_ready().await;
    }

    /// The configured burst capacity (exposed for tests/inspection).
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

// The limiter must be shareable across tasks behind `Arc`.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<RateLimiter>();
};
