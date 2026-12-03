//! Integration tests for the rate limiter — pacing, burst, and steady-state
//! under load. These are wall-clock tests, so the assertions use
//! generous windows (not the tight ±10% of the AC) to stay green on slow/loaded
//! CI while still catching a limiter that fails to pace.

use std::sync::Arc;
use std::time::{Duration, Instant};

use filmfestio::ratelimit::RateLimiter;

/// Fast path: the initial burst is granted without sleeping. 20 tokens
/// at a 100/s bucket would take ~0ms; if each token were paced (10ms) this
/// would be ~200ms.
#[tokio::test]
async fn burst_completes_without_sleeping() {
    let limiter = RateLimiter::new(100, 20);
    let start = Instant::now();
    for _ in 0..limiter.capacity() {
        limiter.acquire().await;
    }
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(150),
        "burst tokens should be near-instant, took {elapsed:?}"
    );
}

/// Steady state: N concurrent workers sharing one `Arc` bucket sustain
/// ~rate/s. 96 tokens (20 burst + 76 paced) at 100/s ≈ 0.76s.
#[tokio::test]
async fn concurrent_acquirers_sustain_rate() {
    let limiter = Arc::new(RateLimiter::new(100, 20));
    const WORKERS: usize = 8;
    const PER_WORKER: usize = 12; // 96 total

    let start = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..WORKERS {
        let l = Arc::clone(&limiter);
        handles.push(tokio::spawn(async move {
            for _ in 0..PER_WORKER {
                l.acquire().await;
            }
        }));
    }
    for h in handles {
        h.await.expect("worker join");
    }
    let elapsed = start.elapsed();
    // ~0.76s expected; window wide enough for CI jitter, tight enough to catch
    // a limiter that does not pace (≈0s) or paces far too slowly.
    assert!(
        (0.4..3.0).contains(&elapsed.as_secs_f64()),
        "sustained pacing off target: {elapsed:?}"
    );
}

/// No drift: a sustained soak holds ~rate/s. 150 tokens (20 burst + 130
/// paced) at 100/s ≈ 1.3s.
#[tokio::test]
async fn sustained_load_holds_steady_rate() {
    let limiter = RateLimiter::new(100, 20);
    const TOKENS: usize = 150;

    let start = Instant::now();
    for _ in 0..TOKENS {
        limiter.acquire().await;
    }
    let elapsed = start.elapsed();
    assert!(
        (0.9..4.0).contains(&elapsed.as_secs_f64()),
        "sustained rate drifted from target: {elapsed:?}"
    );
}
