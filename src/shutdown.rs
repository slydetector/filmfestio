//! Clean shutdown: SIGTERM/SIGINT → `Store::close()` bounded by the budget.
//! Exit 0 on clean close, 130 on timeout (hard exit). `Store::close()` logs
//! each activity (sender close → writer drain → checkpoint → pool close) with
//! its own elapsed time; this wrapper logs the overall outcome + total.

use std::time::Duration;

use crate::store::Store;

/// How long to give `Store::close()` before a hard exit. Must comfortably exceed
/// the worst in-flight TMDB request (30 s timeout) plus the bounded writer-queue
/// drain + checkpoint — the crawl is cancelled first, so this is an upper bound,
/// not the expected close time.
pub const SHUTDOWN_BUDGET: Duration = Duration::from_secs(60);

/// Resolve on the first SIGTERM or SIGINT.
pub async fn wait_for_signal() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => tracing::info!("SIGINT received"),
        _ = term.recv() => tracing::info!("SIGTERM received"),
    }
}

/// Run `close` within the budget. `true` = clean.
pub async fn close_within(store: &Store) -> bool {
    let t0 = std::time::Instant::now();
    match tokio::time::timeout(SHUTDOWN_BUDGET, store.close()).await {
        Ok(Ok(())) => {
            tracing::info!(elapsed_ms = t0.elapsed().as_millis(), "shutdown: clean");
            true
        }
        Ok(Err(e)) => {
            tracing::error!(elapsed_ms = t0.elapsed().as_millis(), %e, "shutdown: close failed");
            false
        }
        Err(_) => {
            tracing::error!(
                elapsed_ms = t0.elapsed().as_millis(),
                budget = ?SHUTDOWN_BUDGET,
                "shutdown: timed out; hard exit"
            );
            false
        }
    }
}
