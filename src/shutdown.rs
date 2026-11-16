//! Clean shutdown: SIGTERM/SIGINT → `Store::close()` bounded by 5 s.
//! Exit 0 on clean close, 130 on timeout (hard exit).

use std::time::Duration;

use crate::store::Store;

pub const SHUTDOWN_BUDGET: Duration = Duration::from_secs(5);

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
    match tokio::time::timeout(SHUTDOWN_BUDGET, store.close()).await {
        Ok(Ok(())) => true,
        Ok(Err(e)) => {
            tracing::error!(%e, "close failed");
            false
        }
        Err(_) => {
            tracing::error!(budget = ?SHUTDOWN_BUDGET, "close timed out; hard exit");
            false
        }
    }
}
