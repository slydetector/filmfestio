mod cli;

use std::sync::Arc;

use std::time::Duration;

use clap::Parser;
use filmfestio::{config, log, ratelimit, seed, shutdown, state, store, tmdb, web};

#[tokio::main]
async fn main() {
    let args = cli::Args::parse();

    let (port_override, host_override) = match args.command() {
        cli::Command::Serve { port, host } => (*port, host.clone()),
    };

    let mut cfg = match config::Config::from_env() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("filmfestio: {e}");
            std::process::exit(2);
        }
    };
    if let Some(p) = port_override {
        cfg.port = p;
    }
    if let Some(h) = host_override {
        cfg.host = h;
    }

    let ring = log::init();
    tracing::debug!(
        ?cfg.port,
        ?cfg.host,
        ?cfg.max_seed_records,
        "config resolved (env vars; CLI flags override)"
    );

    // lock + pool + migrations + schema gate + writer.
    let store = match store::Store::init(&cfg, cfg.max_seed_records).await {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(%e, "store init failed");
            // Lock contention has its own code so ops can distinguish it.
            if matches!(e, store::StoreError::Lock { .. }) {
                std::process::exit(3);
            }
            std::process::exit(1);
        }
    };
    tracing::info!(
        data_dir = %cfg.data_dir.display(),
        pid = std::process::id(),
        "store ready"
    );

    // state machine + TMDB client + crawl config; auto-seed/auto-crawl on
    // first startup (seed_date IS NULL, then empty corpus).
    let limiter = Arc::new(ratelimit::RateLimiter::new(
        cfg.tmdb_rps_limit as u32,
        // Burst ≈ 1s of the sustained rate — NOT the worker count, so raising
        // workers for throughput doesn't grow the 429 spike on a cold start.
        cfg.tmdb_rps_limit as usize,
    ));
    let tmdb = Arc::new(tmdb::TmdbClient::new(&cfg.tmdb_api_key, limiter));
    let crawl = state::CrawlConfig {
        rps: cfg.tmdb_rps_limit as u32,
        workers: cfg.tmdb_workers,
        retries: cfg.tmdb_retries,
        progress_interval: Duration::from_secs(cfg.tmdb_progress_interval_secs),
        crawl_limit: cfg.tmdb_crawl_limit,
        cache_url: cfg.tmdb_cache_url.clone(),
    };
    let daemon = state::Daemon::new(
        Arc::new(store),
        seed::SEED_BASE_URL.to_string(),
        tmdb,
        crawl,
        cfg.cdc_delay,
    );
    let state = web::AppState::new(daemon.clone(), ring, Arc::new(cfg));
    let daemon = state.daemon.clone();
    // Track the startup task (runs the auto-seed, then spawns the auto-crawl) so
    // shutdown can join it before closing the store — a SIGINT during the seed
    // must not close the store out from under a still-streaming seed.
    // The daily CDC scheduler (always on): a long-lived sleep loop, so it's
    // aborted (not joined) on shutdown. Spawned before `startup()` (which moves
    // the last `daemon` Arc into the startup task).
    let cdc_scheduler = Some(daemon.clone().spawn_scheduler());
    let startup = tokio::spawn(daemon.startup());

    let serve = web::run(state.clone());
    tokio::select! {
        r = serve => {
            if let Err(e) = r {
                tracing::error!(%e, "server exited");
                std::process::exit(1);
            }
        }
        _ = shutdown::wait_for_signal() => {
            // Cancel, then join the startup (seed) and crawl tasks so their
            // post-run work (record the run row, persist the mode) finishes while
            // the pool is still open; only then close the store within the budget.
            state.daemon.cancel_crawl();
            if let Some(h) = cdc_scheduler {
                h.abort();
            }
            let _ = startup.await;
            if let Some(h) = state.daemon.take_crawl_task() {
                let _ = h.await;
            }
            let clean = shutdown::close_within(state.daemon.store()).await;
            std::process::exit(if clean { 0 } else { 130 });
        }
    }
}
