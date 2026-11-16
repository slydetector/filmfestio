mod cli;

use std::sync::Arc;
use std::time::Instant;

use clap::Parser;
use filmfest::{config, log, server, shutdown, store};

#[tokio::main]
async fn main() {
    let args = cli::Args::parse();

    let (port_override, host_override) = match args.command() {
        cli::Command::Serve { port, host } => (*port, host.clone()),
    };

    let mut cfg = match config::Config::from_env() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("filmfestd: {e}");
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

    // I2: lock + pool + migrations + schema gate + writer. I3/I4/I5 add
    // seed acquisition and the state machine around this.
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

    let state = server::AppState {
        store: Arc::new(store),
        ring,
        started: Instant::now(),
        cfg: Arc::new(cfg),
    };

    let serve = server::run(state.clone());
    tokio::select! {
        r = serve => {
            if let Err(e) = r {
                tracing::error!(%e, "server exited");
                std::process::exit(1);
            }
        }
        _ = shutdown::wait_for_signal() => {
            let clean = shutdown::close_within(&state.store).await;
            std::process::exit(if clean { 0 } else { 130 });
        }
    }
}
