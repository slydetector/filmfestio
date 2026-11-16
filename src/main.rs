mod cli;
mod config;
mod log;
mod server;
mod store;

use std::sync::Arc;

use clap::Parser;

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
    tracing::debug!(?cfg.port, ?cfg.host, "config resolved (env vars; CLI flags override)");

    let store = match store::Store::open(&cfg.data_dir) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(%e, "failed to open database");
            std::process::exit(1);
        }
    };
    match store.migrate() {
        Ok(v) => tracing::info!(version = v, "database ready"),
        Err(e) => {
            tracing::error!(%e, "migrations failed");
            std::process::exit(1);
        }
    }

    let state = server::AppState {
        store: Arc::new(store),
        ring,
        started: std::time::Instant::now(),
        cfg: Arc::new(cfg),
    };

    if let Err(e) = server::run(state).await {
        tracing::error!(%e, "server exited");
        std::process::exit(1);
    }
}
