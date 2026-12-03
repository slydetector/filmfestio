//! CLI: `filmfestio [serve]`. `serve` is the default when no subcommand is given.

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "filmfestio",
    version,
    about = "Film Festival catalog add-on for AIOStreams"
)]
pub struct Args {
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Subcommand)]
pub enum Command {
    /// Run the HTTP daemon (manifest + healthz)
    Serve {
        /// Bind port (overrides FILMFESTIO_PORT)
        #[arg(long)]
        port: Option<u16>,

        /// Bind host (overrides FILMFESTIO_HOST)
        #[arg(long)]
        host: Option<String>,
    },
}

impl Args {
    pub fn command(&self) -> &Command {
        self.command.as_ref().unwrap_or(&Command::Serve {
            port: None,
            host: None,
        })
    }
}
