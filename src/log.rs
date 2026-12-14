//! Human-readable tracing setup: pretty lines on stdout, plus a bounded ring
//! buffer that mirrors the same lines (surfaced later via `/api/log`).
//!
//! Logging is configured exclusively via `RUST_LOG` (default
//! `filmfestio=debug`: this crate at debug, other crates silent);
//! there is no project-specific log-level variable.

use std::collections::VecDeque;
use std::io::IsTerminal;
use std::sync::{Arc, Mutex, Once};

use tracing::Subscriber;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::{
    FmtContext,
    format::{Format, FormatEvent, Full, Writer},
    time::ChronoLocal,
};
use tracing_subscriber::prelude::*;
use tracing_subscriber::registry::{LookupSpan, Registry};
use tracing_subscriber::util::SubscriberInitExt;

pub const RING_SIZE: usize = 1000;

pub type Ring = Arc<Mutex<VecDeque<String>>>;

// Used by the log endpoint (`/api/log`); unused until then.
#[allow(dead_code)]
pub fn ring(ring: &Ring, n: usize) -> Vec<String> {
    let r = ring.lock().unwrap();
    let start = r.len().saturating_sub(n);
    r.iter().skip(start).cloned().collect()
}

struct Tee {
    ring: Ring,
    fmt: Format<Full, ChronoLocal>,
}

impl<S, N> FormatEvent<S, N> for Tee
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> tracing_subscriber::fmt::FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        writer: Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        // Render the line into a buffer so we can mirror it into the ring.
        // The default format appends a trailing newline; strip it so each
        // ring entry is a clean line (`/api/log` joins them with `\n` in the
        // UI — keeping the trailing `\n` here would double-space every line).
        let mut s = String::new();
        let sw = Writer::new(&mut s);
        self.fmt.format_event(ctx, sw, event)?;
        let s = s.trim_end_matches('\n');
        if !s.is_empty() {
            let mut r = self.ring.lock().unwrap();
            r.push_back(s.to_string());
            while r.len() > RING_SIZE {
                r.pop_front();
            }
        }

        // ...and to stdout. Rendering again (rather than reusing `s`) lets the
        // format apply ANSI colors to a terminal — a string buffer
        // reports `is_ansi() = false`, so `s` is always clean for the ring.
        self.fmt.format_event(ctx, writer, event)?;
        Ok(())
    }
}

pub fn init() -> Ring {
    static ONCE: Once = Once::new();
    let ring: Ring = Arc::new(Mutex::new(VecDeque::with_capacity(RING_SIZE)));
    let ring2 = ring.clone();
    ONCE.call_once(move || {
        let filter = EnvFilter::try_from_env("RUST_LOG")
            .unwrap_or_else(|_| EnvFilter::new("filmfestio=debug"));
        let ansi = std::io::stdout().is_terminal();
        let fmt = Format::default().with_timer(ChronoLocal::new("%Y-%m-%d %H:%M:%S.%3f".into()));
        let layer = tracing_subscriber::fmt::layer::<Registry>()
            .event_format(Tee { ring: ring2, fmt })
            .with_ansi(ansi);
        tracing_subscriber::registry()
            .with(layer)
            .with(filter)
            .init();
    });
    ring
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push(ring: &Ring, line: &str) {
        let mut q = ring.lock().unwrap();
        q.push_back(line.into());
        while q.len() > RING_SIZE {
            q.pop_front();
        }
    }

    #[test]
    fn ring_caps_at_1000() {
        let r: Ring = Arc::new(Mutex::new(VecDeque::new()));
        for i in 0..1500 {
            push(&r, &format!("line {i}"));
        }
        let q = r.lock().unwrap();
        assert_eq!(q.len(), RING_SIZE);
        assert_eq!(q.front().unwrap(), "line 500");
        assert_eq!(q.back().unwrap(), "line 1499");
    }

    #[test]
    fn ring_returns_last_n() {
        let r: Ring = Arc::new(Mutex::new(vec!["a".into(), "b".into(), "c".into()].into()));
        assert_eq!(ring(&r, 2), vec!["b", "c"]);
        assert_eq!(ring(&r, 10), vec!["a", "b", "c"]);
    }
}
