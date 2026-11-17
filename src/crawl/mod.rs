//! Crawl: the M2 fetch pipeline — the planner decides which ids to fetch and
//! in what order; the pool runs the workers and per-request lifecycle;
//! orchestration wires it into the daemon.

pub mod planner;
pub mod pool;
