//! Crawl: the M2 fetch pipeline. I3 = planner (which ids, in what order),
//! I5 = pool (workers + per-request lifecycle), I6 = orchestration.

pub mod planner;
