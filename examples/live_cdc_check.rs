//! One-off live check against the real TMDB API (not run in `cargo test`).
//! Usage: `source filmfestio.env && cargo run --example live_cdc_check -- <YYYY-MM-DD>`
//!
//! Verifies `changed_ids_for_day` against the real API: a normal day returns
//! `truncated=false`; a day over TMDB's page cap returns `truncated=true` with
//! the 100k items it got (the data-loss path).

use filmfestio::tmdb::{self, TmdbClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("TMDB_API_KEY")?;
    let day = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "2026-12-20".to_string());

    let c = TmdbClient::with_base(tmdb::API_BASE, &api_key);
    println!("GET /movie/changes?start_date={day}&end_date={day} (real TMDB)…");
    let t0 = std::time::Instant::now();
    let r = c.changed_ids_for_day(&day).await?;
    let elapsed = t0.elapsed();

    println!("elapsed:        {elapsed:?}");
    println!("ids fetched:    {}", r.ids.len());
    println!("pages fetched:  {}", r.pages);
    println!("total_pages:    {}", r.total_pages);
    println!("total_results:  {}", r.total_results);
    println!("truncated:      {}", r.truncated);
    if r.truncated {
        let items_fetched = r.pages * 100;
        println!(
            "est. lost:      {}",
            r.total_results.saturating_sub(items_fetched)
        );
    }
    Ok(())
}
