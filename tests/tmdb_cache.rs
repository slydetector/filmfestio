//! TMDB response cache (I7): the `MovieCache` contract (get/put roundtrip,
//! absent → None), and the `CachingSource` decorator — a hit serves the stored
//! body with **no API call** (stub route exhausted / closed port proves it), a
//! miss in `auto` fetches + stores, a miss in `only` is `NotCached` (offline).
//! No real Valkey needed (an in-memory backend stands in for the trait).

mod common;

use common::{Stub, resp};
use filmfest::cache::{
    CacheError, CacheMode, CachingSource, MovieCache, zlib_compress, zlib_decompress,
};
use filmfest::tmdb::{TmdbClient, TmdbError, TmdbSource};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The real 2026-11-15 response for Minotaur (848700).
const FIXTURE: &str = include_str!("fixtures/minotaur_848700.json");
const MOVIE_PATH: &str = "/movie/848700?language=en-US&append_to_response=release_dates&api_key=k";

/// An in-memory `MovieCache` (id → zlib-compressed body) for the decorator
/// tests, so no real Valkey is needed.
#[derive(Default)]
struct InMemoryCache {
    map: Mutex<HashMap<i64, Vec<u8>>>,
}

impl MovieCache for InMemoryCache {
    async fn get(&self, id: i64) -> Result<Option<Vec<u8>>, CacheError> {
        Ok(self.map.lock().unwrap().get(&id).cloned())
    }
    async fn put(&self, id: i64, body: &str) -> Result<(), CacheError> {
        self.map.lock().unwrap().insert(id, zlib_compress(body)?);
        Ok(())
    }
}

/// A client whose base points at a closed port — any real API call is a
/// `Network` error, so a successful `movie()` proves no API call was made.
async fn closed_port_client() -> TmdbClient {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    TmdbClient::with_base(&format!("http://{addr}"), "k")
}

#[tokio::test]
async fn cache_get_put_roundtrip_and_absent_none() {
    let cache = InMemoryCache::default();
    assert!(cache.get(1).await.unwrap().is_none());
    cache.put(1, "{\"a\":1}").await.unwrap();
    let stored = cache.get(1).await.unwrap().unwrap();
    assert_eq!(zlib_decompress(&stored).unwrap(), "{\"a\":1}");
}

#[tokio::test]
async fn airgapped_mode_hit_serves_cached_without_api() {
    let cache = Arc::new(InMemoryCache::default());
    cache.put(848700, FIXTURE).await.unwrap();
    let client = Arc::new(closed_port_client().await);
    let src = CachingSource::new(client, Some(cache), CacheMode::Airgapped);
    let p = src.movie(848700).await.unwrap();
    assert_eq!(p.movie.title.as_deref(), Some("Minotaur"));
}

#[tokio::test]
async fn airgapped_mode_miss_is_not_cached_without_api() {
    let cache = Arc::new(InMemoryCache::default());
    let client = Arc::new(closed_port_client().await);
    let src = CachingSource::new(client, Some(cache), CacheMode::Airgapped);
    assert!(matches!(
        src.movie(999).await,
        Err(TmdbError::NotCached { id: 999 })
    ));
}

#[tokio::test]
async fn readwrite_mode_miss_fetches_and_stores() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    stub.set(MOVIE_PATH, vec![resp(200, FIXTURE.as_bytes())])
        .await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    let cache = Arc::new(InMemoryCache::default());
    let src = CachingSource::new(client, Some(cache.clone()), CacheMode::ReadWrite);
    let p = src.movie(848700).await.unwrap();
    assert_eq!(p.movie.title.as_deref(), Some("Minotaur"));
    // The miss populated the cache (a subsequent hit needs no API call).
    assert!(cache.get(848700).await.unwrap().is_some());
}

#[tokio::test]
async fn readonly_mode_miss_fetches_without_storing() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    stub.set(MOVIE_PATH, vec![resp(200, FIXTURE.as_bytes())])
        .await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    let cache = Arc::new(InMemoryCache::default());
    let src = CachingSource::new(client, Some(cache.clone()), CacheMode::ReadOnly);
    let p = src.movie(848700).await.unwrap();
    assert_eq!(p.movie.title.as_deref(), Some("Minotaur"));
    // `readonly`: a miss fetched from the API but did NOT store it.
    assert!(cache.get(848700).await.unwrap().is_none());
}

#[tokio::test]
async fn readwrite_mode_hit_serves_cached_no_second_call() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    // ONE 200, then the route is exhausted (→ 404 "gone"). A successful 2nd
    // call proves it was served from the cache, not a second API request.
    stub.set(MOVIE_PATH, vec![resp(200, FIXTURE.as_bytes())])
        .await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    let cache = Arc::new(InMemoryCache::default());
    let src = CachingSource::new(client, Some(cache.clone()), CacheMode::ReadWrite);
    let _ = src.movie(848700).await.unwrap(); // miss → fetch (pops the 200)
    let p2 = src.movie(848700).await.unwrap(); // hit → from cache
    assert_eq!(p2.movie.title.as_deref(), Some("Minotaur"));
}

#[tokio::test]
async fn off_mode_bypasses_the_cache_entirely() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    stub.set(MOVIE_PATH, vec![resp(200, FIXTURE.as_bytes())])
        .await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    // `off`: no cache attached; the live client is used directly.
    let src = CachingSource::new(client, None::<Arc<InMemoryCache>>, CacheMode::Off);
    let p = src.movie(848700).await.unwrap();
    assert_eq!(p.movie.title.as_deref(), Some("Minotaur"));
}
