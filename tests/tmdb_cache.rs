//! TMDB response cache: the `MovieCache` contract (get/put/delete roundtrip,
//! absent → None), and the `CachingSource` decorator — `readwrite` (a hit
//! serves the stored body with **no API call**; a miss fetches + stores) and
//! `refresh` (always fetch — bypass the read — overwrite on 200, `DEL` on
//! 404). No real Valkey needed (an in-memory backend stands in for the trait).

mod common;

use common::{Stub, resp};
use filmfestio::cache::{
    CacheError, CacheMode, CachingSource, MovieCache, zlib_compress, zlib_decompress,
};
use filmfestio::tmdb::{TmdbClient, TmdbError, TmdbSource};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The real 2026-11-15 response for Minotaur (848700).
const FIXTURE: &str = include_str!("fixtures/minotaur_848700.json");

fn path_for(id: i64) -> String {
    format!("/movie/{id}?language=en-US&append_to_response=release_dates&api_key=k")
}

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
    async fn delete(&self, id: i64) -> Result<(), CacheError> {
        self.map.lock().unwrap().remove(&id);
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
async fn cache_get_put_delete_roundtrip() {
    let cache = InMemoryCache::default();
    assert!(cache.get(1).await.unwrap().is_none());
    cache.put(1, "{\"a\":1}").await.unwrap();
    assert_eq!(
        zlib_decompress(&cache.get(1).await.unwrap().unwrap()).unwrap(),
        "{\"a\":1}"
    );
    cache.delete(1).await.unwrap();
    assert!(
        cache.get(1).await.unwrap().is_none(),
        "delete removes the entry"
    );
    cache.delete(1).await.unwrap(); // deleting an absent key is a no-op
}

#[tokio::test]
async fn readwrite_mode_hit_serves_cached_without_api() {
    let cache = Arc::new(InMemoryCache::default());
    cache.put(848700, FIXTURE).await.unwrap();
    let client = Arc::new(closed_port_client().await);
    let src = CachingSource::new(client, Some(cache), CacheMode::ReadWrite);
    let p = src.movie(848700).await.unwrap();
    assert_eq!(p.movie.title.as_deref(), Some("Minotaur"));
}

#[tokio::test]
async fn readwrite_mode_miss_fetches_and_stores() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    stub.set(&path_for(848700), vec![resp(200, FIXTURE.as_bytes())])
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
async fn readwrite_mode_hit_serves_cached_no_second_call() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    // ONE 200, then the route is exhausted (→ 404 "gone"). A successful 2nd
    // call proves it was served from the cache, not a second API request.
    stub.set(&path_for(848700), vec![resp(200, FIXTURE.as_bytes())])
        .await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    let cache = Arc::new(InMemoryCache::default());
    let src = CachingSource::new(client, Some(cache.clone()), CacheMode::ReadWrite);
    let _ = src.movie(848700).await.unwrap(); // miss → fetch (pops the 200)
    let p2 = src.movie(848700).await.unwrap(); // hit → from cache
    assert_eq!(p2.movie.title.as_deref(), Some("Minotaur"));
}

/// "Off" is not a mode: with `cache: None`, a policy makes plain API calls.
#[tokio::test]
async fn readwrite_without_cache_is_plain_api() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    stub.set(&path_for(848700), vec![resp(200, FIXTURE.as_bytes())])
        .await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    let src = CachingSource::new(client, None::<Arc<InMemoryCache>>, CacheMode::ReadWrite);
    let p = src.movie(848700).await.unwrap();
    assert_eq!(p.movie.title.as_deref(), Some("Minotaur"));
}

/// `refresh` bypasses the read: a stale cached entry is NOT served — the id is
/// re-fetched, and the fresh 200 body **overwrites** the stale entry.
#[tokio::test]
async fn refresh_mode_bypasses_read_and_overwrites_on_200() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    stub.set(&path_for(848700), vec![resp(200, FIXTURE.as_bytes())])
        .await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    let cache = Arc::new(InMemoryCache::default());
    // A stale entry (no `title`) would be served by a read-serve mode; refresh
    // must ignore it and fetch.
    cache
        .put(848700, r#"{"id":848700,"stale":true}"#)
        .await
        .unwrap();
    let src = CachingSource::new(client, Some(cache.clone()), CacheMode::Refresh);
    let p = src.movie(848700).await.unwrap();
    assert_eq!(
        p.movie.title.as_deref(),
        Some("Minotaur"),
        "fetched, not the stale entry"
    );
    // The fresh body overwrote the stale one.
    let stored = cache.get(848700).await.unwrap().unwrap();
    assert_eq!(zlib_decompress(&stored).unwrap(), FIXTURE);
}

/// `refresh` on a 404 `DEL`s the entry (self-heal a removed movie) and
/// propagates `NotFound` so the pool deletes the DB row.
#[tokio::test]
async fn refresh_mode_deletes_entry_on_404() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    stub.set(&path_for(999), vec![resp(404, b"{}")]).await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    let cache = Arc::new(InMemoryCache::default());
    cache.put(999, FIXTURE).await.unwrap();
    let src = CachingSource::new(client, Some(cache.clone()), CacheMode::Refresh);
    assert!(matches!(
        src.movie(999).await,
        Err(TmdbError::NotFound { id: 999, .. })
    ));
    assert!(
        cache.get(999).await.unwrap().is_none(),
        "404 removed the entry"
    );
}

/// `refresh` with `cache: None` (off) is a plain API call (no cache ops).
#[tokio::test]
async fn refresh_without_cache_is_plain_api() {
    let stub = Stub::spawn().await;
    let base = format!("http://{}", stub.addr);
    stub.set(&path_for(848700), vec![resp(200, FIXTURE.as_bytes())])
        .await;
    let client = Arc::new(TmdbClient::with_base(&base, "k"));
    let src = CachingSource::new(client, None::<Arc<InMemoryCache>>, CacheMode::Refresh);
    let p = src.movie(848700).await.unwrap();
    assert_eq!(p.movie.title.as_deref(), Some("Minotaur"));
}
