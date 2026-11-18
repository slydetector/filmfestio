//! The Valkey (Redis-fork) backend for the TMDB response cache (I7). A
//! `ConnectionManager` (auto-reconnecting, cheap to clone) serves the pool's
//! workers; keys are `tmdb.movie.{id}`, values are zlib-compressed bodies.

use super::{CacheError, MovieCache, zlib_compress};

const KEY_PREFIX: &str = "tmdb.movie.";

pub struct ValkeyCache {
    conn: redis::aio::ConnectionManager,
}

fn key_for(id: i64) -> String {
    format!("{KEY_PREFIX}{id}")
}

impl ValkeyCache {
    /// Connect to Valkey at `url`, retrying for ~10 s (a sidecar may still be
    /// coming up). A bounded `PING` confirms it is serving.
    pub async fn connect(url: &str) -> Result<Self, CacheError> {
        let client = redis::Client::open(url).map_err(|e| CacheError::Io(e.to_string()))?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match Self::try_connect(&client).await {
                Ok(conn) => return Ok(Self { conn }),
                Err(e) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(CacheError::Io(format!("valkey unreachable at {url}: {e}")));
                    }
                    tracing::debug!(%e, "cache: valkey not ready, retrying");
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }
            }
        }
    }

    async fn try_connect(
        client: &redis::Client,
    ) -> Result<redis::aio::ConnectionManager, CacheError> {
        let mut conn = redis::aio::ConnectionManager::new(client.clone())
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        let _: String = redis::cmd("PING")
            .query_async(&mut conn)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        Ok(conn)
    }
}

impl MovieCache for ValkeyCache {
    async fn get(&self, id: i64) -> Result<Option<Vec<u8>>, CacheError> {
        let key = key_for(id);
        let mut conn = self.conn.clone();
        let v: Option<Vec<u8>> = redis::cmd("GET")
            .arg(&key)
            .query_async(&mut conn)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        Ok(v)
    }

    async fn put(&self, id: i64, body: &str) -> Result<(), CacheError> {
        let key = key_for(id);
        let compressed = zlib_compress(body)?;
        let mut conn = self.conn.clone();
        let _: () = redis::cmd("SET")
            .arg(&key)
            .arg(&compressed)
            .query_async(&mut conn)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        Ok(())
    }

    async fn delete(&self, id: i64) -> Result<(), CacheError> {
        let key = key_for(id);
        let mut conn = self.conn.clone();
        let _: () = redis::cmd("DEL")
            .arg(&key)
            .query_async(&mut conn)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        Ok(())
    }
}
