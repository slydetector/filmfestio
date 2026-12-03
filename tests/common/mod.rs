//! Shared integration-test helpers: a local stub HTTP server (per-path
//! response sequences, mid-stream truncation) and gzip helpers. No
//! network in cargo test.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;

/// Seed the corpus directly via writer jobs (streaming load + diff),
/// with no HTTP. Gives the store the same state a real seed run produces
/// (app_state seed columns + tmdb_seed_ids + a tmdb_runs row). Used by
/// the web API tests to pre-seed.
#[allow(dead_code)]
pub async fn seed_rows(store: &filmfestio::store::Store, date: jiff::civil::Date, rows: &[i64]) {
    use filmfestio::store::writer::{SeedRow, WriteJob};
    let seed_date = date.strftime("%Y-%m-%d").to_string();
    let seed_file = date.strftime("movie_ids_%m_%d_%Y.json.gz").to_string();
    let started = jiff::Timestamp::now();

    let seeded: Vec<SeedRow> = rows
        .iter()
        .map(|id| SeedRow {
            id: *id,
            original_title: format!("T{id}"),
            popularity: *id as f64 * 0.5,
        })
        .collect();

    // Streaming load: one batch, then end-of-stream.
    let (btx, brx) = tokio::sync::mpsc::channel::<Vec<SeedRow>>(4);
    let (ltx, lrx) = tokio::sync::oneshot::channel();
    store
        .writer_tx()
        .send(WriteJob::LoadSeedStream {
            batches: brx,
            max: None,
            reply: ltx,
        })
        .await
        .unwrap();
    for chunk in seeded.chunks(5_000) {
        btx.send(chunk.to_vec()).await.unwrap();
    }
    drop(btx);
    let row_count = lrx.await.unwrap().unwrap();

    // Apply the diff (app_state + tmdb_runs row).
    let detail = format!(
        "{{\"status\":\"ok\",\"tried_dates\":[{{\"date\":\"{seed_date}\",\"status\":\"200\"}}],\"attempts\":1,\"malformed\":0,\"samples\":[]}}"
    );
    let (atx, arx) = tokio::sync::oneshot::channel();
    store
        .writer_tx()
        .send(WriteJob::ApplySeedDiff {
            seed_date,
            seed_file,
            row_count,
            run_started: started,
            detail,
            reply: atx,
        })
        .await
        .unwrap();
    arx.await.unwrap().unwrap();
}

#[allow(dead_code)]
pub fn gz_bytes(data: &[u8]) -> Vec<u8> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write as _;
    let mut e = GzEncoder::new(Vec::new(), Compression::fast());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

#[derive(Clone)]
pub struct Resp {
    pub status: u16,
    pub body: Vec<u8>,
    /// Write only the first half of `body` but keep the full
    /// Content-Length → client sees a truncated stream.
    pub truncate: bool,
    /// Extra response headers, emitted verbatim (e.g. `Retry-After`).
    pub headers: Vec<(String, String)>,
}

pub fn resp(status: u16, body: &[u8]) -> Resp {
    Resp {
        status,
        body: body.to_vec(),
        truncate: false,
        headers: vec![],
    }
}

#[allow(dead_code)]
pub fn resp_headers(status: u16, body: &[u8], headers: Vec<(String, String)>) -> Resp {
    Resp {
        status,
        body: body.to_vec(),
        truncate: false,
        headers,
    }
}

#[allow(dead_code)]
pub fn truncated(status: u16, body: &[u8]) -> Resp {
    Resp {
        status,
        body: body.to_vec(),
        truncate: true,
        headers: vec![],
    }
}

pub struct Stub {
    #[allow(dead_code)]
    pub addr: SocketAddr,
    routes: std::sync::Arc<tokio::sync::Mutex<HashMap<String, VecDeque<Resp>>>>,
}

impl Stub {
    pub async fn spawn() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes: std::sync::Arc<tokio::sync::Mutex<HashMap<String, VecDeque<Resp>>>> =
            std::sync::Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let routes_cl = routes.clone();
        tokio::spawn(async move {
            loop {
                let (sock, _) = match listener.accept().await {
                    Ok(x) => x,
                    Err(_) => break,
                };
                let routes = routes_cl.clone();
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut io = sock;
                    let mut buf = [0u8; 1024];
                    // Read until end of request headers.
                    let mut req = Vec::new();
                    loop {
                        let n = io.read(&mut buf).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        req.extend_from_slice(&buf[..n]);
                        if req.windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                        if req.len() > 64 * 1024 {
                            break;
                        }
                    }
                    let line = std::str::from_utf8(&req)
                        .unwrap()
                        .lines()
                        .next()
                        .unwrap_or("");
                    let path = line.split_whitespace().nth(1).unwrap_or("/").to_string();
                    let (status, body, truncate, headers) = {
                        let mut routes = routes.lock().await;
                        if let Some(q) = routes.get_mut(&path) {
                            if let Some(r) = q.pop_front() {
                                (r.status, r.body, r.truncate, r.headers)
                            } else {
                                (404, b"gone".to_vec(), false, vec![])
                            }
                        } else {
                            (404, b"gone".to_vec(), false, vec![])
                        }
                    };
                    let write_len = if truncate { body.len() / 2 } else { body.len() };
                    let extra: String = headers
                        .iter()
                        .map(|(k, v)| format!("{k}: {v}\r\n"))
                        .collect();
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = io.write_all(resp.as_bytes()).await;
                    let _ = io.write_all(&body[..write_len]).await;
                    let _ = io.shutdown().await;
                });
            }
        });
        Self { addr, routes }
    }

    pub async fn set(&self, path: &str, resps: Vec<Resp>) {
        self.routes
            .lock()
            .await
            .insert(path.to_string(), resps.into());
    }

    /// Mimics the production bucket root (trailing slash + /p/exports).
    /// Only the seed tests call it, so it is dead in other test binaries.
    #[allow(dead_code)]
    pub fn base(&self) -> String {
        format!("http://{}/p/exports/", self.addr)
    }
}
