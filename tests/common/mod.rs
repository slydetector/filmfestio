//! Shared integration-test helpers: a local stub HTTP server (per-path
//! response sequences, mid-stream truncation) and gzip helpers. No
//! network in cargo test.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;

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
}

pub fn resp(status: u16, body: &[u8]) -> Resp {
    Resp {
        status,
        body: body.to_vec(),
        truncate: false,
    }
}

#[allow(dead_code)]
pub fn truncated(status: u16, body: &[u8]) -> Resp {
    Resp {
        status,
        body: body.to_vec(),
        truncate: true,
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
                    let (status, body, truncate) = {
                        let mut routes = routes.lock().await;
                        if let Some(q) = routes.get_mut(&path) {
                            if let Some(r) = q.pop_front() {
                                (r.status, r.body, r.truncate)
                            } else {
                                (404, b"gone".to_vec(), false)
                            }
                        } else {
                            (404, b"gone".to_vec(), false)
                        }
                    };
                    let write_len = if truncate { body.len() / 2 } else { body.len() };
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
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
    pub fn base(&self) -> String {
        format!("http://{}/p/exports/", self.addr)
    }
}
