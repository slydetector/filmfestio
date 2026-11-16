//! I3.2 / I3.4: seed download against a local stub HTTP server — no
//! network. The stub serves per-path response sequences (so
//! 500,500,200 on one date works) and can truncate a body mid-stream.

use std::collections::VecDeque;
use std::net::SocketAddr;

use filmfest::seed::download::{DateOutcome, DownloadOpts, SeedFile, download};
use jiff::civil::Date;

fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

fn path_for(date: &Date) -> String {
    date.strftime("/p/exports/movie_ids_%m_%d_%Y.json.gz")
        .to_string()
}

#[derive(Clone)]
struct Resp {
    status: u16,
    body: Vec<u8>,
    /// Write only the first half of `body` but keep the full
    /// Content-Length → client sees a truncated stream.
    truncate: bool,
}

struct Stub {
    addr: SocketAddr,
    routes: std::sync::Arc<tokio::sync::Mutex<std::collections::HashMap<String, VecDeque<Resp>>>>,
}

impl Stub {
    async fn spawn() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes: std::sync::Arc<
            tokio::sync::Mutex<std::collections::HashMap<String, VecDeque<Resp>>>,
        > = std::sync::Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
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

    async fn set(&self, path: &str, resps: Vec<Resp>) {
        self.routes
            .lock()
            .await
            .insert(path.to_string(), resps.into());
    }

    fn base(&self) -> String {
        format!("http://{}/p/exports/", self.addr)
    }
}

fn resp(status: u16, body: &[u8]) -> Resp {
    Resp {
        status,
        body: body.to_vec(),
        truncate: false,
    }
}

fn truncated(status: u16, body: &[u8]) -> Resp {
    Resp {
        status,
        body: body.to_vec(),
        truncate: true,
    }
}

#[tokio::test]
async fn date_fallback_403_then_200() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);
    stub.set(&path_for(&plan[0]), vec![resp(403, b"")]).await;
    stub.set(&path_for(&plan[1]), vec![resp(200, b"ok-seed")])
        .await;

    let f: SeedFile = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(f.date, plan[1], "must fall back to the prior day");
    assert_eq!(f.attempts, 1);
    assert_eq!(
        f.tried,
        vec![
            DateOutcome {
                date: plan[0],
                status: "403".into()
            },
            DateOutcome {
                date: plan[1],
                status: "200".into()
            },
        ]
    );
    assert_eq!(std::fs::read(&f.path).unwrap(), b"ok-seed");
}

#[tokio::test]
async fn retries_500_500_200_records_attempts() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);
    stub.set(
        &path_for(&plan[0]),
        vec![resp(500, b""), resp(500, b""), resp(200, b"seed-data")],
    )
    .await;

    let f = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(f.date, plan[0]);
    assert_eq!(f.attempts, 3, "two 500s then success");
    assert_eq!(f.tried.len(), 1);
    assert_eq!(f.tried[0].status, "200");
    assert_eq!(std::fs::read(&f.path).unwrap(), b"seed-data");
}

#[tokio::test]
async fn exhausts_all_dates() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan: Vec<_> = filmfest::seed::dates::plan_dates(None, today)[..5].to_vec();
    for date in &plan {
        stub.set(&path_for(date), vec![resp(404, b"")]).await;
    }

    let err = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.tried.len(), 5);
    assert!(err.to_string().contains("no seed file available"));
    for t in &err.tried {
        assert_eq!(t.status, "404");
    }
}

#[tokio::test]
async fn leftover_part_is_redownloaded() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);

    // Simulate a killed run: junk in the .part, no completed file.
    let seeds = dir.path().join("seeds");
    std::fs::create_dir_all(&seeds).unwrap();
    let part = seeds.join(format!(
        "movie_ids_{:02}_{:02}_{:04}.json.gz.part",
        plan[0].month(),
        plan[0].day(),
        plan[0].year()
    ));
    std::fs::write(&part, b"stale partial junk").unwrap();

    stub.set(&path_for(&plan[0]), vec![resp(200, b"fresh-complete-body")])
        .await;

    let f = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(std::fs::read(&f.path).unwrap(), b"fresh-complete-body");
    assert!(!part.exists(), "the .part must be renamed away");
}

#[tokio::test]
async fn truncated_stream_is_retried() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);
    // Attempt 1: truncated body (Content-Length says more is coming);
    // attempt 2: full body.
    stub.set(
        &path_for(&plan[0]),
        vec![truncated(200, b"0123456789"), resp(200, b"complete-body")],
    )
    .await;

    let f = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(f.attempts, 2);
    assert_eq!(std::fs::read(&f.path).unwrap(), b"complete-body");
}

#[tokio::test]
async fn completed_file_is_reused_without_download() {
    let stub = Stub::spawn().await;
    let dir = tempfile::tempdir().unwrap();
    let today = d(2026, 11, 15);
    let plan = filmfest::seed::dates::plan_dates(None, today);

    let seeds = dir.path().join("seeds");
    std::fs::create_dir_all(&seeds).unwrap();
    let name = format!(
        "movie_ids_{:02}_{:02}_{:04}.json.gz",
        plan[0].month(),
        plan[0].day(),
        plan[0].year()
    );
    std::fs::write(seeds.join(&name), b"previous-seed").unwrap();
    // Note: no stub route for this path — any request would 404.

    let f = download(
        &reqwest::Client::new(),
        dir.path(),
        &stub.base(),
        &plan,
        &DownloadOpts::immediate(),
    )
    .await
    .unwrap();

    assert_eq!(f.date, plan[0]);
    assert_eq!(f.attempts, 0);
    assert_eq!(
        f.tried,
        vec![DateOutcome {
            date: plan[0],
            status: "reused".into()
        }]
    );
    assert_eq!(f.bytes, b"previous-seed".len() as u64);
}
