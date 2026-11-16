//! Seed parsing: gzip → NDJSON → `SeedRow { id, popularity }`.
//! Streaming (no full-file materialization); malformed lines are counted
//! and sampled, never fatal.

use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use flate2::read::GzDecoder;
use serde::Deserialize;
use thiserror::Error;

use crate::store::writer::SeedRow;

/// How many malformed lines to keep as samples for reporting.
const SAMPLES: usize = 3;
/// Sample lines are truncated to this many chars (they land in
/// tmdb_runs.detail JSON and the UI).
const SAMPLE_MAX: usize = 200;

#[derive(Debug, Clone)]
pub struct ParsedSeed {
    pub rows: Vec<SeedRow>,
    pub total_lines: u64,
    pub malformed: u64,
    pub samples: Vec<String>,
}

#[derive(Debug, Error)]
pub enum ParseError {
    #[error("cannot read seed file {}: {source}", path.display())]
    Io {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("seed file {} is empty (0 lines) — not a valid seed", path.display())]
    Empty { path: std::path::PathBuf },
    #[error("seed file {} is not a valid gzip file at byte {offset}: {source}", path.display())]
    Gzip {
        path: std::path::PathBuf,
        offset: u64,
        #[source]
        source: std::io::Error,
    },
}

/// One raw NDJSON line. Only `id` + `popularity` survive —
/// `adult`/`original_title`/`video` are unused downstream (the main
/// export excludes adult titles by construction; project decision).
#[derive(Debug, Deserialize)]
struct Line {
    id: i64,
    popularity: f64,
}

/// Streaming parse of a gzipped NDJSON seed file.
pub fn parse_seed(path: &Path) -> Result<ParsedSeed, ParseError> {
    let file = std::fs::File::open(path).map_err(|source| ParseError::Io {
        path: path.to_path_buf(),
        source,
    })?;

    // Count raw (compressed) bytes read so gzip errors report an offset.
    let offset = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let counting = CountingReader::new(file, offset.clone());
    let mut decoder = GzDecoder::new(BufReader::new(counting));
    let mut line = Vec::new();
    let mut reader = BufReader::new(&mut decoder);
    let mut rows = Vec::new();
    let mut total_lines = 0u64;
    let mut malformed = 0u64;
    let mut samples: Vec<String> = Vec::new();

    loop {
        line.clear();
        let n = match reader.read_until(b'\n', &mut line) {
            Ok(n) => n,
            Err(e) => {
                let offset = offset.load(std::sync::atomic::Ordering::Relaxed);
                return Err(if is_gzip_eof(&e) {
                    ParseError::Gzip {
                        path: path.to_path_buf(),
                        offset,
                        source: e,
                    }
                } else {
                    ParseError::Io {
                        path: path.to_path_buf(),
                        source: e,
                    }
                });
            }
        };
        if n == 0 {
            break;
        }
        while line.last() == Some(&b'\n') || line.last() == Some(&b'\r') {
            line.pop();
        }
        if line.is_empty() {
            continue;
        }
        total_lines += 1;
        let trimmed = match std::str::from_utf8(&line) {
            Ok(s) => s,
            Err(_) => {
                malformed += 1;
                if samples.len() < SAMPLES {
                    samples.push(format!("<non-utf8 line, {} bytes>", line.len()));
                }
                continue;
            }
        };
        match serde_json::from_str::<Line>(trimmed) {
            Ok(l) => rows.push(SeedRow {
                id: l.id,
                popularity: l.popularity,
            }),
            Err(_) => {
                malformed += 1;
                if samples.len() < SAMPLES {
                    samples.push(trimmed[..trimmed.len().min(SAMPLE_MAX)].to_string());
                }
            }
        }
    }

    if total_lines == 0 {
        return Err(ParseError::Empty {
            path: path.to_path_buf(),
        });
    }
    Ok(ParsedSeed {
        rows,
        total_lines,
        malformed,
        samples,
    })
}

/// A gzip stream that ends mid-member (truncated file) surfaces as an
/// UnexpectedEof io error — map it to the dedicated Gzip variant.
fn is_gzip_eof(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::UnexpectedEof
        || e.to_string().contains("corrupt deflate stream")
        || e.to_string().to_lowercase().contains("unexpected eof")
}

/// Wraps a reader, counting bytes for error offsets. The offset lives in
/// an Arc so the caller can read it after the reader moves into the
/// decoder.
struct CountingReader<R> {
    inner: R,
    offset: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl<R: Read> CountingReader<R> {
    fn new(inner: R, offset: std::sync::Arc<std::sync::atomic::AtomicU64>) -> Self {
        Self { inner, offset }
    }
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.offset
            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write as _;

    fn gz(path: &Path, data: &[u8]) {
        let f = std::fs::File::create(path).unwrap();
        let mut e = GzEncoder::new(f, Compression::fast());
        e.write_all(data).unwrap();
        e.finish().unwrap();
    }

    #[test]
    fn parses_valid_lines() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s.json.gz");
        gz(
            &p,
            br#"{"adult":false,"id":1,"original_title":"A","popularity":1.5,"video":false}
{"id":2,"popularity":0.25}
"#,
        );
        let s = parse_seed(&p).unwrap();
        assert_eq!(s.total_lines, 2);
        assert_eq!(s.malformed, 0);
        assert_eq!(s.rows[0].id, 1);
        assert!((s.rows[0].popularity - 1.5).abs() < 1e-9);
        assert_eq!(s.rows[1].id, 2);
    }

    #[test]
    fn counts_and_samples_malformed_lines() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s.json.gz");
        gz(
            &p,
            br#"{"id":1,"popularity":1.0}
not json at all
{"popularity":2.0}
{"id":3}
{"id":4,"popularity":4.0}
{"id":5,"popularity":5.0}
"#,
        );
        let s = parse_seed(&p).unwrap();
        assert_eq!(s.total_lines, 6);
        assert_eq!(s.malformed, 3);
        assert_eq!(s.rows.len(), 3);
        assert_eq!(s.samples.len(), 3);
        assert!(s.samples[0].contains("not json"));
    }

    #[test]
    fn empty_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s.json.gz");
        gz(&p, b"");
        assert!(matches!(parse_seed(&p), Err(ParseError::Empty { .. })));
    }

    #[test]
    fn truncated_gzip_is_a_gzip_error_with_offset() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s.json.gz");
        // A valid gzip stream, cut off mid-body.
        gz(
            &p,
            br#"{"id":1,"popularity":1.0}
{"id":2,"popul"#,
        );
        // Re-gzipping the cut string yields a *valid* gzip of a truncated
        // line set — to get a *corrupt* gzip, cut the compressed bytes.
        let data = std::fs::read(&p).unwrap();
        std::fs::write(&p, &data[..data.len() / 2]).unwrap();
        match parse_seed(&p) {
            Err(ParseError::Gzip { offset, .. }) => {
                assert!(offset > 0, "offset should point into the file");
            }
            Err(other) => panic!("expected Gzip, got {other:?}"),
            Ok(s) => {
                // Some cut points happen to decode — accept only if the
                // tail line was malformed, not silently dropped.
                assert!(s.malformed > 0);
            }
        }
    }

    #[test]
    fn large_line_stream() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s.json.gz");
        let mut data = Vec::new();
        for i in 1..=20_000i64 {
            let _ = writeln!(data, "{{\"id\":{i},\"popularity\":{i}.5}}");
        }
        gz(&p, &data);
        let s = parse_seed(&p).unwrap();
        assert_eq!(s.rows.len(), 20_000);
        assert_eq!(s.total_lines, 20_000);
        assert_eq!(s.malformed, 0);
    }
}
