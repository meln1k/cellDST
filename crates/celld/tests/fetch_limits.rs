// The test starts the built binary on a generated Worker and talks to it,
// and to a local upstream, over plain sockets, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! An outbound `fetch()` is bounded by silence, not by how long it streams.
//! A host that never answers fails once the headers limit is up
//! (`CELLD_FETCH_TIMEOUT_S`), a body that stops sending fails once the idle
//! limit is up (`CELLD_FETCH_IDLE_TIMEOUT_S`), and only the total limit
//! (`CELLD_FETCH_TOTAL_TIMEOUT_S`) ends a body that keeps sending. Before,
//! one deadline bounded the whole exchange, and at 120 s it cut a reasoning
//! model's answer mid-stream.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test fetch_limits
//! ```

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

mod servers;

const WORKER: &str = r#"
export default {
  async fetch(request) {
    const target = new URL(request.url).searchParams.get("to");
    try {
      const response = await fetch(target);
      const text = await response.text();
      return new Response(`ok ${text.length}`);
    } catch (error) {
      return new Response(`error ${error.message}`);
    }
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "fetch-limits",
  "main": "index.js",
  "compatibility_date": "2026-01-01"
}"#;

/// One chunk of a chunked body.
fn chunk(stream: &mut TcpStream, bytes: &[u8]) -> std::io::Result<()> {
    write!(stream, "{:x}\r\n", bytes.len())?;
    stream.write_all(bytes)?;
    stream.write_all(b"\r\n")?;
    stream.flush()
}

/// Serve one request: `/silent` never answers, `/stall` sends its head and a
/// chunk and then nothing, `/trickle` sends a 10-byte chunk every second for
/// six seconds.
fn serve(mut stream: TcpStream) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let path = line.split(' ').nth(1).unwrap_or("").to_string();
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 || header == "\r\n" {
            break;
        }
    }
    if path == "/silent" {
        std::thread::sleep(Duration::from_secs(60));
        return Ok(());
    }
    stream.write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n")?;
    chunk(&mut stream, b"0123456789")?;
    if path == "/stall" {
        std::thread::sleep(Duration::from_secs(60));
        return Ok(());
    }
    for _ in 1..6 {
        std::thread::sleep(Duration::from_secs(1));
        chunk(&mut stream, b"0123456789")?;
    }
    stream.write_all(b"0\r\n\r\n")?;
    stream.flush()
}

fn upstream() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the upstream binds");
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let _ = serve(stream);
            });
        }
    });
    port
}

/// Fetch `path` of the upstream through the Worker; the Worker's answer and
/// how long it took.
fn through(port: u16, upstream: u16, path: &str) -> (String, Duration) {
    let started = Instant::now();
    let target = format!("http://127.0.0.1:{upstream}{path}");
    let (status, body) = servers::get(port, &format!("/?to={target}")).expect("the Worker answers");
    assert_eq!(status, 200, "{body}");
    (body, started.elapsed())
}

fn project() -> tempfile::TempDir {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    project
}

#[test]
fn a_fetch_is_bounded_by_silence_not_by_how_long_it_streams() {
    let project = project();
    let upstream = upstream();
    let limits = [
        ("CELLD_FETCH_TIMEOUT_S", "2"),
        ("CELLD_FETCH_IDLE_TIMEOUT_S", "2"),
        ("CELLD_FETCH_TOTAL_TIMEOUT_S", "30"),
    ];
    let (_server, port) = servers::dev(project.path(), &limits);

    // A body that keeps sending outlasts the headers and idle limits.
    let (body, took) = through(port, upstream, "/trickle");
    assert_eq!(body, "ok 60", "a live stream was cut");
    assert!(took > Duration::from_secs(4), "{took:?}");

    let (body, took) = through(port, upstream, "/silent");
    assert!(body.contains("no response within 2 s"), "{body}");
    assert!(took < Duration::from_secs(20), "{took:?}");

    let (body, took) = through(port, upstream, "/stall");
    assert!(body.contains("nothing arrived for 2 s"), "{body}");
    assert!(took < Duration::from_secs(20), "{took:?}");

    // The total limit ends even a body that keeps sending.
    let total = [
        ("CELLD_FETCH_TIMEOUT_S", "10"),
        ("CELLD_FETCH_IDLE_TIMEOUT_S", "10"),
        ("CELLD_FETCH_TOTAL_TIMEOUT_S", "3"),
    ];
    let capped = self::project();
    let (_capped, port) = servers::dev(capped.path(), &total);
    let (body, _) = through(port, upstream, "/trickle");
    assert!(body.contains("outlasted 3 s"), "{body}");
}
