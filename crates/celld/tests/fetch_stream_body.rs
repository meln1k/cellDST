// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// The test starts the built binary on a generated project and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! An outbound `fetch()` sends a stream body as it is produced
//! (denoland/celld#324): a JavaScript `ReadableStream`, here a
//! `FixedLengthStream` that wraps another fetch's response body in multipart
//! framing, and that response body passed through as it is.
//!
//! The upstream's `/source` holds back its last chunk until `/sink` has
//! received a byte. A `fetch()` that reads the whole body before it sends
//! anything gets that chunk only after the hold times out, so the sink then
//! reports that nothing arrived before the source finished.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test fetch_stream_body
//! ```

use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

/// The source body: large enough to span many chunks on every hop.
const SOURCE_BYTES: usize = 4 << 20;
/// How long the source holds its last chunk for the sink's first byte.
const SOURCE_HOLD: Duration = Duration::from_secs(8);

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Default)]
struct Upstream {
    /// Body bytes the sink has read so far.
    sink_received: AtomicU64,
    /// Whether the sink had a byte when the source sent its last chunk.
    sink_before_source_done: AtomicBool,
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free local port")
        .port()
}

/// Read a request head; returns the request line and the lower-cased headers.
fn read_head(reader: &mut impl BufRead) -> Option<(String, Vec<(String, String)>)> {
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let request_line = line.trim_end().to_string();
    let mut headers = Vec::new();
    loop {
        line.clear();
        reader.read_line(&mut line).ok()?;
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':')?;
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_string()));
    }
    Some((request_line, headers))
}

fn serve_source(mut stream: TcpStream, upstream: &Upstream) {
    let chunk = vec![b'a'; 64 * 1024];
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\n\
         content-length: {SOURCE_BYTES}\r\nconnection: close\r\n\r\n"
    );
    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    for _ in 0..SOURCE_BYTES / chunk.len() - 1 {
        if stream.write_all(&chunk).is_err() {
            return;
        }
    }
    let deadline = Instant::now() + SOURCE_HOLD;
    while upstream.sink_received.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    upstream.sink_before_source_done.store(
        upstream.sink_received.load(Ordering::SeqCst) > 0,
        Ordering::SeqCst,
    );
    let _ = stream.write_all(&chunk);
}

/// Read `length` body bytes, counting each read as it arrives.
fn read_counted(reader: &mut impl Read, mut length: u64, upstream: &Upstream) -> Option<()> {
    let mut buffer = vec![0; 64 * 1024];
    while length > 0 {
        let want = buffer.len().min(length as usize);
        let read = reader.read(&mut buffer[..want]).ok()?;
        if read == 0 {
            return None;
        }
        upstream
            .sink_received
            .fetch_add(read as u64, Ordering::SeqCst);
        length -= read as u64;
    }
    Some(())
}

fn serve_sink(mut reader: BufReader<TcpStream>, headers: &[(String, String)], upstream: &Upstream) {
    let header = |name: &str| {
        headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
    };
    let content_length = header("content-length");
    let chunked = header("transfer-encoding").is_some_and(|value| value.contains("chunked"));
    let complete = if chunked {
        loop {
            let mut size = String::new();
            if reader.read_line(&mut size).is_err() {
                break false;
            }
            let Ok(size) = u64::from_str_radix(size.trim().split(';').next().unwrap(), 16) else {
                break false;
            };
            if size == 0 {
                let mut trailer = String::new();
                let _ = reader.read_line(&mut trailer);
                break true;
            }
            if read_counted(&mut reader, size, upstream).is_none() {
                break false;
            }
            let mut crlf = [0; 2];
            if reader.read_exact(&mut crlf).is_err() {
                break false;
            }
        }
    } else {
        let length = content_length
            .as_deref()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        read_counted(&mut reader, length, upstream).is_some()
    };
    let body = serde_json::json!({
        "complete": complete,
        "received": upstream.sink_received.load(Ordering::SeqCst),
        "contentLength": content_length,
        "chunked": chunked,
    })
    .to_string();
    let _ = reader.get_mut().write_all(
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
             connection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    );
}

fn start_upstream(upstream: Arc<Upstream>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the upstream binds");
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let upstream = upstream.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream);
                let Some((request_line, headers)) = read_head(&mut reader) else {
                    return;
                };
                if request_line.starts_with("GET /source") {
                    serve_source(reader.into_inner(), &upstream);
                } else if request_line.starts_with("POST /sink") {
                    serve_sink(reader, &headers, &upstream);
                }
            });
        }
    });
    port
}

/// One request on a fresh connection; `None` while nothing listens yet.
fn request(port: u16, path: &str) -> Option<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .expect("a read timeout");
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
                .as_bytes(),
        )
        .expect("the request is written");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .unwrap_or_else(|error| panic!("GET {path} got no answer: {error}"));
    Some(response)
}

const WORKER: &str = r#"
const encoder = new TextEncoder();

// Yield each part in turn: a Uint8Array as it is, a stream chunk by chunk.
function concat(parts) {
  let index = 0;
  let reader = null;
  return new ReadableStream({
    async pull(controller) {
      while (index < parts.length) {
        const part = parts[index];
        if (part instanceof Uint8Array) {
          index++;
          controller.enqueue(part);
          return;
        }
        reader ??= part.getReader();
        const { done, value } = await reader.read();
        if (!done) return controller.enqueue(value);
        reader = null;
        index++;
      }
      controller.close();
    },
  });
}

export default {
  async fetch(request, env) {
    const mode = new URL(request.url).searchParams.get("mode");
    try {
      const source = await fetch(`${env.UPSTREAM}/source`);
      const size = Number(source.headers.get("content-length"));
      let body = source.body;
      let length = size;
      if (mode === "multipart") {
        const head = encoder.encode(
          '--b\r\nContent-Disposition: form-data; name="file"; filename="f"\r\n\r\n');
        const tail = encoder.encode("\r\n--b--\r\n");
        length = head.byteLength + size + tail.byteLength;
        const fixed = new FixedLengthStream(length);
        concat([head, source.body, tail]).pipeTo(fixed.writable);
        body = fixed.readable;
      }
      const sink = await fetch(`${env.UPSTREAM}/sink`, { method: "POST", body });
      return Response.json({ length, sink: await sink.json() });
    } catch (error) {
      return Response.json({ error: String(error) }, { status: 500 });
    }
  },
};
"#;

#[test]
fn fetch_streams_a_stream_request_body() {
    let upstream = Arc::new(Upstream::default());
    let upstream_port = start_upstream(upstream.clone());
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).expect("the worker");
    std::fs::write(
        project.path().join("wrangler.jsonc"),
        format!(
            r#"{{ "name": "fetch-stream-body", "main": "index.js",
                 "compatibility_date": "2026-01-01",
                 "vars": {{ "UPSTREAM": "http://127.0.0.1:{upstream_port}" }} }}"#
        ),
    )
    .expect("the config");
    let port = free_port();
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_celld"))
            .arg("dev")
            .arg(project.path())
            .args(["--no-watch", "--port", &port.to_string()])
            .stdout(Stdio::null())
            .spawn()
            .expect("celld starts"),
    );

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.0.try_wait().expect("celld's status") {
            panic!("celld exited with {status}; `celld dev` bundles with esbuild, on PATH or in CELLD_ESBUILD");
        }
        if request(port, "/.well-known/celld/health")
            .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
        {
            break;
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }

    for mode in ["multipart", "passthrough"] {
        upstream.sink_received.store(0, Ordering::SeqCst);
        upstream
            .sink_before_source_done
            .store(false, Ordering::SeqCst);
        let response = request(port, &format!("/?mode={mode}")).expect("celld still listens");
        assert!(response.starts_with("HTTP/1.1 200"), "{mode}: {response}");
        let json: serde_json::Value = serde_json::from_str(
            response
                .split_once("\r\n\r\n")
                .map(|(_, body)| body)
                .expect("a response body"),
        )
        .unwrap_or_else(|error| panic!("{mode}: {error}: {response}"));
        let length = json["length"].as_u64().unwrap();
        let sink = &json["sink"];
        assert_eq!(sink["complete"], true, "{mode}: {json}");
        assert_eq!(sink["received"].as_u64(), Some(length), "{mode}: {json}");
        assert!(
            upstream.sink_before_source_done.load(Ordering::SeqCst),
            "{mode}: the sink got no byte before the source finished, so fetch() \
             read the whole body before sending it: {json}"
        );
        if mode == "multipart" {
            // A FixedLengthStream body is sent with its length.
            assert_eq!(sink["contentLength"], length.to_string(), "{mode}: {json}");
            assert_eq!(sink["chunked"], false, "{mode}: {json}");
        }
    }
}
