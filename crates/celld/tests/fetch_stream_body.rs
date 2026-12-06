// The test starts the built binary on a generated project and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! An outbound `fetch()` sends a stream body as it is produced
//! (denoland/celld#324): a JavaScript `ReadableStream`, here a
//! `FixedLengthStream` that wraps another fetch's response body in multipart
//! framing, and that response body passed through as it is.
//!
//! The source stays within a fixed payload window of the sink throughout
//! the transfer, excluding multipart framing. Buffering the body or a large
//! tail stalls this handshake and fails. The sink also checks its digest.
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

use sha2::Digest;
use sha2::Sha256;

/// The source body: large enough to span many chunks on every hop.
const SOURCE_BYTES: usize = 4 << 20;
const CHUNK_BYTES: usize = 64 << 10;
const PAYLOAD_WINDOW: u64 = 1 << 20;
const SOURCE_HOLD: Duration = Duration::from_secs(8);
const HEAD: &[u8] = b"--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\n";
const TAIL: &[u8] = b"\r\n--b--\r\n";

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
    multipart: AtomicBool,
    window_exceeded: AtomicBool,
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

fn source_chunk(index: usize) -> Vec<u8> {
    (0..CHUNK_BYTES)
        .map(|i| (i.wrapping_mul(73) + (i >> 8) * 19 + index * 41) as u8)
        .collect()
}

fn serve_source(mut stream: TcpStream, upstream: &Upstream) {
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\n\
         content-length: {SOURCE_BYTES}\r\nconnection: close\r\n\r\n"
    );
    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    let prefix = if upstream.multipart.load(Ordering::SeqCst) {
        HEAD.len() as u64
    } else {
        0
    };
    for index in 0..SOURCE_BYTES / CHUNK_BYTES {
        let sent = ((index + 1) * CHUNK_BYTES) as u64;
        let deadline = Instant::now() + SOURCE_HOLD;
        while sent.saturating_sub(
            upstream
                .sink_received
                .load(Ordering::SeqCst)
                .saturating_sub(prefix),
        ) > PAYLOAD_WINDOW
        {
            if Instant::now() >= deadline {
                upstream.window_exceeded.store(true, Ordering::SeqCst);
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        if stream.write_all(&source_chunk(index)).is_err() {
            return;
        }
    }
}

/// Read `length` body bytes, counting each read as it arrives.
fn read_counted(
    reader: &mut impl Read,
    mut length: u64,
    upstream: &Upstream,
    digest: &mut Sha256,
) -> Option<()> {
    let mut buffer = vec![0; 64 * 1024];
    while length > 0 {
        let want = buffer.len().min(length as usize);
        let read = reader.read(&mut buffer[..want]).ok()?;
        if read == 0 {
            return None;
        }
        digest.update(&buffer[..read]);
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
    let mut digest = Sha256::new();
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
            if read_counted(&mut reader, size, upstream, &mut digest).is_none() {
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
        read_counted(&mut reader, length, upstream, &mut digest).is_some()
    };
    let body = serde_json::json!({
        "complete": complete,
        "received": upstream.sink_received.load(Ordering::SeqCst),
        "contentLength": content_length,
        "chunked": chunked,
        "sha256": format!("{:x}", digest.finalize()),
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
const REFUSED = `
export default {
  async fetch() {
    let cancelled = 0;
    const errors = [];
    for (let i = 0; i < 3; i++) {
      const body = new ReadableStream({
        pull(c) { c.enqueue(new Uint8Array(65536)); },
        cancel() {
          cancelled++;
          if (i === 1) return new Promise(() => {});
        }
      });
      try { await fetch('https://blocked.invalid/', {method: 'POST', body}); }
      catch (e) { errors.push(String(e)); }
    }
    await new Promise(resolve => setTimeout(resolve, 20));
    return Response.json({cancelled, errors});
  }
};`;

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
    if (mode === "buffer-limits") {
      const limit = Number(new URL(request.url).searchParams.get("limit") || 8 * 1024 * 1024);
      let checks = 0;
      for (const kind of ["request", "response"]) {
        const make = body => kind === "request"
          ? new Request("http://localhost/", {method: "POST", body})
          : new Response(body);
        // A single chunk must not bypass the boundary check.
        for (const size of [limit - 1, limit, limit + 1]) {
          const body = make(new ReadableStream({
            start(c) { c.enqueue(new Uint8Array(size)); c.close(); }
          }));
          let bytes, error;
          try { bytes = await body.arrayBuffer(); } catch (e) { error = e; }
          if (size <= limit ? error || bytes.byteLength !== size
              : !(error instanceof RangeError))
            throw new Error(`${kind} boundary ${size}: ${error}`);
          checks++;
        }
        for (const method of ["arrayBuffer", "text", "json", "formData", "blob"]) {
          // Constructor-supplied bytes take a different consumption path.
          let error;
          try { await make(new Uint8Array(limit + 1))[method](); }
          catch (e) { error = e; }
          if (!(error instanceof RangeError))
            throw new Error(`${kind}.${method} buffered: ${error}`);
          checks++;

          let remaining = limit + 1, pulls = 0, cancelledWith;
          const body = make(new ReadableStream({
            pull(c) {
              pulls++;
              if (!remaining) { c.close(); return; }
              const size = Math.min(65536, remaining);
              remaining -= size;
              c.enqueue(new Uint8Array(size));
            },
            cancel(reason) {
              cancelledWith = reason;
              // Refusing a body must not wait for arbitrary producer cleanup.
              return new Promise(() => {});
            }
          }, {highWaterMark: 0}));
          error = undefined;
          try { await body[method](); } catch (e) { error = e; }
          if (!(error instanceof RangeError) || cancelledWith !== error ||
              pulls !== Math.ceil((limit + 1) / 65536))
            throw new Error(`${kind}.${method} streamed: ${error}, pulls=${pulls}`);
          checks++;
        }
        const original = new Error("source failure");
        const broken = make(new ReadableStream({start(c) { c.error(original); }}));
        let error;
        try { await broken.arrayBuffer(); } catch (e) { error = e; }
        if (error !== original) throw new Error(`${kind}: source error replaced`);
        checks++;
      }
      return Response.json({checks});
    }
    if (mode === "response" || mode === "response-large") {
      const text = mode === "response-large" ? "x".repeat(9 * 1024 * 1024) : "streamed response";
      return new Response(new ReadableStream({
        start(c) { c.enqueue(encoder.encode(text)); c.close(); }
      }));
    }
    if (mode === "aborted") {
      let cancelled = false;
      const controller = new AbortController();
      const reason = new Error("stop upload");
      const body = new ReadableStream({
        pull() { return new Promise(() => {}); },
        cancel() { cancelled = true; }
      });
      const pending = fetch(`${env.UPSTREAM}/sink`, {
        method: "POST", body, signal: controller.signal
      });
      await new Promise(resolve => setTimeout(resolve, 20));
      controller.abort(reason);
      try { await pending; }
      catch (error) { return Response.json({cancelled, reasonPreserved: error === reason}); }
      throw new Error("the upload did not abort");
    }
    if (mode === "denied" || mode === "limited") {
      return env.LOADER.get(mode, () => ({
        compatibilityDate: "2026-01-01",
        mainModule: "refused.js", modules: {"refused.js": REFUSED},
        ...(mode === "denied" ? {globalOutbound: null} : {limits: {subRequests: 0}})
      })).getEntrypoint().fetch(request);
    }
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

fn start_server(project: &std::path::Path, body_cap: Option<usize>) -> (Server, u16) {
    let port = free_port();
    let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
    command
        .arg("dev")
        .arg(project)
        .args(["--no-watch", "--port", &port.to_string()])
        .env_remove("CELLD_MAX_BUFFERED_BODY_BYTES")
        .stdout(Stdio::null());
    if let Some(cap) = body_cap {
        command.env("CELLD_MAX_BUFFERED_BODY_BYTES", cap.to_string());
    }
    let mut server = Server(command.spawn().expect("celld starts"));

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
    (server, port)
}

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
                 "worker_loaders": [{{ "binding": "LOADER" }}],
                 "vars": {{ "UPSTREAM": "http://127.0.0.1:{upstream_port}" }} }}"#
        ),
    )
    .expect("the config");
    let (_server, port) = start_server(project.path(), None);

    let response = request(port, "/?mode=response").expect("celld still listens");
    assert!(
        response.starts_with("HTTP/1.1 200") && response.contains("streamed response"),
        "{response}"
    );

    for mode in ["multipart", "passthrough"] {
        upstream.sink_received.store(0, Ordering::SeqCst);
        upstream
            .multipart
            .store(mode == "multipart", Ordering::SeqCst);
        upstream.window_exceeded.store(false, Ordering::SeqCst);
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
            !upstream.window_exceeded.load(Ordering::SeqCst),
            "{mode}: source exceeded the fixed outstanding-payload window: {json}"
        );
        let mut expected = Sha256::new();
        if mode == "multipart" {
            expected.update(HEAD);
        }
        for index in 0..SOURCE_BYTES / CHUNK_BYTES {
            expected.update(source_chunk(index));
        }
        if mode == "multipart" {
            expected.update(TAIL);
        }
        assert_eq!(
            sink["sha256"],
            format!("{:x}", expected.finalize()),
            "{mode}: {json}"
        );
        if mode == "multipart" {
            // A FixedLengthStream body is sent with its length.
            assert_eq!(sink["contentLength"], length.to_string(), "{mode}: {json}");
            assert_eq!(sink["chunked"], false, "{mode}: {json}");
        }
    }

    for (mode, error) in [("denied", "not permitted"), ("limited", "subrequest limit")] {
        let response = request(port, &format!("/?mode={mode}")).expect("celld still listens");
        let json: serde_json::Value =
            serde_json::from_str(response.split_once("\r\n\r\n").expect("a response body").1)
                .expect("refused upload result");
        let errors = json["errors"].as_array().expect("fetch refusals");
        assert_eq!(errors.len(), 3, "{json}");
        assert!(
            errors.iter().all(|e| e.as_str().unwrap().contains(error)),
            "{json}"
        );
        assert_eq!(
            json["cancelled"], 3,
            "every refused upload must cancel its producer: {json}"
        );
    }

    let response = request(port, "/?mode=aborted").expect("celld still listens");
    let json: serde_json::Value =
        serde_json::from_str(response.split_once("\r\n\r\n").expect("a response body").1)
            .expect("aborted upload result");
    assert_eq!(
        json,
        serde_json::json!({"cancelled": true, "reasonPreserved": true})
    );

    let client_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("HTTP client runtime");
    for cap in [None, Some(64 * 1024), Some(16 * 1024 * 1024)] {
        let (_server, port) = start_server(project.path(), cap);
        let path = cap.map_or_else(
            || "/?mode=buffer-limits".to_string(),
            |cap| format!("/?mode=buffer-limits&limit={cap}"),
        );
        let response = request(port, &path).expect("celld still listens");
        assert!(response.starts_with("HTTP/1.1 200"), "{cap:?}: {response}");
        let json: serde_json::Value =
            serde_json::from_str(response.split_once("\r\n\r\n").expect("a response body").1)
                .expect("buffer limit results");
        assert_eq!(json, serde_json::json!({"checks": 28}), "{cap:?}");

        // Even a single stream chunk larger than the default cap is allowed,
        // including when an operator lowers the materialization limit.
        let body = client_runtime.block_on(async {
            reqwest::Client::new()
                .get(format!("http://127.0.0.1:{port}/?mode=response-large"))
                .timeout(Duration::from_secs(60))
                .send()
                .await
                .expect("celld still listens")
                .error_for_status()
                .expect("streaming response succeeds")
                .bytes()
                .await
                .expect("complete streaming response")
        });
        assert_eq!(body.len(), 9 * 1024 * 1024, "{cap:?}");
        assert!(body.iter().all(|&byte| byte == b'x'), "{cap:?}");
    }
}
