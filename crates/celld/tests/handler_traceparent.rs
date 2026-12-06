// The test starts the built binary on a generated Worker and talks to it
// over plain sockets, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A fetch handler reads the trace context of the span celld runs it in
//! from the `traceparent` of the Request it receives, as behind a tracing
//! proxy. Handlers used to see only the caller's header, or none, so they
//! could not learn the trace id celld exported (denoland/celld#313).
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test handler_traceparent
//! ```
//!
//! The ignored test deploys through S3 and starts two production nodes, and
//! calls a cell the other node owns. Supply a VersityGW v1.11.0 binary
//! (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test handler_traceparent \
//!   -- --ignored --nocapture
//! ```

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
export class Probe {
  async fetch(request) {
    return Response.json({ cellSeen: request.headers.get("traceparent") });
  }
}

export default {
  async fetch(request, env) {
    const workerSeen = request.headers.get("traceparent");
    const echo = await (await fetch(`${env.ECHO}/echo`)).json();
    const name = new URL(request.url).searchParams.get("cell") ?? "p";
    const cell = await (await env.PROBE.get(env.PROBE.idFromName(name)).fetch(request)).json();
    return Response.json({ workerSeen, outbound: echo.traceparent, ...cell });
  },
};
"#;

fn wrangler(collector: u16) -> String {
    format!(
        r#"{{
  "name": "handler-traceparent",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "vars": {{ "ECHO": "http://127.0.0.1:{collector}" }},
  "durable_objects": {{ "bindings": [{{ "name": "PROBE", "class_name": "Probe" }}] }},
  "migrations": [{{ "tag": "v1", "new_sqlite_classes": ["Probe"] }}]
}}"#
    )
}

/// An OTLP/HTTP collector that keeps every exported trace body, and answers
/// `GET /echo` with the `traceparent` it received.
struct Collector {
    port: u16,
    traces: Arc<Mutex<Vec<u8>>>,
}

impl Collector {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a collector port");
        let port = listener.local_addr().unwrap().port();
        let traces = Arc::new(Mutex::new(Vec::new()));
        let kept = traces.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let kept = kept.clone();
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut stream = stream;
                    // One request after another on a kept-alive connection.
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let path = line.split(' ').nth(1).unwrap_or("").to_string();
                        let (mut length, mut traceparent) = (0, None);
                        loop {
                            let mut header = String::new();
                            reader.read_line(&mut header).unwrap();
                            let header = header.trim_end();
                            if header.is_empty() {
                                break;
                            }
                            let (name, value) = header.split_once(':').unwrap();
                            match name.to_ascii_lowercase().as_str() {
                                "content-length" => length = value.trim().parse().unwrap(),
                                "traceparent" => traceparent = Some(value.trim().to_string()),
                                _ => {}
                            }
                        }
                        let mut body = vec![0; length];
                        reader.read_exact(&mut body).unwrap();
                        if path.ends_with("/v1/traces") {
                            kept.lock().unwrap().extend_from_slice(&body);
                        }
                        let answer = if path == "/echo" {
                            serde_json::json!({ "traceparent": traceparent }).to_string()
                        } else {
                            String::new()
                        };
                        let _ = write!(
                            stream,
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{answer}",
                            answer.len()
                        );
                    }
                });
            }
        });
        Self { port, traces }
    }

    fn env(&self) -> [(&'static str, String); 2] {
        [
            ("CELLD_OTEL", format!("http://127.0.0.1:{}", self.port)),
            ("CELLD_OTEL_FLUSH_MS", "200".to_string()),
        ]
    }

    /// Wait until celld has exported a span whose own id is `span_id`:
    /// field 2 of an OTLP `Span`, tag 0x12, then its length, 8.
    fn assert_exported(&self, span_id: &str) {
        let mut field = vec![0x12, 0x08];
        field.extend(hex(span_id));
        let deadline = Instant::now() + Duration::from_secs(30);
        while !self
            .traces
            .lock()
            .unwrap()
            .windows(field.len())
            .any(|window| window == field)
        {
            assert!(
                Instant::now() < deadline,
                "celld exported no span with id {span_id}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

fn hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

/// The trace id and span id of a `traceparent` a handler saw.
fn ids(seen: &serde_json::Value, who: &str) -> (String, String) {
    let value = seen
        .as_str()
        .unwrap_or_else(|| panic!("the {who} handler saw no traceparent: {seen}"));
    let parts: Vec<&str> = value.split('-').collect();
    assert_eq!(parts.len(), 4, "{who}: {value}");
    assert_eq!(parts[3], "01", "{who}: a sampled span: {value}");
    (parts[1].to_string(), parts[2].to_string())
}

fn get(port: u16, path: &str, traceparent: Option<&str>) -> serde_json::Value {
    let response = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut request = reqwest::Client::new().get(format!("http://127.0.0.1:{port}{path}"));
            if let Some(traceparent) = traceparent {
                request = request.header("traceparent", traceparent);
            }
            request.send().await.unwrap().text().await.unwrap()
        });
    serde_json::from_str(&response).unwrap_or_else(|error| panic!("{error}: {response}"))
}

const CALLER: &str = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01";

/// Each handler sees a span celld exported: never the caller's, and never
/// the other handler's. Returns the trace ids the Worker and the cell saw.
fn check(collector: &Collector, port: u16, path: &str, caller: Option<&str>) -> (String, String) {
    let seen = get(port, path, caller);
    let (worker_trace, worker_span) = ids(&seen["workerSeen"], "Worker");
    let (cell_trace, cell_span) = ids(&seen["cellSeen"], "cell");
    let (outbound_trace, outbound_span) = ids(&seen["outbound"], "outbound");
    if let Some(caller) = caller {
        let (caller_trace, caller_span) = ids(&serde_json::json!(caller), "caller");
        assert_eq!(worker_trace, caller_trace, "{seen}");
        assert_ne!(worker_span, caller_span, "{seen}");
        assert_ne!(cell_span, caller_span, "{seen}");
    }
    // An outbound fetch is a child of the Worker's span.
    assert_eq!(outbound_trace, worker_trace, "{seen}");
    assert_ne!(outbound_span, worker_span, "{seen}");
    assert_ne!(cell_span, worker_span, "{seen}");
    collector.assert_exported(&worker_span);
    collector.assert_exported(&cell_span);
    (worker_trace, cell_trace)
}

#[test]
fn a_fetch_handler_sees_its_own_span() {
    let collector = Collector::start();
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(
        project.path().join("wrangler.jsonc"),
        wrangler(collector.port),
    )
    .unwrap();
    let env = collector.env();
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let (_server, port) = servers::dev(project.path(), &env);

    for caller in [None, Some(CALLER)] {
        let (worker, cell) = check(&collector, port, "/", caller);
        // A Worker call to a cell stays in one trace.
        assert_eq!(worker, cell, "caller {caller:?}");
    }
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn a_fetch_handler_sees_its_own_span_on_s3() {
    let binary = std::env::var_os("CELLD_TRACE_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let collector = Collector::start();
    let bucket = servers::Bucket::deploy(
        "handler-traceparent",
        binary,
        &wrangler(collector.port),
        WORKER,
    );
    let env = collector.env();
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let (_a, a) = bucket.node("trace-test-a", "fleet", &env);
    let (_b, b) = bucket.node("trace-test-b", "fleet", &env);

    for caller in [None, Some(CALLER)] {
        // Node b creates the cell, so node a reaches it through its peer.
        check(&collector, b, "/?cell=remote", caller);
        check(&collector, a, "/?cell=remote", caller);
        check(&collector, a, "/?cell=local", caller);
    }
}
