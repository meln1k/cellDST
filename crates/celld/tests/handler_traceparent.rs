// The test starts the built binary on a generated Worker and runs its own
// collector, outside the execution boundary.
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

use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Json, Router};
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
  async fetch(request, env, ctx) {
    const workerSeen = request.headers.get("traceparent");
    const echo = await (await fetch(`${env.ECHO}/echo`)).json();
    const name = new URL(request.url).searchParams.get("cell") ?? "p";
    const cell = await (await env.PROBE.get(env.PROBE.idFromName(name)).fetch(request)).json();
    // Read after the awaits, from a promise continuation.
    const span = ctx.tracing.getActiveSpan();
    return Response.json({
      workerSeen,
      outbound: echo.traceparent,
      ...cell,
      active: span.spanContext(),
      traced: span.isTraced,
      chains: span.setAttribute("k", "v") === span,
    });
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
    endpoint: String,
    traces: Arc<Mutex<Vec<u8>>>,
}

impl Collector {
    fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a collector port");
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let traces = Arc::new(Mutex::new(Vec::new()));
        let kept = traces.clone();
        let app = Router::new()
            .route(
                "/echo",
                get(|headers: HeaderMap| async move {
                    let seen = headers.get("traceparent").and_then(|v| v.to_str().ok());
                    Json(serde_json::json!({ "traceparent": seen }))
                }),
            )
            .route(
                "/v1/traces",
                post(move |body: Bytes| async move {
                    kept.lock().unwrap().extend_from_slice(&body);
                }),
            )
            .route("/v1/logs", post(|| async {}));
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                axum::serve(listener, app).await.unwrap();
            })
        });
        Self {
            port,
            endpoint: format!("http://127.0.0.1:{port}"),
            traces,
        }
    }

    fn env(&self) -> [(&str, &str); 2] {
        [
            ("CELLD_OTEL", self.endpoint.as_str()),
            ("CELLD_OTEL_FLUSH_MS", "200"),
        ]
    }

    /// Wait until celld has exported a span whose own id is `span_id`.
    fn assert_exported(&self, span_id: &str) {
        let field = otlp_span_id_field(span_id);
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

/// How an OTLP `Span` encodes its own id: field 2, wire type 2 (tag 0x12),
/// length 8, then the id. A parent span id is field 4 and cannot match.
fn otlp_span_id_field(span_id: &str) -> Vec<u8> {
    let mut field = vec![0x12, 0x08];
    field.extend(
        (0..span_id.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&span_id[at..at + 2], 16).unwrap()),
    );
    field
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

fn request(port: u16, path: &str, traceparent: Option<&str>) -> serde_json::Value {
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
    let seen = request(port, path, caller);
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
    // ctx.tracing names the same span as the Request's traceparent.
    let active = serde_json::json!({
        "traceId": worker_trace, "spanId": worker_span, "traceFlags": 1,
    });
    assert_eq!(seen["active"], active, "{seen}");
    assert_eq!(seen["traced"], true, "{seen}");
    assert_eq!(seen["chains"], true, "{seen}");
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
    let (_server, port) = servers::dev(project.path(), &env);

    for caller in [None, Some(CALLER)] {
        let (worker, cell) = check(&collector, port, "/", caller);
        // A Worker call to a cell stays in one trace.
        assert_eq!(worker, cell, "caller {caller:?}");
    }
}

/// Without telemetry, `ctx.tracing.getActiveSpan()` is workerd's no-op span:
/// present, untraced, with an all-zero context that must not propagate.
#[test]
fn without_telemetry_the_active_span_is_a_no_op() {
    let collector = Collector::start();
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(
        project.path().join("wrangler.jsonc"),
        wrangler(collector.port),
    )
    .unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);

    let seen = request(port, "/", Some(CALLER));
    assert_eq!(seen["workerSeen"], CALLER, "{seen}");
    assert_eq!(seen["traced"], false, "{seen}");
    let zero = serde_json::json!({
        "traceId": "0".repeat(32), "spanId": "0".repeat(16), "traceFlags": 0,
    });
    assert_eq!(seen["active"], zero, "{seen}");
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn a_fetch_handler_sees_its_own_span_on_s3() {
    let collector = Collector::start();
    let bucket = servers::Bucket::deploy(
        "handler-traceparent",
        env!("CARGO_BIN_EXE_celld").into(),
        &wrangler(collector.port),
        WORKER,
    );
    let env = collector.env();
    let (_a, a) = bucket.node_with("trace-test-a", "fleet", &env);
    let (_b, b) = bucket.node_with("trace-test-b", "fleet", &env);

    for caller in [None, Some(CALLER)] {
        // Node b creates the cell, so node a reaches it through its peer.
        check(&collector, b, "/?cell=remote", caller);
        check(&collector, a, "/?cell=remote", caller);
        check(&collector, a, "/?cell=local", caller);
    }
}
