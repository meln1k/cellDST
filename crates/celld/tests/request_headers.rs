// The test starts the built binary on a scratch Worker and talks to it over a
// plain socket, so it can send header bytes no HTTP client library would.
#![allow(clippy::disallowed_methods)]

//! A request header whose value holds bytes outside visible ASCII reaches the
//! Worker, decoded as UTF-8 as workerd does, instead of vanishing. One
//! `x=café` cookie used to drop the whole `Cookie` header, signing the user
//! out (denoland/celld#327).
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test request_headers
//! ```
//!
//! The peer-response regressions start two production nodes on a local S3
//! server (denoland/celld#327). CI runs them in `.github/workflows/nix.yml`.
//! Supply VersityGW v1.11.0:
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test request_headers peer_ -- --ignored
//! ```

mod common;
use common::DevServer;

// This test uses the S3 fixture, not the module's separate dev-server fixture.
#[allow(dead_code)]
mod servers;

const WORKER: &str = r#"export default {
  fetch(request) {
    return Response.json({
      cookie: request.headers.get("cookie"),
      probe: request.headers.get("x-probe"),
    });
  },
};
"#;

fn body(response: &str) -> serde_json::Value {
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let (_, body) = response.split_once("\r\n\r\n").expect("a response body");
    serde_json::from_str(body).unwrap_or_else(|error| panic!("{error}: {response}"))
}

#[test]
fn a_header_with_non_ascii_bytes_reaches_the_worker() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("worker.js"), WORKER).expect("the worker");
    std::fs::write(
        project.path().join("wrangler.jsonc"),
        r#"{ "name": "request-headers", "main": "worker.js", "compatibility_date": "2025-01-01" }"#,
    )
    .expect("the config");
    let server = DevServer::start(project.path(), 128, &[]);

    // A valid upgrade takes request_payload, not the ordinary ingress path.
    // The Worker deliberately declines it with the same header-echo response.
    for (transport, handshake) in [
        ("http", b"Connection: close\r\n".as_slice()),
        ("websocket", b"Connection: Upgrade, close\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"),
    ] {
        let headers = [
            handshake,
            b"cookie: x=caf\xc3\xa9; a=b\r\nx-probe: caf\xc3\xa9\r\n",
        ]
        .concat();
        let utf8 = body(&server.request("/", &headers).expect("celld listens"));
        assert_eq!(utf8["cookie"], "x=café; a=b", "{transport:?}");
        assert_eq!(utf8["probe"], "café", "{transport:?}");

        let headers = [handshake, b"x-probe: caf\xe9\r\n"].concat();
        let invalid = body(&server.request("/", &headers).expect("celld listens"));
        assert_eq!(invalid["probe"], "caf\u{fffd}", "{transport:?}");
    }
}

const PEER_WORKER: &str = r#"
export class Echo {
  constructor() { this.owner = crypto.randomUUID(); }
  fetch(request) {
    const headers = new Headers({
      'x-owner': this.owner,
      'x-value': 'café; city=東京',
      'x-ascii': 'plain',
    });
    headers.append('set-cookie', 'first=café');
    headers.append('set-cookie', 'second=two');
    if (request.headers.get('upgrade') === 'websocket') {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('message', event => server.send(event.data));
      return new Response(null, { status: 101, headers, webSocket: client });
    }
    return new Response(this.owner, { headers });
  }
}
export default {
  fetch(request, env) { return env.ECHO.getByName('shared').fetch(request); }
};
"#;

fn assert_peer_headers(headers: &hyper::HeaderMap, owner: &str) {
    // The UUID lives only in this DO instance, not in storage. Seeing it on
    // both public listeners proves the second node reached the original owner.
    assert_eq!(headers.get("x-owner").unwrap().as_bytes(), owner.as_bytes());
    assert_eq!(
        headers.get("x-value").map(|value| value.as_bytes()),
        Some("café; city=東京".as_bytes()),
        "the complete UTF-8 value survives the response hop"
    );
    assert_eq!(headers.get("x-ascii").unwrap().as_bytes(), b"plain");
    let cookies: Vec<_> = headers
        .get_all("set-cookie")
        .iter()
        .map(|value| value.as_bytes())
        .collect();
    assert_eq!(cookies, ["first=café".as_bytes(), b"second=two"]);
}

fn check_peer_response_headers(websocket: bool) {
    let bucket = servers::Bucket::deploy(
        "peer-response-headers",
        env!("CARGO_BIN_EXE_celld").into(),
        r#"{
          "name": "peer-response-headers", "main": "index.js",
          "compatibility_date": "2026-01-01",
          "durable_objects": { "bindings": [{ "name": "ECHO", "class_name": "Echo" }] },
          "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Echo"] }]
        }"#,
        PEER_WORKER,
    );
    let (_first, first) = bucket.node("header-owner", "bucket");
    // Activate before the other node even exists, so the first must own it.
    let (status, owner) = servers::get(first, "/").expect("activate the DO");
    assert_eq!(status, 200, "{owner}");
    assert!(!owner.is_empty());
    let (_second, second) = bucket.node("header-caller", "bucket");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        for port in [first, second] {
            if websocket {
                use fastwebsockets::{Frame, OpCode, Payload};
                tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    let mut connection = celld::ws_client::connect(
                        &format!("ws://127.0.0.1:{port}/"),
                        Default::default(),
                    )
                    .await
                    .unwrap_or_else(|error| panic!("upgrade: {error}"));
                    assert_peer_headers(&connection.headers, &owner);
                    connection
                        .socket
                        .write_frame(Frame::text(Payload::Borrowed(b"peer echo")))
                        .await
                        .unwrap();
                    let reply = connection.socket.read_frame().await.unwrap();
                    assert_eq!(reply.opcode, OpCode::Text);
                    assert_eq!(reply.payload.as_ref(), b"peer echo");
                    connection
                        .socket
                        .write_frame(Frame::close(1000, b""))
                        .await
                        .unwrap();
                })
                .await
                .expect("the handshake and echo complete within 30 seconds");
            } else {
                let response = reqwest::Client::new()
                    .get(format!("http://127.0.0.1:{port}/"))
                    .timeout(std::time::Duration::from_secs(30))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), 200);
                assert_peer_headers(response.headers(), &owner);
                assert_eq!(response.text().await.unwrap(), owner);
            }
        }
    });
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn peer_http_response_preserves_non_ascii_headers_on_s3() {
    check_peer_response_headers(false);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn peer_websocket_response_preserves_non_ascii_headers_on_s3() {
    check_peer_response_headers(true);
}
