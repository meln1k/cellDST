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

mod common;
use common::DevServer;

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
