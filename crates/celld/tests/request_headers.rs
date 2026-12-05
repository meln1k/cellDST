// Copyright 2026 Deno Land Inc. Apache-2.0 license.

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

use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

const WORKER: &str = r#"export default {
  fetch(request) {
    return Response.json({
      cookie: request.headers.get("cookie"),
      probe: request.headers.get("x-probe"),
    });
  },
};
"#;

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free local port")
        .port()
}

/// One GET with `extra` header lines, raw bytes, on a fresh connection;
/// `None` while nothing listens yet.
fn request(port: u16, path: &str, extra: &[u8]) -> Option<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .expect("a read timeout");
    let mut head =
        format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n").into_bytes();
    head.extend_from_slice(extra);
    head.extend_from_slice(b"\r\n");
    stream.write_all(&head).expect("the request is written");
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .unwrap_or_else(|error| panic!("GET {path} got no answer: {error}"));
    Some(String::from_utf8(response).expect("a UTF-8 response"))
}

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
        if request(port, "/.well-known/celld/health", b"")
            .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
        {
            break;
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }

    // UTF-8 `é` (c3 a9) arrives as `é`, and the cookies beside it with it.
    let utf8 = body(
        &request(
            port,
            "/",
            b"cookie: x=caf\xc3\xa9; a=b\r\nx-probe: caf\xc3\xa9\r\n",
        )
        .expect("celld listens"),
    );
    assert_eq!(utf8["cookie"], "x=café; a=b");
    assert_eq!(utf8["probe"], "café");

    // A byte that is not UTF-8 becomes U+FFFD; the value still arrives.
    let latin1 = body(&request(port, "/", b"x-probe: caf\xe9\r\n").expect("celld listens"));
    assert_eq!(latin1["probe"], "caf\u{fffd}");
}
