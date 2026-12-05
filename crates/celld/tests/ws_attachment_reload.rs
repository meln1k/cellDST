// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// The test starts the built binary on a small project and talks to it over
// plain sockets, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A hibernatable WebSocket keeps its attachment when the node adopts a new
//! deployment, whether the Durable Object set it before or after
//! `acceptWebSocket()` (denoland/celld#329). Before the fix an attachment set
//! before the accept lived only on the JS object, so the new generation read
//! `undefined`.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test ws_attachment_reload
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
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

const WORKER: &str = r#"
export default {
  fetch(request, env) {
    return env.ROOM.get(env.ROOM.idFromName("room")).fetch(request);
  },
};

export class Room {
  constructor(state) {
    this.state = state;
  }
  fetch(request) {
    const order = new URL(request.url).pathname.slice(1);
    const [client, server] = Object.values(new WebSocketPair());
    if (order === "before") server.serializeAttachment({ order });
    this.state.acceptWebSocket(server);
    if (order === "after") server.serializeAttachment({ order });
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws) {
    ws.send(String(JSON.stringify(ws.deserializeAttachment())));
  }
}
"#;

const WRANGLER: &str = r#"{
  "name": "attachment-reload",
  "main": "src/index.js",
  "compatibility_date": "2026-06-17",
  "durable_objects": { "bindings": [{ "name": "ROOM", "class_name": "Room" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }]
}"#;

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

fn connect(address: &str) -> Option<TcpStream> {
    let stream = TcpStream::connect(address).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .expect("a read timeout");
    Some(stream)
}

/// One request on a fresh connection; `None` while nothing listens yet.
fn request(address: &str, method: &str, path: &str) -> Option<String> {
    let mut stream = connect(address)?;
    stream
        .write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nhost: localhost\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .expect("the request is written");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .unwrap_or_else(|error| panic!("{method} {path} got no answer: {error}"));
    Some(response)
}

/// A WebSocket client small enough to read: text frames only, each under
/// 64 KiB, masked with a zero key as the protocol allows.
struct Socket(TcpStream);

impl Socket {
    fn open(address: &str, path: &str) -> Socket {
        let mut stream = connect(address).expect("celld still listens");
        stream
            .write_all(
                format!(
                    "GET {path} HTTP/1.1\r\nhost: localhost\r\nupgrade: websocket\r\n\
                     connection: Upgrade\r\nsec-websocket-version: 13\r\n\
                     sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
                )
                .as_bytes(),
            )
            .expect("the upgrade is written");
        let mut head = Vec::new();
        let mut byte = [0];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).expect("the upgrade response");
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head);
        assert!(
            head.starts_with("HTTP/1.1 101"),
            "GET {path} answered {head}"
        );
        Socket(stream)
    }

    /// Sends a text frame and returns the text of the reply.
    fn ask(&mut self, text: &str) -> String {
        let mut frame = vec![0x81, 0x80 | text.len() as u8, 0, 0, 0, 0];
        frame.extend_from_slice(text.as_bytes());
        self.0.write_all(&frame).expect("the frame is written");
        let mut header = [0; 2];
        self.0.read_exact(&mut header).expect("a reply frame");
        assert_eq!(header[0], 0x81, "the reply is one text frame");
        let length = match header[1] & 0x7f {
            126 => {
                let mut extended = [0; 2];
                self.0.read_exact(&mut extended).expect("the frame length");
                u16::from_be_bytes(extended) as usize
            }
            127 => panic!("a reply this long is not expected"),
            length => length as usize,
        };
        let mut payload = vec![0; length];
        self.0.read_exact(&mut payload).expect("the frame payload");
        String::from_utf8(payload).expect("a UTF-8 reply")
    }
}

#[test]
fn an_attachment_set_before_accept_survives_a_deploy() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::create_dir(project.path().join("src")).expect("a source directory");
    std::fs::write(project.path().join("src/index.js"), WORKER).expect("the worker");
    std::fs::write(project.path().join("wrangler.json"), WRANGLER).expect("the config");

    let port = free_port();
    let public = format!("127.0.0.1:{port}");
    let mut child = Command::new(env!("CARGO_BIN_EXE_celld"))
        .arg("dev")
        .arg(project.path())
        .args(["--no-watch", "--logs", "--port", &port.to_string()])
        .env("NO_COLOR", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("celld starts");
    // `--logs` forwards the node's lines, which name its operator listener.
    let (internal_tx, internal_rx) = mpsc::channel();
    let stderr = child.stderr.take().expect("piped stderr");
    std::thread::spawn(move || {
        let mut internal_tx = Some(internal_tx);
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if let Some(rest) = line.split("internal listening on ").nth(1) {
                let address: String = rest
                    .chars()
                    .take_while(|c| c.is_ascii_digit() || *c == '.' || *c == ':')
                    .collect();
                if let Some(sender) = internal_tx.take() {
                    let _ = sender.send(address);
                }
            }
        }
    });
    let mut server = Server(child);

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.0.try_wait().expect("celld's status") {
            panic!("celld exited with {status}; `celld dev` bundles with esbuild, on PATH or in CELLD_ESBUILD");
        }
        if request(&public, "GET", "/.well-known/celld/health")
            .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
        {
            break;
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }
    let internal = internal_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("celld names its operator listener");

    let mut before = Socket::open(&public, "/before");
    let mut after = Socket::open(&public, "/after");
    assert_eq!(before.ask("?"), r#"{"order":"before"}"#);
    assert_eq!(after.ask("?"), r#"{"order":"after"}"#);

    let reload = request(&internal, "POST", "/reload").expect("the operator listener answers");
    assert!(
        reload.starts_with("HTTP/1.1 200"),
        "POST /reload answered {reload}"
    );

    assert_eq!(
        before.ask("?"),
        r#"{"order":"before"}"#,
        "an attachment set before acceptWebSocket() survives the deploy"
    );
    assert_eq!(
        after.ask("?"),
        r#"{"order":"after"}"#,
        "an attachment set after acceptWebSocket() survives the deploy"
    );
}
