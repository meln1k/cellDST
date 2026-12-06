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
use std::net::TcpListener;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use fastwebsockets::{Frame, OpCode, Payload};
use tokio::time::timeout;

const WORKER: &str = include_str!("fixtures/ws_attachment/index.js");
const WRANGLER: &str = include_str!("fixtures/ws_attachment/wrangler.json");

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

async fn ask(connection: &mut celld::ws_client::Connection, text: &str) -> String {
    timeout(Duration::from_secs(20), async {
        connection
            .socket
            .write_frame(Frame::text(Payload::Borrowed(text.as_bytes())))
            .await
            .expect("the message is sent");
        let frame = connection.socket.read_frame().await.expect("a reply frame");
        assert_eq!(frame.opcode, OpCode::Text, "the reply is text");
        String::from_utf8(frame.payload.to_vec()).expect("a UTF-8 reply")
    })
    .await
    .expect("the socket replies within 20 seconds")
}

#[tokio::test]
async fn an_attachment_set_before_accept_survives_a_deploy() {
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
            eprintln!("{line}");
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

    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(200))
        .timeout(Duration::from_secs(20))
        .build()
        .expect("an HTTP client");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.0.try_wait().expect("celld's status") {
            panic!("celld exited with {status}; `celld dev` bundles with esbuild, on PATH or in CELLD_ESBUILD");
        }
        if client
            .get(format!("http://{public}/.well-known/celld/health"))
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
        {
            break;
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let internal = internal_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("celld names its operator listener");

    let mut sockets = Vec::new();
    for order in ["before", "after"] {
        let mut connection = timeout(
            Duration::from_secs(20),
            celld::ws_client::connect(&format!("ws://{public}/{order}"), Default::default()),
        )
        .await
        .expect("the socket opens within 20 seconds")
        .unwrap_or_else(|error| panic!("open {order}: {error}"));
        assert_eq!(ask(&mut connection, "ready").await, "ready");
        sockets.push((order, connection));
    }

    let mut last_generation = 0;
    for generation in 0..2 {
        let reload: serde_json::Value = client
            .post(format!("http://{internal}/reload"))
            .send()
            .await
            .expect("the operator listener answers")
            .error_for_status()
            .expect("reload succeeds")
            .json()
            .await
            .expect("a reload outcome");
        assert_eq!(reload["ok"], true, "{reload}");
        assert_eq!(reload["outcome"], "adopted", "{reload}");
        let adopted = reload["generation"].as_u64().expect("a generation number");
        assert!(
            adopted > last_generation,
            "reload must advance generation {last_generation}: {reload}"
        );
        last_generation = adopted;
        for (order, connection) in &mut sockets {
            let expected = if generation == 0 {
                serde_json::json!({
                    "order": order,
                    "date": "2026-01-02T03:04:05.000Z",
                    "count": 7,
                })
            } else {
                serde_json::json!({
                    "order": "updated",
                    "date": "2027-06-07T08:09:10.000Z",
                    "count": 23,
                })
            };
            let reply = ask(connection, "?").await;
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&reply).expect("an attachment"),
                expected,
                "{order} attachment keeps its serialization-time snapshot across reload {generation}"
            );
            if generation == 0 {
                ask(connection, "update").await;
            }
        }
    }
}
