// The test starts the built binary on a generated Worker and talks to it
// over plain sockets, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A loaded Worker's 101 keeps its socket (denoland/celld#305), whether the
//! loaded Worker accepted the socket itself or forwarded the upgrade to a
//! Durable Object through a binding, and whether its caller returns the
//! socket or accepts it and talks on it. The loader dropped the socket at the
//! isolate boundary, so the caller saw `webSocket: null` and the client's
//! handshake failed.
//!
//! A Worker that asks a Durable Object for a socket with `stub.fetch()` keeps
//! it on every node too (meln1k/cellDST#173). On a node that does not run the
//! object, the owner refused the request, which names `Upgrade: websocket`
//! but no handshake fields, and the caller saw `webSocket: null`; a socket it
//! did get could not be accepted there.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test loader_websocket
//! ```
//!
//! The ignored test deploys through S3 and starts two production nodes, so
//! the second reaches the Durable Object through the first. Supply a
//! VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test loader_websocket \
//!   loaded_worker_websockets_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_LOADER_WS_TEST_DURABILITY=fleet`.

use std::time::Duration;

use fastwebsockets::{Frame, OpCode, Payload};
use tokio::time::timeout;

mod servers;

const WORKER: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

function echo(onClose) {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  let open = true;
  const closed = () => open && !(open = false) && onClose?.();
  server.addEventListener("close", closed);
  server.addEventListener("message", (e) => {
    if (e.data !== "close") return server.send("echo:" + e.data);
    server.close(4000, "closed by server");
    closed();
  });
  return new Response(null, { status: 101, webSocket: client });
}

// Counts its open sockets, so a test can see one that nobody closed.
export class Room extends DurableObject {
  open = 0;
  fetch(request) {
    if (new URL(request.url).pathname === "/open") return new Response(String(this.open));
    this.open++;
    return echo(() => this.open--);
  }
}

// Forwards the Room's socket, from whichever node each object runs on.
export class Relay extends DurableObject {
  fetch(request) {
    if (new URL(request.url).pathname === "/relay-place") return new Response("placed");
    return this.env.ROOM.getByName("r").fetch(request);
  }
}

// Handed to the loaded Worker as a binding: forwards to the Room.
export class RoomGate extends WorkerEntrypoint {
  fetch(request) { return this.env.ROOM.getByName("r").fetch(request); }
}

const CHILDREN = {
  "/loaded": `${echo} export default { fetch: () => echo() };`,
  "/loaded-do": `export default {
    fetch(request, env) { return env.ROOM_GATE.fetch(request); } };`,
};

// The caller accepts the loaded Worker's socket, talks on it until the
// server closes it, and answers with what it heard.
async function converse(socket) {
  socket.accept();
  const heard = [];
  const closed = new Promise((resolve) => {
    socket.addEventListener("message", (e) => {
      heard.push(e.data);
      if (heard.length === 2) socket.send("close");
    });
    socket.addEventListener("close", (e) => resolve(e.code));
  });
  socket.send("a");
  socket.send("b");
  const timeout = new Promise((resolve) => setTimeout(() => resolve("timeout"), 10_000));
  const code = await Promise.race([closed, timeout]);
  return new Response(`${heard.join(",")} close=${code}`);
}

export default {
  async fetch(request, env, ctx) {
    const path = new URL(request.url).pathname;
    if (path === "/direct") return echo();
    if (path === "/do") return env.ROOM.getByName("r").fetch(request);
    if (path.startsWith("/relay")) return env.RELAY.getByName("r").fetch(request);
    // The Worker asks the Room for a socket itself, with `Upgrade: websocket`
    // alone and no handshake fields, then returns or accepts what it gets.
    if (path === "/do-dial" || path === "/accept/do") {
      const response = await env.ROOM.getByName("r").fetch(
        new Request(request.url, { headers: { Upgrade: "websocket" } }));
      if (!response.webSocket)
        return new Response(`status=${response.status} webSocket=null ${await response.text()}`,
          { status: 502 });
      return path === "/accept/do" ? converse(response.webSocket) : response;
    }
    // The Worker gets the Room's socket and neither returns nor accepts it.
    if (path === "/drop") {
      await env.ROOM.getByName("r").fetch(
        new Request(request.url, { headers: { Upgrade: "websocket" } }));
      return new Response("dropped");
    }
    if (path === "/open") return env.ROOM.getByName("r").fetch(request);
    const child = path.replace("/accept", "");
    const worker = env.LOADER.get(child, () => ({
      compatibilityDate: "2026-01-01",
      mainModule: "m.js",
      modules: { "m.js": CHILDREN[child] },
      env: { ROOM_GATE: ctx.exports.RoomGate() },
    }));
    // An accepting caller asks for the upgrade itself, so its own request
    // stays an ordinary one.
    const accepting = path.startsWith("/accept");
    const response = await worker.getEntrypoint().fetch(accepting
      ? new Request(request.url, { headers: { Upgrade: "websocket" } })
      : request);
    if (!response.webSocket)
      return new Response(`status=${response.status} webSocket=null`, { status: 502 });
    return accepting ? converse(response.webSocket) : response;
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "loader-websocket",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "worker_loaders": [{ "binding": "LOADER" }],
  "durable_objects": { "bindings": [
    { "name": "ROOM", "class_name": "Room" },
    { "name": "RELAY", "class_name": "Relay" }
  ] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room", "Relay"] }]
}"#;

const PATHS: [&str; 6] = [
    "/direct",
    "/do",
    "/do-dial",
    "/relay",
    "/loaded",
    "/loaded-do",
];

async fn send(connection: &mut celld::ws_client::Connection, text: &str) {
    connection
        .socket
        .write_frame(Frame::text(Payload::Borrowed(text.as_bytes())))
        .await
        .expect("the message is sent");
}

/// Open `path`, exchange messages, and have the server close the socket.
async fn converse(port: u16, path: &str) {
    let url = format!("ws://127.0.0.1:{port}{path}");
    let mut connection = timeout(
        Duration::from_secs(20),
        celld::ws_client::connect(&url, Default::default()),
    )
    .await
    .unwrap_or_else(|_| panic!("{path}: the handshake timed out"))
    .unwrap_or_else(|error| panic!("{path}: the handshake failed: {error}"));
    timeout(Duration::from_secs(20), async {
        for message in ["a", "b"] {
            send(&mut connection, message).await;
        }
        for message in ["a", "b"] {
            let frame = connection.socket.read_frame().await.expect("a reply");
            assert_eq!(frame.opcode, OpCode::Text, "{path}: a text reply");
            assert_eq!(
                &*frame.payload,
                format!("echo:{message}").as_bytes(),
                "{path}"
            );
        }
        send(&mut connection, "close").await;
        let frame = connection.socket.read_frame().await.expect("a close");
        assert_eq!(frame.opcode, OpCode::Close, "{path}: the server closes");
        assert_eq!(&frame.payload[..2], 4000u16.to_be_bytes(), "{path}");
    })
    .await
    .unwrap_or_else(|_| panic!("{path}: the socket stalled"));
}

/// The caller at `path` accepts the socket its loaded Worker answered with
/// and reports the conversation it had on it.
fn accepts(port: u16, path: &str) {
    let answer = servers::get(port, path).expect("celld still listens");
    assert_eq!(answer, (200, "echo:a,echo:b close=4000".into()), "{path}");
}

/// A Worker on `port` drops the Room's socket, and the Room sees it close.
fn drops(port: u16) {
    assert_eq!(servers::get(port, "/drop"), Some((200, "dropped".into())));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let open = servers::get(port, "/open").expect("celld still listens");
        if open == (200, "0".into()) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the dropped socket stays open: {open:?}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn check(ports: &[u16]) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for &port in ports {
        for path in PATHS {
            runtime.block_on(converse(port, path));
        }
        // The caller accepts the socket instead of returning it.
        for path in ["/accept/loaded", "/accept/do", "/accept/loaded-do"] {
            accepts(port, path);
        }
    }
}

#[test]
fn loaded_worker_websockets() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    check(&[port]);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn loaded_worker_websockets_on_s3() {
    let binary = std::env::var_os("CELLD_LOADER_WS_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_LOADER_WS_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("loader-websocket", binary, WRANGLER, WORKER);
    let (_a, a, a_internal) = bucket.node_ports("loader-ws-a", &durability, &[]);
    let (_b, b, b_internal) = bucket.node_ports("loader-ws-b", &durability, &[]);
    eprintln!("two production nodes, durability={durability}");
    // Place the Room through `a` and the Relay through the other node, so
    // `/relay` from the Room's node crosses to the Relay and back.
    assert_eq!(servers::get(a, "/open"), Some((200, "0".into())));
    let (room, peer) = if runs(a_internal, "Room") {
        ((a, a_internal), (b, b_internal))
    } else {
        ((b, b_internal), (a, a_internal))
    };
    assert_eq!(
        servers::get(peer.0, "/relay-place"),
        Some((200, "placed".into()))
    );
    assert!(
        runs(peer.1, "Relay") && !runs(room.1, "Relay"),
        "the Relay runs on the Room's peer"
    );
    check(&[a, b]);
    // A socket that crossed the peer tunnel; a dropped local socket is not
    // covered.
    drops(peer.0);
}

/// Whether the node at internal `port` runs an object of `class`.
fn runs(port: u16, class: &str) -> bool {
    let (status, body) = servers::get(port, "/state").expect("the node's /state");
    assert_eq!(status, 200, "/state: {body}");
    let state: serde_json::Value = serde_json::from_str(&body).expect("/state is JSON");
    let cells = state["deployment"]["cells"].as_object();
    let cells = cells.unwrap_or_else(|| panic!("/state names its cells: {state}"));
    cells
        .keys()
        .any(|cell| cell.starts_with(&format!("{class}:")))
}
