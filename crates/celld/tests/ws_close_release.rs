// The test starts the built binary on a generated project and talks to it
// over plain sockets, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A closed hibernatable WebSocket leaves the cell's isolate, attachment and
//! all. The harness caches socket objects in `__sockets`, and kept every
//! accepted one until the cell was evicted, so a long-lived cell whose
//! clients came and went filled its heap and then refused new sockets.
//!
//! A socket must leave that cache when the host unregisters it, not when its
//! close handler returns: the host unregisters it only after the handler's
//! frames are flushed, and until then `getWebSockets()` still lists it and
//! caches it again. Here a watcher socket lists every socket, as a broadcast
//! does, while 600 others with a 256 KiB attachment each open, echo and close
//! one at a time. Kept, they would hold about 150 MiB of a 64 MiB heap, so a
//! cell that releases them accepts every one.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test ws_close_release
//! ```

mod common;
use common::DevServer;
use fastwebsockets::{Frame, OpCode, Payload};
use std::time::Duration;
use tokio::time::timeout;

const WRANGLER: &str = r#"{
  "name": "ws-close-release",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "ROOM", "class_name": "Room" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }]
}
"#;

const INDEX: &str = r#"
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
    const [client, server] = Object.values(new WebSocketPair());
    if (new URL(request.url).pathname === "/watch") {
      this.state.acceptWebSocket(server, ["watch"]);
    } else {
      this.state.acceptWebSocket(server);
      server.serializeAttachment({ blob: "a".repeat(256 * 1024) });
    }
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, message) {
    if (message === "list") {
      // A broadcast: every socket, each with its attachment.
      const sockets = this.state.getWebSockets();
      for (const socket of sockets) socket.deserializeAttachment();
      ws.send(String(sockets.length));
      return;
    }
    ws.send(message);
  }
  async webSocketClose(ws, code) {
    // A durable write holds the close reply behind the output gate, which
    // keeps the socket registered while the watcher lists it.
    await this.state.storage.put("closed", code);
    ws.close(code, "bye");
  }
}
"#;

const SOCKETS: usize = 600;

async fn exchange(connection: &mut celld::ws_client::Connection, text: &[u8]) -> OpCode {
    connection
        .socket
        .write_frame(Frame::text(Payload::Borrowed(text)))
        .await
        .expect("the message is sent");
    connection
        .socket
        .read_frame()
        .await
        .expect("a reply")
        .opcode
}

#[tokio::test]
async fn closed_hibernatable_sockets_leave_the_isolate() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.json"), WRANGLER).expect("the config");
    std::fs::write(project.path().join("index.js"), INDEX).expect("the worker");
    let server = DevServer::start(project.path(), 64);
    let url = format!("ws://127.0.0.1:{}/", server.port());
    let open = |path: &'static str| {
        let url = format!("{url}{path}");
        async move {
            timeout(
                Duration::from_secs(20),
                celld::ws_client::connect(&url, Default::default()),
            )
            .await
            .expect("the socket opens within 20 seconds")
        }
    };

    let mut watcher = open("watch")
        .await
        .unwrap_or_else(|error| panic!("the watcher opens: {error}"));
    let watch = async {
        loop {
            assert_eq!(exchange(&mut watcher, b"list").await, OpCode::Text);
        }
    };
    let churn = async {
        for socket in 0..SOCKETS {
            let mut connection = open("").await.unwrap_or_else(|error| {
                panic!("socket {socket} was refused: closed sockets hold the heap: {error}")
            });
            timeout(Duration::from_secs(20), async {
                assert_eq!(exchange(&mut connection, b"ping").await, OpCode::Text);
                connection
                    .socket
                    .write_frame(Frame::close(1000, b""))
                    .await
                    .expect("the close is sent");
                let closed = connection.socket.read_frame().await.expect("a close reply");
                assert_eq!(closed.opcode, OpCode::Close, "socket {socket} closes");
            })
            .await
            .unwrap_or_else(|_| panic!("socket {socket} answers within 20 seconds"));
        }
    };
    futures_util::future::select(std::pin::pin!(churn), std::pin::pin!(watch)).await;
}
