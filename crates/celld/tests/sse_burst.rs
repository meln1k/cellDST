// The test starts the built binary on a generated project and talks to it
// over plain sockets, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! Every leg of a burst of SSE responses ends, as upstream denoland/celld#301
//! reports some did not. In `fixtures/sse_burst`, a member holds a
//! hibernatable WebSocket to a pool Durable Object, 32 SSE requests fan in
//! through the Worker, the object relays each to the member, and the member
//! answers every one 1.5 s after the last arrives, with three deltas and a
//! done frame. The object closes each request's
//! stream from its WebSocket message handler, and the Worker pipes that
//! stream to its client through a `TransformStream`. Each client must read
//! all four frames and the terminal chunk, in three bursts.
//!
//! `tests/sse_burst_s3.py` runs the same shape on two real nodes over S3.
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test sse_burst
//! ```

mod common;
use common::DevServer;
use fastwebsockets::{Frame, OpCode, Payload};
use serde_json::json;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::timeout;

const WORKER: &str = include_str!("fixtures/sse_burst/worker.js");
const WRANGLER: &str = include_str!("fixtures/sse_burst/wrangler.json");

const STREAMS: usize = 32;
const ROUNDS: usize = 3;
const EXPECTED: &str = "data: 0\n\ndata: 1\n\ndata: 2\n\ndata: [DONE]\n\n";

/// One keep-alive SSE leg: its status line and its body, read to the
/// terminal chunk. The connection stays open, so only that chunk ends it.
async fn leg(port: u16, pool: &str, id: usize) -> (String, String) {
    let stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("the leg connects");
    let mut stream = BufReader::new(stream);
    let payload = json!({"model": "m", "stream": true, "messages": [{"content": id}]}).to_string();
    let head = format!(
        "POST /v1/chat/completions?pool={pool}&id={id} HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
        payload.len()
    );
    stream
        .get_mut()
        .write_all(head.as_bytes())
        .await
        .expect("the request is written");
    let mut line = String::new();
    stream.read_line(&mut line).await.expect("a status line");
    let status = line.trim_end().to_string();
    let mut chunked = false;
    loop {
        line.clear();
        stream.read_line(&mut line).await.expect("a header line");
        if line == "\r\n" {
            break;
        }
        chunked |= line.eq_ignore_ascii_case("transfer-encoding: chunked\r\n");
    }
    assert!(chunked, "leg {id}: {status} is not chunked");
    let mut body = Vec::new();
    loop {
        line.clear();
        stream.read_line(&mut line).await.expect("a chunk size");
        let size = usize::from_str_radix(line.trim_end(), 16)
            .unwrap_or_else(|_| panic!("leg {id}: chunk size {line:?}"));
        let mut chunk = vec![0; size + 2];
        stream.read_exact(&mut chunk).await.expect("a chunk");
        if size == 0 {
            return (status, String::from_utf8(body).expect("a UTF-8 body"));
        }
        body.extend_from_slice(&chunk[..size]);
    }
}

/// The issue's member: take every request, then answer them all 1.5 s later.
async fn member(connection: &mut celld::ws_client::Connection) {
    let mut ids = Vec::new();
    while ids.len() < STREAMS {
        let frame = connection.socket.read_frame().await.expect("a request");
        assert_eq!(frame.opcode, OpCode::Text);
        let request: serde_json::Value =
            serde_json::from_slice(&frame.payload).expect("a JSON request");
        ids.push(request["id"].as_str().expect("an id").to_string());
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let deltas =
        (0..3).flat_map(|delta| ids.iter().map(move |id| json!({"id": id, "delta": delta})));
    let done = ids.iter().map(|id| json!({"id": id, "done": true}));
    for frame in deltas.chain(done) {
        connection
            .socket
            .write_frame(Frame::text(Payload::Owned(frame.to_string().into_bytes())))
            .await
            .expect("an answer is sent");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_leg_of_an_sse_burst_ends() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.json"), WRANGLER).expect("the config");
    std::fs::write(project.path().join("worker.js"), WORKER).expect("the worker");
    let server = DevServer::start(project.path(), 128);
    let port = server.port();
    for round in 0..ROUNDS {
        let pool = format!("pool-{round}");
        let mut connection = timeout(
            Duration::from_secs(20),
            celld::ws_client::connect(
                &format!("ws://127.0.0.1:{port}/member?pool={pool}"),
                Default::default(),
            ),
        )
        .await
        .expect("the member connects within 20 seconds")
        .unwrap_or_else(|error| panic!("the member connects: {error}"));
        let legs: Vec<_> = (0..STREAMS)
            .map(|id| {
                let pool = pool.clone();
                tokio::spawn(timeout(Duration::from_secs(20), async move {
                    leg(port, &pool, id).await
                }))
            })
            .collect();
        timeout(Duration::from_secs(20), member(&mut connection))
            .await
            .expect("the member takes every request within 20 seconds");
        let mut unfinished = Vec::new();
        for (id, leg) in legs.into_iter().enumerate() {
            match leg.await.expect("the leg's task") {
                Ok((status, body)) => {
                    assert_eq!(status, "HTTP/1.1 200 OK", "round {round}, leg {id}");
                    assert_eq!(body, EXPECTED, "round {round}, leg {id}");
                }
                Err(_) => unfinished.push(id),
            }
        }
        assert!(
            unfinished.is_empty(),
            "round {round}: legs {unfinished:?} of {STREAMS} never ended"
        );
    }
}
