//! `examples/wsclient`: a Durable Object opens a WebSocket to a server,
//! sends a message, stores the answer and closes with its own code.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::{eventually, App};
use fastwebsockets::upgrade::IncomingUpgrade;
use fastwebsockets::{FragmentCollector, Frame, OpCode, Payload};
use serde_json::{json, Value};

e2e!("../../examples/wsclient");

/// A WebSocket server that answers each text with "hi <text>" and records
/// what the client sent and how it closed.
fn greeter(app: &App) -> (u16, Arc<Mutex<Vec<String>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    let router = axum::Router::new().route(
        "/",
        axum::routing::get(move |upgrade: IncomingUpgrade| {
            let log = Arc::clone(&log);
            async move {
                let (response, socket) = upgrade.upgrade().expect("a WebSocket upgrade");
                tokio::spawn(async move {
                    let mut socket = FragmentCollector::new(socket.await.expect("the socket"));
                    while let Ok(frame) = socket.read_frame().await {
                        match frame.opcode {
                            OpCode::Text => {
                                let text = String::from_utf8(frame.payload.to_vec()).unwrap();
                                log.lock().unwrap().push(format!("text {text}"));
                                let answer = format!("hi {text}").into_bytes();
                                let _ = socket
                                    .write_frame(Frame::text(Payload::Owned(answer)))
                                    .await;
                            }
                            OpCode::Close => {
                                let code = u16::from_be_bytes([frame.payload[0], frame.payload[1]]);
                                let reason = String::from_utf8_lossy(&frame.payload[2..]);
                                log.lock().unwrap().push(format!("close {code} {reason}"));
                                break;
                            }
                            _ => {}
                        }
                    }
                });
                response
            }
        }),
    );
    (app.serve(router), seen)
}

fn message(app: &App, node: usize) -> Value {
    let reply = app.get(node, "/");
    assert_eq!(reply.status, 200, "{reply:?}");
    reply.json()
}

fn scenario(app: &mut App) {
    let reply = app.get(0, "/connect");
    assert_eq!(reply.status, 400, "{reply:?}");
    assert_eq!(message(app, 1), json!({ "message": null }));

    let (port, seen) = greeter(app);
    let reply = app.get(1, &format!("/connect?url=ws://127.0.0.1:{port}/"));
    assert_eq!(reply.status, 202, "{reply:?}");
    eventually("the stored answer", Duration::from_secs(30), || {
        (message(app, 0) == json!({ "message": "hi hello" })).then_some(())
    });
    eventually("the close", Duration::from_secs(30), || {
        (seen.lock().unwrap().len() == 2).then_some(())
    });
    assert_eq!(*seen.lock().unwrap(), ["text hello", "close 1000 done"]);

    app.crash();
    assert_eq!(message(app, 0), json!({ "message": "hi hello" }));
}
