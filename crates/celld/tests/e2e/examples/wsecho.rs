//! `examples/wsecho`: clients on different nodes share one hibernatable
//! WebSocket Durable Object, whose stored count orders their messages and
//! survives a crash.

use crate::App;
use serde_json::{json, Value};

e2e!("../../examples/wsecho");

fn scenario(app: &mut App) {
    let reply = app.get(0, "/");
    assert_eq!(
        (reply.status, reply.text()),
        (426, "websocket upgrade required".to_string())
    );

    let ask = |socket: &mut crate::Socket, text: &str| -> Value {
        serde_json::from_str(&socket.ask(text)).expect("a JSON reply")
    };
    let mut first = app.websocket(0, "/");
    let mut second = app.websocket(1, "/");
    assert_eq!(ask(&mut first, "one"), json!({ "echo": "one", "count": 1 }));
    assert_eq!(
        ask(&mut second, "two"),
        json!({ "echo": "two", "count": 2 })
    );
    assert_eq!(
        ask(&mut first, "žluť 🐎"),
        json!({ "echo": "žluť 🐎", "count": 3 })
    );
    drop((first, second));

    app.crash();
    let mut after = app.websocket(1, "/");
    assert_eq!(
        ask(&mut after, "after"),
        json!({ "echo": "after", "count": 4 })
    );
}
