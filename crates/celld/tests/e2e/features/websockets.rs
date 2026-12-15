//! WebSockets beyond `examples/wsecho` and `examples/wsclient`: the
//! hibernation API's tags, attachments, `getWebSockets` by tag, broadcast
//! across nodes, the automatic ping reply, binary frames, both sides'
//! close codes, and a Worker's own non-hibernating socket.

use std::time::Duration;

use crate::{eventually, App, Socket};
use fastwebsockets::OpCode;
use serde_json::{json, Value};

e2e!("tests/fixtures/features/websockets");

fn join<'a>(app: &'a App, node: usize, user: &str, team: &str) -> Socket<'a> {
    app.websocket(node, &format!("/?user={user}&team={team}"))
}

fn text(socket: &mut Socket) -> String {
    let (opcode, payload) = socket.recv();
    assert_eq!(opcode, OpCode::Text);
    String::from_utf8(payload).unwrap()
}

fn closed(app: &App, node: usize) -> Value {
    let reply = app.get(node, "/closed");
    assert_eq!(reply.status, 200, "{reply:?}");
    reply.json()
}

fn scenario(app: &mut App) {
    let mut alice = join(app, 0, "alice", "red");
    let mut bob = join(app, 1, "bob", "blue");
    let mut carol = join(app, 0, "carol", "red");

    assert_eq!(bob.ask("who"), r#"["alice","bob","carol"]"#);
    assert_eq!(alice.ask("tags"), r#"["alice","team:red"]"#);

    // A team message reaches only that team's sockets, on either node.
    alice.send(OpCode::Text, b"team red");
    assert_eq!(text(&mut alice), "alice to team red");
    assert_eq!(text(&mut carol), "alice to team red");
    // Bob's next message is the broadcast, so he never heard the team.
    bob.send(OpCode::Text, b"all hi");
    for socket in [&mut alice, &mut bob, &mut carol] {
        assert_eq!(text(socket), "bob: hi");
    }

    // The automatic reply answers without waking the object, and records
    // when it did.
    assert_eq!(carol.ask("ping"), "pong");
    assert_eq!(carol.ask("auto"), "true");
    assert_eq!(bob.ask("auto"), "false");

    // A binary frame stays binary.
    alice.send(OpCode::Binary, &[1, 2, 3, 250]);
    assert_eq!(alice.recv(), (OpCode::Binary, vec![250, 3, 2, 1]));

    // The object closes a socket with its own code and reason.
    carol.send(OpCode::Text, b"bye");
    let (opcode, payload) = carol.recv();
    assert_eq!(opcode, OpCode::Close);
    assert_eq!(u16::from_be_bytes([payload[0], payload[1]]), 4001);
    assert_eq!(&payload[2..], b"bye carol");

    // A client's close reaches `webSocketClose` with its code and reason.
    let mut close = 4002u16.to_be_bytes().to_vec();
    close.extend_from_slice(b"leaving");
    bob.send(OpCode::Close, &close);
    eventually("bob's close", Duration::from_secs(30), || {
        closed(app, 0)
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["user"] == "bob")
            .then_some(())
    });
    let bob_close = closed(app, 1)
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["user"] == "bob")
        .cloned()
        .unwrap();
    assert_eq!(
        bob_close,
        json!({ "user": "bob", "code": 4002, "reason": "leaving" })
    );
    assert_eq!(alice.ask("who"), r#"["alice"]"#);
    drop((alice, bob, carol));

    // A Worker's own socket, with no Durable Object behind it.
    for node in 0..app.nodes() {
        let mut socket = app.websocket(node, "/stateless");
        assert_eq!(socket.ask("hello"), "worker got hello");
    }

    app.crash();
    assert!(closed(app, 0).to_string().contains("leaving"));
    let mut dave = join(app, 1, "dave", "red");
    assert_eq!(dave.ask("tags"), r#"["dave","team:red"]"#);
}
