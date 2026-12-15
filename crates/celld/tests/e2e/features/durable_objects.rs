//! Durable Objects beyond the examples: ids by name and unique id, batched
//! `put`/`get`/`delete`, every `list` option, structured-clone values,
//! transactions that commit and roll back, SQL cursors, the synchronous
//! `kv` API, alarm deletion, `sync()`, `deleteAll()`, a constructor behind
//! `blockConcurrencyWhile()`, `ctx.waitUntil()` and `ctx.abort()`.

use std::time::Duration;

use crate::{eventually, App};
use reqwest::Method;
use serde_json::{json, Value};

e2e!("tests/fixtures/features/durable-objects");

fn list(app: &App, node: usize, query: &str) -> Value {
    app.json(node, &format!("/list?name=lists&{query}"))
}

fn scenario(app: &mut App) {
    // A name reaches one object from every node, and keeps its name.
    let named = app.json(0, "/identity?name=alpha");
    assert_eq!(named["name"], "alpha");
    assert_eq!(app.json(1, "/identity?name=alpha"), named);
    let id = named["id"].as_str().unwrap();
    assert_eq!(id.len(), 64, "{named}");
    // `idFromString` of that id reaches the same object.
    assert_eq!(app.json(1, &format!("/identity?id={id}"))["id"], id);
    // A unique id is another object, reachable through its string.
    let unique = app.json(0, "/unique")["id"].as_str().unwrap().to_string();
    assert_ne!(unique, id);
    let reply = app.send(
        app.request(Method::POST, 1, &format!("/put-many?id={unique}"))
            .body(r#"{"k":"unique"}"#),
    );
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(
        app.json(0, &format!("/get-many?id={unique}&keys=k")),
        json!({ "k": "unique" })
    );
    assert_eq!(app.json(1, "/get-many?name=alpha&keys=k"), json!({}));
    // What a name writes, its id reads.
    let reply = app.send(
        app.request(Method::POST, 0, "/put-many?name=alpha")
            .body(r#"{"k":"named"}"#),
    );
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(
        app.json(1, &format!("/get-many?id={id}&keys=k")),
        json!({ "k": "named" })
    );

    // Batched writes, then every list option. The constructor stored
    // `starts`, which sorts last.
    let reply = app.send(
        app.request(Method::POST, 0, "/put-many?name=lists")
            .body(r#"{"a":1,"b/1":2,"b/2":3,"b/3":4,"c":5}"#),
    );
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(
        app.json(1, "/get-many?name=lists&keys=a,c,missing"),
        json!({ "a": 1, "c": 5 })
    );
    assert_eq!(list(app, 0, "prefix=b/"), json!(["b/1", "b/2", "b/3"]));
    assert_eq!(list(app, 1, "start=b/2&end=c"), json!(["b/2", "b/3"]));
    assert_eq!(
        list(app, 0, "startAfter=b/2"),
        json!(["b/3", "c", "starts"])
    );
    assert_eq!(list(app, 1, "reverse=1&limit=2"), json!(["starts", "c"]));
    assert_eq!(
        app.json(0, "/delete-many?name=lists&keys=a,c,missing"),
        json!(2)
    );
    assert_eq!(list(app, 1, ""), json!(["b/1", "b/2", "b/3", "starts"]));

    assert_eq!(
        app.json(0, "/values?name=beta"),
        json!({
            "date": 86_400_000,
            "map": 1,
            "set": [1, 2],
            "big": "1180591620717411303424",
            "bytes": [1, 2, 3],
        })
    );
    assert_eq!(
        app.json(1, "/transaction?name=beta"),
        json!({ "kept": 100, "after": 70, "rolledBack": 0 })
    );
    assert_eq!(
        app.json(0, "/sql?name=beta"),
        json!({
            "written": 3,
            "columns": ["id", "label"],
            "raw": [[1, "a"], [2, "b"], [3, "c"]],
            "read": 3,
            "one": { "label": "b" },
            "size": true,
        })
    );
    assert_eq!(
        app.json(1, "/kv?name=beta"),
        json!({ "get": 2, "asyncGet": 2, "list": [["sync/b", 2]] })
    );
    assert_eq!(
        app.json(0, "/alarm?name=beta"),
        json!({ "armed": true, "after": null })
    );
    assert_eq!(app.json(1, "/sync?name=beta&value=proven"), json!("proven"));

    // `deleteAll` empties the key-value store, and the constructor's own
    // count of starts is gone with it.
    assert_eq!(app.json(0, "/delete-all?name=gamma"), json!([]));

    let beta = app.json(1, "/identity?name=beta")["id"]
        .as_str()
        .unwrap()
        .to_string();
    // `waitUntil` work lands after the response.
    assert_eq!(app.json(1, "/later?name=delta"), Value::Null);
    eventually("the waitUntil write", Duration::from_secs(10), || {
        (app.json(0, "/get-many?name=delta&keys=later") == json!({ "later": "done" })).then_some(())
    });
    // `abort` fails the call that ran it and starts the object again.
    let starts = app.json(0, "/starts?name=delta").as_u64().unwrap();
    let aborted = app.json(1, "/abort?name=delta");
    assert!(
        aborted["aborted"]
            .as_str()
            .is_some_and(|message| message.contains("reset by the test")),
        "{aborted}"
    );
    assert_eq!(app.json(0, "/starts?name=delta"), json!(starts + 1));

    app.crash_owner(&format!("Store:{beta}"));
    assert_eq!(list(app, 0, ""), json!(["b/1", "b/2", "b/3", "starts"]));
    assert_eq!(
        app.json(1, "/get-many?name=beta&keys=balance,synced"),
        json!({ "balance": 70, "synced": "proven" })
    );
    // `beta`'s node died, so the object started again, and its
    // constructor counted the start before any event ran.
    assert!(app.json(0, "/starts?name=beta").as_u64().unwrap() >= 2);
}

#[test]
fn known_bug_an_rpc_target_from_a_durable_object_fails() {
    // A Durable Object's RPC method that returns an `RpcTarget` works on
    // Cloudflare, and between a Worker's own entrypoints on celld
    // (`features/workers`). From a Durable Object, which runs in another
    // isolate than its caller, harness.js refuses the stub: "RPC stubs
    // cannot cross isolate boundaries yet." This test asserts the bug; when
    // it fails, the bug is fixed: expect `{ "total": 7, "stored": 7 }` and
    // move the call into `scenario`.
    let app = App::dev("tests/fixtures/features/durable-objects");
    let reply = app.get(0, "/ledger?name=delta");
    assert!(
        reply.status == 500
            && reply
                .text()
                .contains("RPC stubs cannot cross isolate boundaries"),
        "the bug changed or is fixed: {reply:?}"
    );
}
