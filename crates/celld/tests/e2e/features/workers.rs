//! The Workers runtime beyond `examples/hello` and `examples/webapi`:
//! string `vars` (the only kind celld deploys), service bindings to a
//! named entrypoint with JS RPC and an `RpcTarget`, `ctx.waitUntil`, Web
//! Crypto, streamed and compressed bodies, HTMLRewriter, the always-miss
//! cache, Node.js built-ins, form data, redirects, repeated headers, TCP
//! sockets, EventSource, MessageChannel, a wasm module, timers and
//! `scheduler.wait`, `TextDecoderStream`, and bindings read from
//! `cloudflare:workers` at module scope.

use std::io::Write;
use std::time::Duration;

use crate::{eventually, App};
use reqwest::Method;
use serde_json::json;

e2e!("tests/fixtures/features/workers");

fn scenario(app: &mut App) {
    for node in 0..app.nodes() {
        assert_eq!(
            app.json(node, "/vars"),
            json!({ "greeting": "hej", "empty": "" })
        );
        assert_eq!(
            app.json(node, "/service"),
            json!({
                "fetch": "inner ?x=1",
                "entrypointFetch": "math saw /m",
                "add": 5,
                // The RpcTarget keeps its state across calls on one stub.
                "tally": 7,
            })
        );
    }

    // `import { env } from "cloudflare:workers"` holds the bindings while the
    // module evaluates, and is the handler's env (meln1k/cellDST#165).
    assert_eq!(
        app.json(0, "/module-env?key=module"),
        json!({ "same": true, "add": 5, "stored": "hej" })
    );
    assert_eq!(app.json(1, "/kv?key=module"), "hej");

    // `waitUntil` work finishes after the response, here on another node's
    // read.
    assert_eq!(
        app.json(0, "/wait-until?key=late"),
        json!({ "immediate": null })
    );
    eventually("the waitUntil write", Duration::from_secs(10), || {
        (app.json(1, "/kv?key=late") == "done").then_some(())
    });

    // Expected values from Python's hashlib and hmac.
    assert_eq!(
        app.json(1, "/crypto"),
        json!({
            "digest": "57104c57fbe0d1c944620f06ca6f5f1e26fc87025ad368e9327743b8975e4d49",
            "hmac": "8c6982cc23879933ddaa78b071adc0a69ff4cb5b05c11530c6033675b2643444",
            "hmacVerifies": true,
            "ed25519Verifies": true,
            "aesRoundTrip": "cells",
            "uuid": true,
        })
    );

    let reply = app.get(0, "/stream");
    assert_eq!(
        (reply.status, reply.text()),
        (200, "ONE TWO THREE".to_string())
    );

    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all("žluť ".repeat(1000).as_bytes()).unwrap();
    let reply = app.send(
        app.request(Method::POST, 1, "/compress")
            .body(gzip.finish().unwrap()),
    );
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(reply.text(), "žluť ".repeat(1000));

    let reply = app.get(0, "/rewrite");
    assert_eq!(
        reply.text(),
        r#"<h1 data-by="celld">Rewritten</h1><a href="https://example.com/x">link</a>"#
    );

    // celld's cache never stores: `match` misses and `delete` finds nothing.
    assert_eq!(
        app.json(1, "/cache"),
        json!({ "missed": true, "deleted": false })
    );

    assert_eq!(
        app.json(0, "/node"),
        json!({
            "base64": "Y2VsbHM=",
            "sha1": "d656ba4ff3a534c7097e0a95d3785a0bdae0c7ba",
            "join": "/a/c/d.txt",
            "heard": 42,
        })
    );

    let form: String = [("name", "Zoë"), ("tag", "a"), ("tag", "b")]
        .iter()
        .map(|(name, value)| {
            format!("--XB\r\ncontent-disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n")
        })
        .chain(["--XB--\r\n".to_string()])
        .collect();
    let reply = app.send(
        app.request(Method::POST, 1, "/form")
            .header("content-type", "multipart/form-data; boundary=XB")
            .body(form),
    );
    assert_eq!(
        reply.json(),
        json!({ "name": "Zoë", "tags": ["a", "b"] }),
        "{reply:?}"
    );
    let reply = app.send(
        app.request(Method::POST, 0, "/form")
            .form(&[("name", "url encoded"), ("tag", "c")]),
    );
    assert_eq!(
        reply.json(),
        json!({ "name": "url encoded", "tags": ["c"] })
    );

    let reply = app.get(1, "/redirect");
    assert_eq!(reply.status, 302, "{reply:?}");
    assert_eq!(reply.header("location"), Some(app.url(1, "/vars").as_str()));

    let reply = app.send(
        app.request(Method::GET, 0, "/headers")
            .header("x-in", "echoed"),
    );
    let cookies: Vec<&str> = reply
        .headers
        .get_all("set-cookie")
        .iter()
        .map(|value| value.to_str().unwrap())
        .collect();
    assert_eq!(cookies, ["a=1; Path=/", "b=2; Path=/"]);
    assert_eq!(reply.header("x-echo"), Some("echoed"));

    // `connect()` reaches a TCP server, which answers one line and closes.
    let listener = app
        .runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let tcp = listener.local_addr().unwrap().port();
    app.runtime.spawn(async move {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                let answer = format!("{} back\n", line.trim_end().to_uppercase());
                stream.get_mut().write_all(answer.as_bytes()).await.unwrap();
            });
        }
    });
    for node in 0..app.nodes() {
        assert_eq!(
            app.json(node, &format!("/tcp?port={tcp}")),
            json!({ "reply": "PING back\n" })
        );
    }

    // An EventSource reads every event of a stream, named ones too.
    let events = app.serve(axum::Router::new().route(
        "/events",
        axum::routing::get(|| async {
            (
                [("content-type", "text/event-stream")],
                "data: one\n\ndata: two\ndata: lines\n\nevent: done\ndata: end\n\n",
            )
        }),
    ));
    assert_eq!(
        app.json(1, &format!("/events?url=http://127.0.0.1:{events}/events")),
        json!([
            ["message", "one"],
            ["message", "two\nlines"],
            ["done", "end"]
        ])
    );

    // A MessageChannel's port delivers a structured clone.
    assert_eq!(
        app.json(0, "/channel"),
        json!({ "list": [1, 2], "cloned": true })
    );
    assert_eq!(app.json(1, "/wasm"), json!(42));
    // A cleared timeout never runs; an interval runs until it is cleared.
    assert_eq!(
        app.json(0, "/timers"),
        json!(["tick 1", "tick 2", "tick 3", "waited"])
    );
    assert_eq!(app.json(1, "/decode"), json!("žluť kůň"));

    // A write acknowledged before a crash is still there, and the Worker
    // serves on.
    app.crash();
    assert_eq!(app.json(0, "/kv?key=late"), "done");
    assert_eq!(app.json(0, "/wasm"), json!(42));
}
