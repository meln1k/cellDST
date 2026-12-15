//! `examples/body`: a Durable Object reads JSON, text, large and streamed
//! request bodies, keeps a running sum, and a failed request leaves the sum
//! alone.

use crate::App;
use reqwest::Method;
use serde_json::json;

e2e!("../../examples/body");

fn scenario(app: &mut App) {
    let post = |app: &App, node: usize, method: Method, path: &str, body: serde_json::Value| {
        let reply = app.send(app.request(method, node, path).json(&body));
        assert_eq!(reply.status, 200, "{reply:?}");
        reply.json()
    };

    assert_eq!(
        post(app, 0, Method::POST, "/acc", json!({ "n": 5 })),
        json!({ "echoed": { "n": 5 }, "sum": 5 })
    );
    assert_eq!(
        post(app, 1, Method::PUT, "/acc", json!({ "n": -2, "tag": "x" })),
        json!({ "echoed": { "n": -2, "tag": "x" }, "sum": 3 })
    );
    // A missing `n` adds nothing, and another path is another object.
    assert_eq!(
        post(app, 0, Method::POST, "/acc", json!({ "note": "no n" }))["sum"],
        3
    );
    assert_eq!(
        post(app, 1, Method::POST, "/other", json!({ "n": 10 }))["sum"],
        10
    );

    // `text()` counts UTF-16 code units: 1000 "é" are 2000 bytes.
    let length = |app: &App, node: usize, method: Method, body: Vec<u8>| {
        let reply = app.send(app.request(method.clone(), node, "/acc").body(body));
        assert_eq!(reply.status, 200, "{reply:?}");
        assert_eq!(reply.json()["method"], method.as_str());
        reply.json()["bodyLen"].as_u64().unwrap()
    };
    assert_eq!(length(app, 0, Method::GET, Vec::new()), 0);
    assert_eq!(
        length(app, 1, Method::DELETE, "é".repeat(1000).into_bytes()),
        1000
    );
    // A body of several MiB, through each node.
    for node in 0..app.nodes() {
        assert_eq!(
            length(app, node, Method::PATCH, crate::text_of_len(3 << 20)),
            3 << 20
        );
    }

    // A chunked body with no length arrives whole.
    let chunks = ["{\"n\"", ": 1", "}"].map(|chunk| Ok::<_, std::io::Error>(chunk.as_bytes()));
    let reply = app.send(
        app.request(Method::POST, 1, "/acc")
            .body(reqwest::Body::wrap_stream(futures_util::stream::iter(
                chunks,
            ))),
    );
    assert_eq!(reply.json(), json!({ "echoed": { "n": 1 }, "sum": 4 }));

    // A body that is not JSON makes the object throw before it writes.
    let reply = app.send(app.request(Method::POST, 0, "/acc").body("not json"));
    assert_eq!(reply.status, 500, "{reply:?}");
    assert_eq!(
        post(app, 0, Method::POST, "/acc", json!({ "n": 0 }))["sum"],
        4
    );

    app.crash();
    assert_eq!(
        post(app, 0, Method::POST, "/acc", json!({ "n": 1 }))["sum"],
        5
    );
    assert_eq!(
        post(app, 1, Method::POST, "/other", json!({ "n": 1 }))["sum"],
        11
    );
}
