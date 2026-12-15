//! `examples/webapi`: `URL`, `URLSearchParams`, `TextEncoder`, `btoa`,
//! `atob` and `Headers` give the results the Web Platform defines.

use crate::App;
use serde_json::json;

e2e!("../../examples/webapi");

fn scenario(app: &mut App) {
    for node in 0..app.nodes() {
        // A repeated parameter: `get` returns the first value, decoded.
        let reply = app.get(node, "/a/b%20c?foo=bar%20baz&foo=second&x=1");
        assert_eq!(reply.status, 200, "{reply:?}");
        assert_eq!(
            reply.json(),
            json!({
                "pathname": "/a/b%20c",
                "search": "?foo=bar%20baz&foo=second&x=1",
                "query_foo": "bar baz",
                "encoded_len": 5,
                "b64": "aGVsbG8=",
                "back": "hello",
                // `Headers.get` joins a repeated header with ", ".
                "header": "1, 2",
                "protocol": "http:",
                "host": format!("127.0.0.1:{}", app.port(node)),
            })
        );

        let reply = app.get(node, "/");
        assert_eq!(reply.json()["search"], "");
        assert_eq!(reply.json()["query_foo"], serde_json::Value::Null);
    }
}
