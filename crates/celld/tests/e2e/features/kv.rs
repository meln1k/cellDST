//! KV beyond `examples/kv`: every value type in and out, metadata, bulk
//! reads, expiration by TTL and by time, prefix listing with cursors, two
//! namespaces that never share a key, and, on production nodes, the
//! `celld kv` CLI.

use crate::App;
use reqwest::Method;
use serde_json::json;

e2e!("tests/fixtures/features/kv");

fn put(app: &App, node: usize, query: &str, body: impl Into<reqwest::Body>) {
    let reply = app.send(
        app.request(Method::PUT, node, &format!("/put?{query}"))
            .body(body),
    );
    assert_eq!(reply.status, 204, "put {query}: {reply:?}");
}

fn scenario(app: &mut App) {
    // Text, JSON, bytes and a streamed body, each read back as every type.
    put(app, 0, "key=text", "žluť 🐎");
    assert_eq!(app.get(1, "/get?key=text").text(), "žluť 🐎");
    put(app, 1, "key=doc", r#"{"a":[1,2],"b":null}"#);
    assert_eq!(
        app.json(0, "/get?key=doc&type=json"),
        json!({ "value": { "a": [1, 2], "b": null } })
    );
    let bytes: Vec<u8> = (0..=255u8).collect();
    put(app, 0, "key=bytes&as=bytes", bytes.clone());
    for (node, type_, class) in [
        (1, "arrayBuffer", "ArrayBuffer"),
        (0, "stream", "ReadableStream"),
    ] {
        let reply = app.get(node, &format!("/get?key=bytes&type={type_}"));
        assert_eq!(reply.status, 200, "{reply:?}");
        assert_eq!(reply.header("x-type"), Some(class));
        assert_eq!(reply.body, bytes, "{type_}");
    }
    let chunks = ["str", "eamed"].map(|chunk| Ok::<_, std::io::Error>(chunk.as_bytes()));
    put(
        app,
        1,
        "key=streamed&as=stream",
        reqwest::Body::wrap_stream(futures_util::stream::iter(chunks)),
    );
    assert_eq!(app.get(0, "/get?key=streamed").text(), "streamed");

    // Metadata travels with the value, and an overwrite without metadata
    // drops it.
    put(
        app,
        0,
        "key=meta&metadata=%7B%22owner%22%3A%22ada%22%7D",
        "1",
    );
    assert_eq!(
        app.json(1, "/meta?key=meta"),
        json!({ "value": 1, "metadata": { "owner": "ada" } })
    );
    put(app, 1, "key=meta", "2");
    assert_eq!(
        app.json(0, "/meta?key=meta"),
        json!({ "value": 2, "metadata": null })
    );

    // A bulk get answers a Map with null for a missing key.
    assert_eq!(
        app.json(1, "/bulk?keys=text,missing,streamed"),
        json!({
            "map": true,
            "entries": { "text": "žluť 🐎", "missing": null, "streamed": "streamed" },
        })
    );
    assert_eq!(
        app.json(0, "/bulk-meta?keys=meta,missing"),
        json!({
            "meta": { "value": "2", "metadata": null },
            "missing": { "value": null, "metadata": null },
        })
    );

    // A list pages a prefix in byte order, and the cursor resumes after the
    // last key it returned.
    for index in 0..5 {
        put(
            app,
            index,
            &format!("key=user/{index}&metadata=%7B%22n%22%3A{index}%7D"),
            "u",
        );
    }
    put(app, 0, "key=users", "not under user/");
    let first = app.json(1, "/list?prefix=user/&limit=3");
    assert_eq!(first["list_complete"], false, "{first}");
    assert_eq!(
        first["keys"],
        json!([
            { "name": "user/0", "metadata": { "n": 0 } },
            { "name": "user/1", "metadata": { "n": 1 } },
            { "name": "user/2", "metadata": { "n": 2 } },
        ])
    );
    let cursor = first["cursor"].as_str().expect("a cursor");
    let rest = app.json(0, &format!("/list?prefix=user/&limit=3&cursor={cursor}"));
    assert_eq!(rest["list_complete"], true, "{rest}");
    let names: Vec<&str> = rest["keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|key| key["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["user/3", "user/4"]);

    // An expiring key lists its expiration in seconds; 60 s is the minimum.
    let before = crate::now_ms() / 1000;
    put(app, 1, "key=session&ttl=60", "token");
    let listed = app.json(0, "/list?prefix=session");
    let expiration = listed["keys"][0]["expiration"]
        .as_u64()
        .expect("an expiration");
    assert!(
        (before + 60..=crate::now_ms() / 1000 + 60).contains(&expiration),
        "{listed}"
    );
    assert_eq!(app.get(1, "/get?key=session").text(), "token");
    // An absolute expiration lists as given.
    let at = crate::now_ms() / 1000 + 3600;
    put(app, 0, &format!("key=dated&expiration={at}"), "until then");
    assert_eq!(
        app.json(1, "/list?prefix=dated")["keys"][0]["expiration"],
        at
    );
    assert_eq!(app.get(0, "/get?key=dated").text(), "until then");

    // Two namespaces never share a key.
    put(app, 0, "key=text&ns=other", "other namespace");
    assert_eq!(app.get(1, "/get?key=text").text(), "žluť 🐎");
    assert_eq!(
        app.get(0, "/get?key=text&ns=other").text(),
        "other namespace"
    );
    assert_eq!(app.get(1, "/get?key=doc&ns=other").status, 404);

    let reply = app.get(1, "/delete?key=text");
    assert_eq!(reply.status, 204, "{reply:?}");
    assert_eq!(app.get(0, "/get?key=text").status, 404);
    assert_eq!(
        app.get(1, "/get?key=text&ns=other").text(),
        "other namespace"
    );

    if app.on_production() {
        // The CLI reads what the Worker wrote, byte for byte, and the
        // Worker reads what the CLI wrote, metadata included.
        assert_eq!(
            app.run_cli(&["kv", "get", "features-main", "session"]),
            "token"
        );
        let output = app
            .cli()
            .args(["kv", "get", "features-main", "bytes"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, bytes);
        app.run_cli(&[
            "kv",
            "put",
            "features-main",
            "cli/greeting",
            "\"from the CLI\"",
            "--metadata",
            r#"{"by":"cli"}"#,
        ]);
        assert_eq!(
            app.json(1, "/meta?key=cli/greeting"),
            json!({ "value": "from the CLI", "metadata": { "by": "cli" } })
        );
        let listed = app.run_cli(&["kv", "list", "features-main", "--prefix", "cli/"]);
        assert!(listed.contains("cli/greeting"), "{listed}");
        app.run_cli(&["kv", "delete", "features-main", "cli/greeting"]);
        assert_eq!(app.get(0, "/get?key=cli/greeting").status, 404);
    }

    app.crash();
    assert_eq!(
        app.json(0, "/bulk-meta?keys=user/3"),
        json!({ "user/3": { "value": "u", "metadata": { "n": 3 } } })
    );
    assert_eq!(app.get(1, "/get?key=bytes&type=arrayBuffer").body, bytes);
    assert_eq!(app.get(0, "/get?key=session").text(), "token");
}
