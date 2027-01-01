//! Dynamic Workers and facets beyond `examples/dynamic-worker-tails` and
//! `examples/facets`: anonymous `load()`, `get()` by id with a relative
//! import, a named entrypoint with props over RPC, `globalOutbound: null`
//! against the default network access, every name a non-main module imports
//! from `cloudflare:workers`, a loaded Worker's env and a Durable Object
//! binding read at module scope, `dispose()`, and facets from `ctx.exports`
//! with props, `abort` and `delete`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::App;
use serde_json::{json, Value};

e2e!("tests/fixtures/features/loader");

fn facet(app: &App, node: usize, path: &str, name: &str) -> crate::Reply {
    app.get(node, &format!("{path}?facet={name}"))
}

fn notebook(app: &App, node: usize, path: &str, name: &str) -> Value {
    let reply = facet(app, node, path, name);
    assert_eq!(reply.status, 200, "{path} {name}: {reply:?}");
    reply.json()
}

fn scenario(app: &mut App) {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let port = app.serve(axum::Router::new().route(
        "/",
        axum::routing::get(move || async move {
            counter.fetch_add(1, Ordering::SeqCst);
            "reached"
        }),
    ));
    let target = format!("target=http://127.0.0.1:{port}/");
    for node in 0..app.nodes() {
        assert_eq!(app.get(node, "/anonymous").text(), "LOADED ANONYMOUS");
        assert_eq!(app.get(node, "/named").text(), "LOADED NAMED");
        assert_eq!(app.get(node, "/greet").text(), "HEJ, FACET");
        // `globalOutbound: null` takes `fetch()` away from loaded code, and
        // the request never leaves the node.
        assert_eq!(
            app.get(node, &format!("/outbound?{target}")).text(),
            "blocked"
        );
    }
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    // Without it, the same code reaches the server.
    assert_eq!(
        app.get(0, &format!("/outbound-open?{target}")).text(),
        "fetched 200"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    // A module that is not the main module sees every name it imports from
    // `cloudflare:workers` (denoland/celld#304).
    for (index, bundle) in ["sibling", "siblings", "namespace"].into_iter().enumerate() {
        let reply = app.get(index % app.nodes(), &format!("/imports?bundle={bundle}"));
        assert_eq!(
            (reply.status, reply.text()),
            (200, r#"["function","function","object"]"#.to_string()),
            "{bundle}"
        );
    }
    // A Durable Object binding read at module scope is the handler's, and a
    // loaded Worker reads its own env there (meln1k/cellDST#165).
    for node in 0..app.nodes() {
        assert_eq!(app.json(node, "/module-do"), json!(true));
        assert_eq!(
            app.json(node, "/module-env"),
            json!(["module scope", "module scope"])
        );
    }
    let reply = app.get(0, "/dispose");
    assert_eq!(
        reply.json(),
        json!({
            "before": "LOADED DISPOSABLE",
            "after": "disposed",
            "again": "LOADED AGAIN",
        }),
        "{reply:?}"
    );

    // Each facet keeps its own database and its props.
    assert_eq!(
        notebook(app, 0, "/add", "a"),
        json!({ "n": 1, "owner": "a", "calls": 1 })
    );
    assert_eq!(
        notebook(app, 1, "/add", "a"),
        json!({ "n": 2, "owner": "a", "calls": 2 })
    );
    assert_eq!(
        notebook(app, 0, "/add", "b"),
        json!({ "n": 1, "owner": "b", "calls": 1 })
    );

    // `abort` stops a facet, so a new instance answers next, and keeps its
    // database; `delete` removes the database too.
    assert_eq!(notebook(app, 1, "/abort", "a"), json!(true));
    assert_eq!(
        notebook(app, 0, "/read", "a"),
        json!({ "n": 2, "owner": "a", "calls": 1 })
    );
    assert_eq!(notebook(app, 1, "/delete", "b"), json!(true));
    assert_eq!(
        notebook(app, 0, "/read", "b"),
        json!({ "n": 0, "owner": "b", "calls": 1 })
    );

    app.crash();
    assert_eq!(notebook(app, 1, "/add", "a")["n"], 3);
    assert_eq!(app.get(0, "/greet").text(), "HEJ, FACET");
}
