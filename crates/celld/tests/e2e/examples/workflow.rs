//! `examples/workflow`: a Workflow instance fetches a document in one
//! durable step, completes with the step's result, never runs the step
//! again, and waits to retry a step that fails.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::{eventually, App};
use axum::http::StatusCode;
use serde_json::{json, Value};

e2e!("../../examples/workflow");

/// 17 bytes in four lines: the text after the last newline is empty.
const DOCUMENT: &str = "alpha\nbeta\ngamma\n";

fn create(app: &App, node: usize, url: &str) -> String {
    let reply = app.get(node, &format!("/create?url={url}"));
    assert_eq!(reply.status, 200, "{reply:?}");
    reply.json()["id"]
        .as_str()
        .expect("an instance id")
        .to_string()
}

fn status(app: &App, node: usize, id: &str) -> Value {
    let reply = app.get(node, &format!("/status?id={id}"));
    assert_eq!(reply.status, 200, "{reply:?}");
    reply.json()
}

fn scenario(app: &mut App) {
    let fetches = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&fetches);
    let port = app.serve(
        axum::Router::new()
            .route(
                "/doc",
                axum::routing::get(move || async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    DOCUMENT
                }),
            )
            .route(
                "/gone",
                axum::routing::get(|| async { (StatusCode::NOT_FOUND, "gone") }),
            ),
    );

    let reply = app.get(0, "/status");
    assert_eq!(reply.status, 404, "{reply:?}");

    let id = create(app, 1, &format!("http://127.0.0.1:{port}/doc"));
    let done = eventually("the report", Duration::from_secs(60), || {
        let status = status(app, 0, &id);
        (status["status"] == "complete").then_some(status)
    });
    assert_eq!(done["output"], json!({ "bytes": 17, "lines": 4 }));
    assert_eq!(fetches.load(Ordering::SeqCst), 1);

    // A failed step waits for its retry, 10 seconds later by default.
    let failing = create(app, 0, &format!("http://127.0.0.1:{port}/gone"));
    eventually("the retry wait", Duration::from_secs(30), || {
        let status = status(app, 1, &failing);
        assert_ne!(status["status"], "complete", "{status}");
        (status["status"] == "waiting").then_some(())
    });

    // Each instance is a cell, and either node may serve either one; a
    // read of both after the crash takes over the dead node's.
    app.crash();
    let retrying = status(app, 0, &failing);
    assert_ne!(retrying["status"], "complete", "{retrying}");
    let after = status(app, 1, &id);
    assert_eq!(after["status"], "complete", "{after}");
    assert_eq!(after["output"], done["output"]);
    // The node that took the instance over replays it; a step that ran
    // again would fetch within these seconds.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(fetches.load(Ordering::SeqCst), 1, "the step ran once");
}
