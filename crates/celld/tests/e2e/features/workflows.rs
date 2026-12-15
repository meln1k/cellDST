//! Workflows beyond `examples/workflow`: an instance with a chosen id,
//! `step.sleep` and `step.sleepUntil`, `step.waitForEvent` with an event
//! sent through the binding and one that times out, a step that retries
//! until its source answers, a step that fails the instance, `createBatch`
//! with chosen ids, and `pause`, `resume`, `terminate` and `restart`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::{eventually, App};
use axum::http::StatusCode;
use serde_json::{json, Value};

e2e!("tests/fixtures/features/workflows");

fn create(app: &App, node: usize, params: Value) -> String {
    let params = serde_json::to_string(&params).unwrap();
    let reply = app.send(
        app.request(reqwest::Method::GET, node, "/create")
            .query(&[("params", params)]),
    );
    assert_eq!(reply.status, 200, "{reply:?}");
    reply.json()["id"]
        .as_str()
        .expect("an instance id")
        .to_string()
}

/// Wait until instance `id` reports `status`, and return its status.
fn reaches(app: &App, id: &str, status: &str) -> Value {
    eventually(&format!("{id} {status}"), Duration::from_secs(60), || {
        let current = app.json(1, &format!("/status?id={id}"));
        (current["status"] == status).then_some(current)
    })
}

fn scenario(app: &mut App) {
    // A sleep stops the instance for its duration; this one has the id
    // its creator chose.
    let reply = app.send(
        app.request(reqwest::Method::GET, 0, "/create")
            .query(&[("params", r#"{"mode":"sleep"}"#), ("id", "nap-1")]),
    );
    assert_eq!(reply.json(), json!({ "id": "nap-1" }), "{reply:?}");
    let done = reaches(app, "nap-1", "complete");
    let slept = done["output"]["slept"].as_u64().expect("a duration");
    assert!(slept >= 2000, "slept {slept} ms");
    // `sleepUntil` wakes the instance at its deadline, not before.
    let until = create(app, 1, json!({ "mode": "until" }));
    let late = reaches(app, &until, "complete")["output"]["late"].clone();
    assert!(
        late.as_i64().is_some_and(|late| late >= 0),
        "woke {late} ms late"
    );

    // An instance waits for its event and returns the event's payload.
    let waiter = create(app, 1, json!({ "mode": "event" }));
    reaches(app, &waiter, "waiting");
    let reply = app.get(
        0,
        &format!("/event?id={waiter}&type=approve&payload=%7B%22by%22%3A%22ada%22%7D"),
    );
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(
        reaches(app, &waiter, "complete")["output"],
        json!({ "type": "approve", "payload": { "by": "ada" } })
    );

    // An event that never comes times the wait out, and the instance can
    // catch that.
    let alone = create(app, 0, json!({ "mode": "timeout" }));
    let output = reaches(app, &alone, "complete")["output"].clone();
    assert!(
        output["timedOut"]
            .as_str()
            .is_some_and(|message| message.contains("timed out")),
        "{output}"
    );

    // A step retries until its source answers, and keeps that answer.
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let port = app.serve(axum::Router::new().route(
        "/flaky",
        axum::routing::get(move || async move {
            match counter.fetch_add(1, Ordering::SeqCst) {
                0 | 1 => (StatusCode::SERVICE_UNAVAILABLE, "later"),
                _ => (StatusCode::OK, "third time"),
            }
        }),
    ));
    let url = format!("http://127.0.0.1:{port}/flaky");
    let retried = create(app, 0, json!({ "mode": "retry", "url": url }));
    assert_eq!(
        reaches(app, &retried, "complete")["output"],
        json!("third time")
    );
    assert_eq!(hits.load(Ordering::SeqCst), 3);

    // A step out of retries fails the instance with its error.
    let failed = create(app, 1, json!({ "mode": "fail" }));
    let errored = reaches(app, &failed, "errored");
    assert!(
        errored["error"].to_string().contains("no luck"),
        "{errored}"
    );

    // `createBatch` keeps the chosen ids, and each instance its params.
    let reply = app.get(0, "/batch?ids=batch-a,batch-b");
    assert_eq!(reply.json(), json!(["batch-a", "batch-b"]), "{reply:?}");
    assert_eq!(reaches(app, "batch-a", "complete")["output"], 0);
    assert_eq!(reaches(app, "batch-b", "complete")["output"], 1);

    // Pause, resume, terminate and restart a sleeping instance.
    let long = create(app, 1, json!({ "mode": "long" }));
    reaches(app, &long, "waiting");
    app.json(0, &format!("/pause?id={long}"));
    reaches(app, &long, "paused");
    app.json(1, &format!("/resume?id={long}"));
    reaches(app, &long, "waiting");
    app.json(0, &format!("/terminate?id={long}"));
    reaches(app, &long, "terminated");
    app.json(1, &format!("/restart?id={long}"));
    reaches(app, &long, "waiting");

    app.crash();
    assert_eq!(
        app.json(0, &format!("/status?id={waiter}"))["output"]["payload"],
        json!({ "by": "ada" })
    );
    assert_eq!(
        app.json(1, &format!("/status?id={retried}"))["output"],
        "third time"
    );
    assert_eq!(
        app.json(0, &format!("/status?id={long}"))["status"],
        "waiting"
    );
    // A step that ran again would fetch within its 1 s retry delay.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        3,
        "a finished step never reruns"
    );
}
