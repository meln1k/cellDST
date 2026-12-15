//! Queues beyond `examples/queues`: each content type arrives as its type,
//! `sendBatch` delivers every message, `delaySeconds` holds a message back,
//! `retryAll` redelivers a batch with the same message ids before `ackAll`
//! settles it, a message's own `retry({ delaySeconds })` and `ack()` across
//! a crash, and, on production nodes, `celld queue` pausing and resuming
//! delivery.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::{eventually, App};
use serde_json::{json, Value};

e2e!("tests/fixtures/features/queues");

/// Every delivery the consumer logged so far, oldest first.
fn deliveries(app: &App) -> Vec<Value> {
    app.console()
        .iter()
        .filter_map(|line| {
            let delivery = line.strip_prefix("delivery ")?;
            Some(serde_json::from_str(delivery).unwrap_or_else(|error| {
                panic!("a delivery line that is not JSON ({error}): {line}")
            }))
        })
        .collect()
}

/// The deliveries on `queue` whose body passes `keep`.
fn on(app: &App, queue: &str, keep: impl Fn(&Value) -> bool) -> Vec<Value> {
    deliveries(app)
        .into_iter()
        .filter(|delivery| delivery["queue"] == queue && keep(&delivery["body"]))
        .collect()
}

fn delayed(body: &Value) -> bool {
    body["kind"] == "delayed"
}

fn send(app: &App, node: usize, path: &str) {
    let reply = app.get(node, path);
    assert_eq!(reply.status, 204, "{path}: {reply:?}");
}

fn scenario(app: &mut App) {
    // Every content type arrives as the type it was sent as.
    send(app, 0, "/types?tag=types");
    let types = eventually("four deliveries", Duration::from_secs(60), || {
        let found = on(app, "features-types", |body| !delayed(body));
        (found.len() >= 4).then_some(found)
    });
    let mut bodies: Vec<Value> = types
        .iter()
        .map(|delivery| delivery["body"].clone())
        .collect();
    bodies.sort_by_key(|body| body.to_string());
    assert_eq!(
        bodies,
        [
            json!("types text"),
            json!({ "bytes": [1, 2, 3] }),
            json!({ "kind": "json", "tag": "types" }),
            json!({ "kind": "v8", "tag": "types", "when": 0 }),
        ]
    );
    for delivery in &types {
        assert_eq!(delivery["attempts"], 1, "{delivery}");
        assert_eq!(delivery["timestamp"], true);
    }

    // A delayed message arrives no earlier than its delay.
    send(app, 1, "/delayed?tag=late");
    let late = eventually("the delayed message", Duration::from_secs(60), || {
        on(app, "features-types", delayed).into_iter().next()
    });
    let waited = late["at"].as_u64().unwrap() - late["body"]["sent"].as_u64().unwrap();
    assert!(waited >= 3000, "delivered {waited} ms after the send");

    // `retryAll` redelivers the whole batch with the same ids and one more
    // attempt; `ackAll` then settles it, so nothing comes a third time.
    send(app, 0, "/batch?tag=batch");
    let batch = eventually("each message twice", Duration::from_secs(60), || {
        let found = on(app, "features-batch", |_| true);
        (found.len() >= 6).then_some(found)
    });
    let mut attempts: BTreeMap<u64, (String, Vec<u64>)> = BTreeMap::new();
    for delivery in &batch {
        let entry = attempts
            .entry(delivery["body"]["n"].as_u64().unwrap())
            .or_insert_with(|| (delivery["id"].as_str().unwrap().to_string(), Vec::new()));
        assert_eq!(entry.0, delivery["id"].as_str().unwrap(), "a stable id");
        entry.1.push(delivery["attempts"].as_u64().unwrap());
    }
    assert_eq!(attempts.keys().copied().collect::<Vec<_>>(), [0, 1, 2]);
    for (n, (_, seen)) in &attempts {
        assert_eq!(seen, &[1, 2], "message {n}");
    }
    // A batch `ackAll` did not settle would come back within the queue's
    // retry delay, shorter than this.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        on(app, "features-batch", |_| true).len(),
        6,
        "ackAll settled the batch"
    );

    if app.on_production() {
        // A paused queue keeps what producers send and delivers it on
        // resume.
        app.run_cli(&["queue", "pause", "features-types"]);
        send(app, 0, "/types?tag=paused");
        let peeked = app.run_cli(&["queue", "peek", "features-types"]);
        assert!(peeked.contains("v8"), "{peeked}");
        // Three of the four messages carry the tag; the bytes do not.
        let paused = |body: &Value| body.to_string().contains("paused");
        // Delivery takes a second when the queue runs.
        std::thread::sleep(Duration::from_secs(3));
        assert_eq!(on(app, "features-types", paused).len(), 0);
        app.run_cli(&["queue", "resume", "features-types"]);
        eventually("the paused messages", Duration::from_secs(60), || {
            (on(app, "features-types", paused).len() == 3).then_some(())
        });
    }

    // Each message settles on its own: `ack()` keeps a message from coming
    // back, and `retry({ delaySeconds: 2 })` brings one back that much
    // later.
    let before = app.cells();
    send(app, 1, "/each?tag=each");
    // The node that serves the queue crashes between each message's first
    // delivery and its retry; the acknowledgements settle first. The queue
    // is the cell its first send started.
    eventually("four first deliveries", Duration::from_secs(60), || {
        (on(app, "features-each", |_| true).len() >= 4).then_some(())
    });
    std::thread::sleep(Duration::from_millis(500));
    let started: Vec<String> = app
        .cells()
        .into_iter()
        .filter(|cell| !before.contains(cell))
        .collect();
    assert_eq!(
        started.len(),
        usize::from(app.on_production()),
        "{started:?}"
    );
    app.crash_owner(started.first().map_or("", String::as_str));
    let each = eventually("six deliveries", Duration::from_secs(90), || {
        let found = on(app, "features-each", |_| true);
        (found.len() >= 6).then_some(found)
    });
    let mut seen: BTreeMap<u64, Vec<(u64, u64)>> = BTreeMap::new();
    for delivery in &each {
        seen.entry(delivery["body"]["n"].as_u64().unwrap())
            .or_default()
            .push((
                delivery["attempts"].as_u64().unwrap(),
                delivery["at"].as_u64().unwrap(),
            ));
    }
    for n in [0, 2] {
        assert_eq!(seen[&n].len(), 1, "message {n}: {seen:?}");
    }
    for n in [1, 3] {
        let attempts: Vec<u64> = seen[&n].iter().map(|(attempts, _)| *attempts).collect();
        assert_eq!(attempts, [1, 2], "message {n}");
        let waited = seen[&n][1].1 - seen[&n][0].1;
        assert!(waited >= 2000, "message {n} came back after {waited} ms");
    }
}
