//! `examples/d1`: a guestbook on a D1 database binds values as data, gives
//! each entry its own id under concurrency, rolls back a failed insert, and
//! keeps every entry through a crash.

use std::time::Duration;

use crate::App;
use reqwest::Method;
use serde_json::json;

e2e!("../../examples/d1");

fn sign(app: &App, node: usize, name: &str, message: &str) -> u64 {
    let reply = app.send(
        app.request(Method::POST, node, "/")
            .json(&json!({ "name": name, "message": message })),
    );
    assert_eq!(reply.status, 201, "{reply:?}");
    assert_eq!(reply.json()["changes"], 1);
    reply.json()["id"].as_u64().expect("an id")
}

fn count(app: &App, node: usize) -> u64 {
    let reply = app.get(node, "/count");
    assert_eq!(reply.status, 200, "{reply:?}");
    reply.json()["count"].as_u64().expect("a count")
}

fn scenario(app: &mut App) {
    assert_eq!(count(app, 0), 0);

    // A bound value is data, never SQL.
    let entries = [
        ("Ada", "first"),
        ("Bob", "Robert'); DROP TABLE entries;--"),
        ("Zoë", "🙂"),
    ];
    for (index, (name, message)) in entries.iter().enumerate() {
        assert_eq!(sign(app, index, name, message), index as u64 + 1);
        // `at` comes from Date.now(), so the next entry sorts after this one.
        std::thread::sleep(Duration::from_millis(20));
    }
    let reply = app.get(1, "/");
    assert_eq!(reply.status, 200, "{reply:?}");
    let book = reply.json();
    assert_eq!(book["count"], 3);
    let newest_first: Vec<(&str, &str)> = book["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["name"].as_str().unwrap(),
                entry["message"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        newest_first,
        entries.iter().rev().copied().collect::<Vec<_>>()
    );

    // An insert that violates NOT NULL fails and writes nothing.
    let reply = app.send(
        app.request(Method::POST, 0, "/")
            .json(&json!({ "name": "x" })),
    );
    assert_eq!(reply.status, 500, "{reply:?}");
    assert_eq!(count(app, 1), 3);

    // Concurrent inserts, spread over the nodes, take distinct ids.
    let replies = app.send_all((0..22).map(|node| {
        app.request(Method::POST, node, "/")
            .json(&json!({ "name": format!("guest {node}"), "message": "hi" }))
    }));
    let mut ids: Vec<u64> = replies
        .iter()
        .map(|reply| {
            assert_eq!(reply.status, 201, "{reply:?}");
            reply.json()["id"].as_u64().unwrap()
        })
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, (4..=25).collect::<Vec<_>>());

    // The page holds the 20 newest of 25.
    let book = app.get(0, "/").json();
    assert_eq!(book["count"], 25);
    let page = book["entries"].as_array().unwrap();
    assert_eq!(page.len(), 20);
    let times: Vec<u64> = page
        .iter()
        .map(|entry| entry["at"].as_u64().unwrap())
        .collect();
    assert!(
        times.windows(2).all(|pair| pair[0] >= pair[1]),
        "newest first: {times:?}"
    );
    assert!(
        !page.iter().any(|entry| entry["name"] == "Ada"),
        "the oldest entry is past the page"
    );

    app.crash();
    assert_eq!(count(app, 0), 25);
    assert_eq!(sign(app, 1, "after", "the crash"), 26);
}
