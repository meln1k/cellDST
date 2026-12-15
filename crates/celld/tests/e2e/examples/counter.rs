//! `examples/counter`: each name is its own Durable Object, every node
//! reaches it, concurrent requests to it run one at a time, and an
//! acknowledged increment survives a crash.

use crate::App;
use reqwest::Method;

e2e!("../../examples/counter");

fn increment(app: &App, node: usize, name: &str) -> u64 {
    let reply = app.get(node, &format!("/increment?name={name}"));
    assert_eq!(reply.status, 200, "{reply:?}");
    reply.json()["n"].as_u64().expect("a count")
}

fn scenario(app: &mut App) {
    assert_eq!(increment(app, 0, "alpha"), 1);
    assert_eq!(increment(app, 1, "alpha"), 2);
    assert_eq!(increment(app, 1, "beta"), 1);
    assert_eq!(increment(app, 0, "alpha"), 3);

    // Without `name` the Worker picks "default"; the object sees the URL
    // the client sent, even through another node.
    let reply = app.get(1, "/?tag=x");
    assert_eq!(reply.json()["n"], 1);
    assert_eq!(reply.json()["url"], app.url(1, "/?tag=x"));

    // The `get` and `put` of one request never interleave with another's,
    // so concurrent increments spread over the nodes count 1 to 24 exactly.
    let replies =
        app.send_all((0..24).map(|node| app.request(Method::GET, node, "/increment?name=gamma")));
    let mut counts: Vec<u64> = replies
        .iter()
        .map(|reply| {
            assert_eq!(reply.status, 200, "{reply:?}");
            reply.json()["n"].as_u64().unwrap()
        })
        .collect();
    counts.sort_unstable();
    assert_eq!(counts, (1..=24).collect::<Vec<_>>());

    app.crash();
    assert_eq!(increment(app, 0, "alpha"), 4);
    assert_eq!(increment(app, 1, "beta"), 2);
    assert_eq!(increment(app, 0, "gamma"), 25);
    assert_eq!(app.get(1, "/").json()["n"], 2);
}
