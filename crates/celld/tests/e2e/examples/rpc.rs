//! `examples/rpc`: JS RPC calls to one Durable Object run one at a time
//! and return the stored count.

use crate::App;
use reqwest::Method;

e2e!("../../examples/rpc");

fn scenario(app: &mut App) {
    let count = |reply: &crate::Reply| {
        assert_eq!(reply.status, 200, "{reply:?}");
        reply.json()["count"].as_u64().expect("a count")
    };
    assert_eq!(count(&app.get(0, "/")), 0);

    let replies = app.send_all((0..20).map(|node| app.request(Method::POST, node, "/")));
    let mut counts: Vec<u64> = replies.iter().map(count).collect();
    counts.sort_unstable();
    assert_eq!(counts, (1..=20).collect::<Vec<_>>());
    assert_eq!(count(&app.get(1, "/")), 20);

    app.crash();
    assert_eq!(count(&app.get(0, "/")), 20);
    assert_eq!(count(&app.send(app.request(Method::POST, 1, "/"))), 21);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn known_bug_rpc_to_a_crashed_owner_is_not_retryable() {
    // Until the dead owner's lease expires, a `fetch()` to its cell fails
    // with a `DurableObjectRoutingError` whose `retryable` is true. An RPC
    // fails instead with a plain "remote RPC transport failed ... Connection
    // refused": main.rs `RemoteRouteRetry` redispatches one refused
    // connection, stops at the second, and nothing tells the caller that
    // the call never ran. D1 and KV calls fail the same way in the crash
    // scenarios. This test asserts the bug; when it fails, the bug is fixed:
    // drop the RPC case from `owner_unreachable` in main.rs and this test.
    let mut app = App::production("../../examples/rpc", crate::Durability::Bucket);
    assert_eq!(app.send(app.request(Method::POST, 0, "/")).status, 200);
    // The app has one cell, and `crash` kills a node that serves a cell, so
    // the dead node owned it.
    app.crash();
    let reply = app
        .runtime
        .block_on(crate::send_once(app.request(Method::POST, 1, "/")));
    let body = reply.text();
    assert!(
        reply.status == 500
            && body.contains("remote RPC transport failed")
            && !body.contains("DurableObjectRoutingError"),
        "the bug changed or is fixed: {reply:?}"
    );
}
