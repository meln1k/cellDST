//! `request.signal` aborts when the client disconnects while the response
//! body is still being written by JavaScript, after the handler has
//! returned: from an async handler, from a handler that is not async (as in
//! Cloudflare's example), and from a Durable Object. A body that completes
//! leaves the signal alone.

use std::time::Duration;

use crate::{eventually, App};
use reqwest::Method;
use serde_json::json;

e2e!("tests/fixtures/features/request-signal");

fn scenario(app: &mut App) {
    for node in 0..app.nodes() {
        let events = |tag: &str| app.json(node, &format!("/events?tag={tag}"));
        let complete = format!("complete-{node}");
        let reply = app.get(node, &format!("/complete?tag={complete}"));
        assert_eq!(reply.text(), "line 0\nline 1\nline 2\n");
        eventually("the complete body's end", Duration::from_secs(10), || {
            (events(&complete) == json!(["ended"])).then_some(())
        });

        for path in ["/stream", "/sync", "/do"] {
            let tag = format!("{}-{node}", &path[1..]);
            // Read the first line, then hang up mid-body.
            let request = app.request(Method::GET, node, &format!("{path}?tag={tag}"));
            app.runtime.block_on(async {
                let mut reply = request.send().await.unwrap();
                assert_eq!(reply.status(), 200, "{path}");
                let first = reply.chunk().await.unwrap().unwrap();
                assert!(first.starts_with(b"line 0\n"), "{path}: {first:?}");
            });
            // The writer stops on the abort, so the body never ends.
            eventually(
                &format!("{path}'s signal to abort"),
                Duration::from_secs(10),
                || (events(&tag) == json!(["aborted"])).then_some(()),
            );
        }

        // After the hang-ups above, the completed body's signal has still not
        // aborted.
        assert_eq!(events(&complete), json!(["ended"]));
    }
}
