//! `examples/hello`: a stateless Worker sees the URL the client sent.

use crate::App;
use reqwest::Method;

e2e!("../../examples/hello");

fn scenario(app: &mut App) {
    for node in 0..app.nodes() {
        // An encoded path segment and a query reach the Worker as sent.
        let path = "/greet/caf%C3%A9?b=2&a=1";
        let reply = app.get(node, path);
        assert_eq!(reply.status, 200, "{reply:?}");
        assert_eq!(
            reply.text(),
            format!("Hello from cells! url={}", app.url(node, path))
        );

        // The handler ignores the method and the body.
        let reply = app.send(app.request(Method::POST, node, "/").body("ignored"));
        assert_eq!(reply.status, 200, "{reply:?}");
        assert_eq!(
            reply.text(),
            format!("Hello from cells! url={}", app.url(node, "/"))
        );
    }
}
