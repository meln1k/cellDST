//! `examples/router`: the Worker routes on the raw URL path, so each
//! distinct path, including an encoded one, names its own Durable Object.

use crate::App;
use serde_json::json;

e2e!("../../examples/router");

fn scenario(app: &mut App) {
    let hit = |app: &App, node: usize, path: &str| {
        let reply = app.get(node, path);
        assert_eq!(reply.status, 200, "{path}: {reply:?}");
        reply.json()
    };
    assert_eq!(hit(app, 0, "/"), json!({ "name": "default", "n": 1 }));
    assert_eq!(hit(app, 0, "/alpha"), json!({ "name": "alpha", "n": 1 }));
    assert_eq!(hit(app, 1, "/alpha"), json!({ "name": "alpha", "n": 2 }));
    // The query is not part of the name.
    assert_eq!(
        hit(app, 1, "/alpha?x=1"),
        json!({ "name": "alpha", "n": 3 })
    );
    // `pathname` keeps the trailing slash and the percent-encoding.
    assert_eq!(hit(app, 0, "/alpha/"), json!({ "name": "alpha/", "n": 1 }));
    assert_eq!(
        hit(app, 1, "/caf%C3%A9"),
        json!({ "name": "caf%C3%A9", "n": 1 })
    );

    app.crash();
    assert_eq!(hit(app, 0, "/alpha"), json!({ "name": "alpha", "n": 4 }));
    assert_eq!(hit(app, 1, "/"), json!({ "name": "default", "n": 2 }));
    assert_eq!(
        hit(app, 0, "/caf%C3%A9"),
        json!({ "name": "caf%C3%A9", "n": 2 })
    );
}
