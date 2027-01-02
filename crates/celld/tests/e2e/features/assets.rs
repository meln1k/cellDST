//! Static assets with a Worker, beyond the asset-only
//! `examples/static-assets`: `run_worker_first` patterns with an exclusion,
//! the `ASSETS` binding, the single-page-application fallback for a
//! navigation, a `_redirects` rewrite and redirect, a `_headers` rule on a
//! subtree, HTML handling, and the Worker answering every other miss.

use crate::App;
use reqwest::Method;
use serde_json::json;

e2e!("tests/fixtures/features/assets");

const INDEX: &str = "<!doctype html><title>app</title><div id=\"app\"></div>\n";
const GUIDE: &str = "<p>guide</p>\n";

fn scenario(app: &mut App) {
    for node in 0..app.nodes() {
        let reply = app.get(node, "/");
        assert_eq!((reply.status, reply.text()), (200, INDEX.to_string()));

        // `/api/*` runs the Worker first, except the excluded static subtree.
        let reply = app.get(node, "/api/users");
        assert_eq!(
            reply.json(),
            json!({ "worker": "/api/users", "method": "GET" })
        );
        let reply = app.get(node, "/api/static/file.txt");
        assert_eq!(
            (reply.status, reply.text()),
            (200, "static under api\n".to_string())
        );

        // HTML handling serves the page without its extension and moves the
        // extension's spelling there.
        assert_eq!(app.get(node, "/docs/guide").text(), GUIDE);
        let reply = app.get(node, "/docs/guide.html");
        assert_eq!(reply.status, 307, "{reply:?}");
        assert_eq!(reply.header("location"), Some("/docs/guide"));
        // A directory's index serves at its trailing slash, and its bare
        // path moves there (denoland/celld#318).
        assert_eq!(app.get(node, "/docs/").text(), "<p>docs</p>\n");
        let reply = app.get(node, "/docs");
        assert_eq!(reply.status, 307, "{reply:?}");
        assert_eq!(reply.header("location"), Some("/docs/"));

        // `_redirects`: a 308 moves, a 200 rewrites in place.
        let reply = app.get(node, "/old-guide");
        assert_eq!(reply.status, 308, "{reply:?}");
        assert_eq!(reply.header("location"), Some("/docs/guide"));
        let reply = app.get(node, "/pretty");
        assert_eq!((reply.status, reply.text()), (200, GUIDE.to_string()));

        let reply = app.get(node, "/static/app.css");
        assert_eq!(reply.text(), "body { color: red; }\n");
        assert_eq!(
            reply.header("content-type"),
            Some("text/css; charset=utf-8")
        );
        assert_eq!(
            reply.header("cache-control"),
            Some("public, max-age=31536000, immutable")
        );

        // The Worker reads an asset through its binding.
        assert_eq!(app.get(node, "/shout").text(), GUIDE.to_uppercase());

        // A navigation to an unknown path gets the app shell; any other miss
        // reaches the Worker.
        let reply = app.send(
            app.request(Method::GET, node, "/settings/profile")
                .header("sec-fetch-mode", "navigate")
                .header("accept", "text/html"),
        );
        assert_eq!((reply.status, reply.text()), (200, INDEX.to_string()));
        let reply = app.get(node, "/data.json");
        assert_eq!(
            (reply.status, reply.text()),
            (404, "worker miss /data.json".to_string())
        );
        // A method other than GET or HEAD always reaches the Worker.
        let reply = app.send(app.request(Method::POST, node, "/api/users"));
        assert_eq!(
            reply.json(),
            json!({ "worker": "/api/users", "method": "POST" })
        );
        let reply = app.send(app.request(Method::POST, node, "/docs/guide"));
        assert_eq!(reply.text(), "worker miss /docs/guide");
    }
}
