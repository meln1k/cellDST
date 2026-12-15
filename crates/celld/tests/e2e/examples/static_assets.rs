//! `examples/static-assets`: an asset-only site serves its file with the
//! `_headers` rule, a content ETag, revalidation and ranges, and answers
//! `_redirects`, canonical paths and misses, on every node.

use crate::App;
use reqwest::Method;
use sha2::{Digest, Sha256};

e2e!("../../examples/static-assets");

const INDEX: &[u8] = include_bytes!("../../../../../examples/static-assets/public/index.html");

fn scenario(app: &mut App) {
    let etag = format!("\"{:x}\"", Sha256::digest(INDEX));
    for node in 0..app.nodes() {
        let reply = app.get(node, "/");
        assert_eq!(reply.status, 200, "{reply:?}");
        assert_eq!(reply.body, INDEX);
        assert_eq!(
            reply.header("content-type"),
            Some("text/html; charset=utf-8")
        );
        assert_eq!(reply.header("x-served-by"), Some("celld"));
        assert_eq!(reply.header("etag"), Some(etag.as_str()));
        assert_eq!(
            reply.header("cache-control"),
            Some("public, max-age=0, must-revalidate")
        );

        let reply = app.send(
            app.request(Method::GET, node, "/")
                .header("if-none-match", &etag),
        );
        assert_eq!(reply.status, 304, "{reply:?}");
        assert!(reply.body.is_empty());
        // Another ETag gets the whole file.
        let reply = app.send(
            app.request(Method::GET, node, "/")
                .header("if-none-match", "\"x\""),
        );
        assert_eq!(reply.status, 200, "{reply:?}");

        let reply = app.send(app.request(Method::HEAD, node, "/"));
        assert_eq!(reply.status, 200, "{reply:?}");
        assert!(reply.body.is_empty());
        assert_eq!(
            reply.header("content-length"),
            Some(INDEX.len().to_string().as_str())
        );

        let reply = app.send(
            app.request(Method::GET, node, "/")
                .header("range", "bytes=0-14"),
        );
        assert_eq!(reply.status, 206, "{reply:?}");
        assert_eq!(reply.body, &INDEX[..15]);
        assert_eq!(
            reply.header("content-range"),
            Some(format!("bytes 0-14/{}", INDEX.len()).as_str())
        );
        let reply = app.send(
            app.request(Method::GET, node, "/")
                .header("range", "bytes=-6"),
        );
        assert_eq!(reply.status, 206, "{reply:?}");
        assert_eq!(reply.body, &INDEX[INDEX.len() - 6..]);
        let reply = app.send(
            app.request(Method::GET, node, "/")
                .header("range", "bytes=5000-"),
        );
        assert_eq!(reply.status, 416, "{reply:?}");

        // `_redirects` moves /home; the HTML handling moves the other
        // spellings of the index to its canonical path.
        for (path, status) in [("/home", 301), ("/index.html", 307), ("/index", 307)] {
            let reply = app.get(node, path);
            assert_eq!(reply.status, status, "{path}: {reply:?}");
            assert_eq!(reply.header("location"), Some("/"), "{path}");
        }

        assert_eq!(app.get(node, "/missing").status, 404);
        // Without a Worker, a method other than GET and HEAD finds nothing.
        let reply = app.send(app.request(Method::POST, node, "/"));
        assert_eq!(reply.status, 404, "{reply:?}");
    }
}

#[test]
fn known_bug_asset_miss_is_labelled_json() {
    // main.rs `handle_ingress` answers an asset-only miss with the JSON
    // `response()` helper; the `env.ASSETS` miss in assets.rs sends
    // text/plain. This test asserts the bug; when it fails, the bug is
    // fixed: assert text/plain instead.
    let app = App::dev("../../examples/static-assets");
    let reply = app.get(0, "/missing");
    assert_eq!((reply.status, reply.text()), (404, "Not found".to_string()));
    assert_eq!(
        reply.header("content-type"),
        Some("application/json"),
        "the bug changed or is fixed"
    );
}
