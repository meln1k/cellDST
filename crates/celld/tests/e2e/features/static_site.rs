//! An asset-only site in the modes `features/assets` leaves out:
//! `html_handling: "force-trailing-slash"`, `not_found_handling:
//! "404-page"` with the nearest 404 page, and `_redirects` rules with a
//! splat and a placeholder.

use crate::App;

e2e!("tests/fixtures/features/static-site");

fn scenario(app: &mut App) {
    for node in 0..app.nodes() {
        let moved = |path: &str, status: u16, location: &str| {
            let reply = app.get(node, path);
            assert_eq!(reply.status, status, "{path}: {reply:?}");
            assert_eq!(reply.header("location"), Some(location), "{path}");
        };
        let page = |path: &str, status: u16, body: &str| {
            let reply = app.get(node, path);
            assert_eq!(
                (reply.status, reply.text()),
                (status, body.to_string()),
                "{path}"
            );
        };

        page("/", 200, "<p>home</p>\n");
        // Every HTML page moves to its path with a trailing slash, which
        // does not serve it (`known_bug_a_path_with_a_trailing_slash_is_never_an_asset`).
        moved("/about", 307, "/about/");
        moved("/about.html", 307, "/about/");
        moved("/blog", 307, "/blog/");

        // A splat carries the rest of the path, a placeholder one segment.
        moved("/old/hello.txt", 301, "/posts/hello.txt");
        page("/posts/hello.txt", 200, "hello post\n");
        moved("/u/ada", 302, "/profiles/ada");

        // A miss gets the 404 page nearest to it.
        page("/missing", 404, "<p>not found</p>\n");
        page("/blog/missing", 404, "<p>no such post</p>\n");
    }
}

#[test]
fn known_bug_a_path_with_a_trailing_slash_is_never_an_asset() {
    // `decode_path` in assets.rs refuses a path with an empty segment, and
    // the empty segment after a trailing slash counts, so `/about/` and
    // `/blog/` match no asset and not even the 404 page: an asset-only
    // project answers celld's bare "Not found". `force-trailing-slash`
    // sends every page there, and the default `auto-trailing-slash` sends
    // every directory's `index.html` there. This is denoland/celld#318,
    // which PR #31 (branch fix-318-index-at-trailing-slash) fixes. This test
    // asserts the bug; when it fails, the bug is fixed: expect the pages
    // here, and fetch them in `scenario`.
    let app = App::dev("tests/fixtures/features/static-site");
    for path in ["/about/", "/blog/"] {
        let reply = app.get(0, path);
        assert_eq!(
            (reply.status, reply.text()),
            (404, "Not found".to_string()),
            "the bug changed or is fixed: {path}"
        );
    }
}
