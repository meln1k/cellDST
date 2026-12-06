//! An asset-only site in the modes `features/assets` leaves out:
//! `html_handling: "force-trailing-slash"`, `not_found_handling:
//! "404-page"` with the nearest 404 page, and `_redirects` rules with a
//! splat, a placeholder and a trailing slash.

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
        // serves it.
        moved("/about", 307, "/about/");
        moved("/about.html", 307, "/about/");
        moved("/blog", 307, "/blog/");
        page("/about/", 200, "<p>about</p>\n");
        page("/blog/", 200, "<p>blog</p>\n");

        // A splat carries the rest of the path, a placeholder one segment.
        moved("/old/hello.txt", 301, "/posts/hello.txt");
        page("/posts/hello.txt", 200, "hello post\n");
        moved("/u/ada", 302, "/profiles/ada");
        // A rule's source may end in a slash.
        moved("/news/", 301, "/blog/");

        // A miss gets the 404 page nearest to it.
        page("/missing", 404, "<p>not found</p>\n");
        page("/blog/missing", 404, "<p>no such post</p>\n");
        // An empty segment is no asset path at all, not even a miss for the
        // 404 page: only one trailing slash names a directory.
        page("/blog//", 404, "Not found");
    }
}
