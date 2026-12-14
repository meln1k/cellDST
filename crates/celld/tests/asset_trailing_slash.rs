// The test starts the built binary on a generated project and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A directory's `index.html` serves at the directory's trailing-slash URL
//! (denoland/celld#318). Request-path decoding used to reject every path
//! with an empty last segment except `/`, so `/sub/` fell through to a JSON
//! `Not found`, past `not_found_handling`, while `/sub` and `/sub/index.html`
//! redirected to it.
//!
//! ```sh
//! cargo test -p celld --test asset_trailing_slash
//! ```
//!
//! The ignored test deploys through S3 and starts two production servers.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test asset_trailing_slash \
//!   index_serves_at_trailing_slash_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_ASSET_TEST_DURABILITY=fleet`.
//! `CELLD_ASSET_TEST_BINARY` can select an unfixed binary for a red control.

use std::path::PathBuf;
mod servers;

// The issue's site: no Worker of its own, so every request is an asset.
const WRANGLER: &str = r#"{
  "name": "site",
  "compatibility_date": "2025-10-01",
  "assets": { "directory": "public", "not_found_handling": "404-page" }
}
"#;

const FILES: &[(&str, &str)] = &[
    ("public/index.html", "<h1>home</h1>"),
    ("public/sub/index.html", "<h1>sub</h1>"),
    ("public/sub/deeper/index.html", "<h1>deeper</h1>"),
    ("public/404.html", "<h1>custom 404</h1>"),
];

fn check(port: u16) {
    let get = |path: &str| servers::get(port, path).expect("celld still listens");
    // The client follows the redirects of `/sub` and `/sub/index.html`.
    for (path, status, body) in [
        ("/", 200, "<h1>home</h1>"),
        ("/sub/", 200, "<h1>sub</h1>"),
        ("/sub", 200, "<h1>sub</h1>"),
        ("/sub/index.html", 200, "<h1>sub</h1>"),
        ("/sub/deeper/", 200, "<h1>deeper</h1>"),
        // A directory without an index, and a missing file in one with an
        // index, take the 404 page rather than the JSON fallback.
        ("/missing/", 404, "<h1>custom 404</h1>"),
        ("/sub/missing", 404, "<h1>custom 404</h1>"),
    ] {
        assert_eq!(
            get(path),
            (status, body.to_string()),
            "GET {path} on {port}"
        );
    }
}

#[test]
fn index_serves_at_trailing_slash() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("wrangler.jsonc");
    servers::write_files(project.path(), FILES);
    let (_server, port) = servers::dev(project.path());
    check(port);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn index_serves_at_trailing_slash_on_s3() {
    let binary = std::env::var_os("CELLD_ASSET_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_celld")));
    let durability =
        std::env::var("CELLD_ASSET_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    assert!(matches!(durability.as_str(), "bucket" | "fleet"));
    let bucket = servers::Bucket::deploy("asset-trailing-slash", binary, WRANGLER, "", FILES);
    let (_a, a) = bucket.node("asset-test-a", &durability);
    let (_b, b) = bucket.node("asset-test-b", &durability);
    eprintln!("two production nodes, durability={durability}");
    check(a);
    check(b);
}
