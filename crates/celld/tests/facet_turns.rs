// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// The test starts the built binary on a copy of an example and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A facet call takes turns on an isolate from inside an op. An op is polled
//! only by its event's driver, between that driver's turns, so a facet op's
//! body runs on a task of its own (`asyncrt::enqueue_on_own_task`). The pool
//! refuses a turn inside a driver's op in builds with debug assertions, as
//! this test's binary is: a facet op back on the driver fails every call here,
//! where in production it would stall the isolate only under a rare timing.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test facet_turns
//! ```

use std::path::Path;
mod common;
use common::DevServer;

#[test]
fn a_facet_call_takes_its_turns_off_the_driver() {
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/facets");
    let project = tempfile::tempdir().expect("a project directory");
    for file in ["index.js", "wrangler.jsonc"] {
        std::fs::copy(example.join(file), project.path().join(file)).expect("the facets example");
    }
    let server = DevServer::start(project.path(), 128, &[]);

    // Each call counts once in the facet's own storage.
    for count in 0..3 {
        let response = server
            .request("/", b"Connection: close\r\n")
            .expect("celld still listens");
        assert!(
            response.starts_with("HTTP/1.1 200")
                && response.contains(&format!("{count}:hello, facet")),
            "facet call {count} answered {response}"
        );
    }
}
