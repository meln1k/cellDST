// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! Work a Durable Object or a facet runs in the background goes on doing I/O
//! after the event that started it ends, as on workerd. A continuation that
//! a later event resumes, such as a task waiting on a promise another call
//! settles, used to lose every RPC, timer and fetch it started: celld handed
//! each to the event that had started the work, found that event gone, and
//! dropped the operation with its promise, which then never settled and
//! reported nothing.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test background_io
//! ```
//!
//! The ignored test deploys through S3 and starts a production server.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test background_io \
//!   background_work_does_io_after_its_event_ends_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_BACKGROUND_TEST_DURABILITY=fleet`, and run it on another
//! build with `CELLD_BACKGROUND_TEST_BINARY`.

use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Other extends DurableObject {
  ping(value) { return "pong " + value; }
}

// `start` begins work without waitUntil() and returns; the work waits until a
// later call to `kick` releases it, then does one kind of I/O.
export class Obj extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.results = {};
    this.releases = {};
  }
  start(kind, origin) {
    const released = new Promise((resolve) => { this.releases[kind] = resolve; });
    this.results[kind] = "waiting";
    (async () => {
      await released;
      this.results[kind] = "resumed";
      try {
        if (kind === "rpc") {
          this.results[kind] = "ok " + await this.env.OTHER.getByName("other").ping(1);
        } else if (kind === "timer") {
          await new Promise((resolve) => setTimeout(resolve, 10));
          this.results[kind] = "ok timer";
        } else if (kind === "fetch") {
          this.results[kind] = "ok " + await (await fetch(origin + "/plain")).text();
        }
      } catch (error) {
        this.results[kind] = "error " + error.message;
      }
    })();
    return "started";
  }
  kick(kind) {
    this.releases[kind]();
    return "kicked";
  }
  result(kind) { return this.results[kind] ?? "none"; }
}

export class Child extends Obj {}

export class Parent extends DurableObject {
  call(method, kind, origin) {
    const child = this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
    return child[method](kind, origin);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, where, method, kind] = url.pathname.split("/");
    if (where === "plain") return new Response("plain");
    const answer = where === "facet"
      ? env.PARENT.getByName("parent").call(method, kind, url.origin)
      : env.OBJ.getByName("object")[method](kind, url.origin);
    return new Response(await answer);
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "background-io",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [
    { "name": "OBJ", "class_name": "Obj" },
    { "name": "OTHER", "class_name": "Other" },
    { "name": "PARENT", "class_name": "Parent" }
  ] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Obj", "Other", "Parent"] }]
}"#;

fn body(port: u16, path: &str) -> String {
    servers::get(port, path).expect("celld still listens").1
}

fn check(port: u16) {
    for where_ in ["object", "facet"] {
        for (kind, expected) in [
            ("rpc", "ok pong 1"),
            ("timer", "ok timer"),
            ("fetch", "ok plain"),
        ] {
            assert_eq!(body(port, &format!("/{where_}/start/{kind}")), "started");
            // The event that started the work has ended before another
            // event releases it.
            std::thread::sleep(Duration::from_millis(500));
            assert_eq!(body(port, &format!("/{where_}/kick/{kind}")), "kicked");
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let result = body(port, &format!("/{where_}/result/{kind}"));
                if result == expected {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "{where_} {kind}: the background work is still at {result:?}"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

#[test]
fn background_work_does_io_after_its_event_ends() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    check(port);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and a production celld node"]
fn background_work_does_io_after_its_event_ends_on_s3() {
    let binary = std::env::var_os("CELLD_BACKGROUND_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_BACKGROUND_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("background-io", binary, WRANGLER, WORKER);
    let (_node, port) = bucket.node("background-test", &durability);
    eprintln!("production node, durability={durability}");
    check(port);
}
