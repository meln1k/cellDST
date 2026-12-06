// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A parent Durable Object that a `blockConcurrencyWhile()` timeout resets,
//! or that `ctx.abort()` stops, takes its facets down with it, as on workerd.
//! The run of a facet that the old instance started used to keep running
//! beside the run its replacement starts, on the same database file through
//! a second connection: its timers, sockets and `waitUntil()` work went on,
//! and a write transaction it held made the new run's storage fail with
//! `database is locked`.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test facet_reset
//! ```
//!
//! The ignored test deploys through S3 and starts a production server.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test facet_reset \
//!   a_parent_reset_stops_its_facets_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_FACET_TEST_DURABILITY=fleet`.

use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Child extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.born = String(Date.now()) + Math.random();
  }
  // Writes in a transaction held for most of each second, until stopped.
  churn() {
    const born = this.born;
    this.ctx.waitUntil((async () => {
      for (let i = 1; i < 1000; i++) {
        try {
          await this.ctx.storage.transaction(async () => {
            this.ctx.storage.kv.put("churn", born + ":" + i);
            await sleep(900);
          });
        } catch {}
        await sleep(50);
      }
    })());
    return born;
  }
  churned() { return this.ctx.storage.kv.get("churn") ?? null; }
  async write(value) {
    await this.ctx.storage.transaction(async () => {
      this.ctx.storage.kv.put("value", value);
    });
    return value;
  }
}

export class Parent extends DurableObject {
  facet() {
    return this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
  }
  async fetch(request) {
    const url = new URL(request.url);
    const arg = url.searchParams.get("a");
    try {
      switch (url.pathname) {
        case "/churn": return new Response(await this.facet().churn());
        case "/churned": return new Response(String(await this.facet().churned()));
        case "/write": return new Response(await this.facet().write(arg));
        case "/abort":
          this.ctx.abort(new Error("stopped"));
          return new Response("unreachable");
        case "/block":
          await this.ctx.blockConcurrencyWhile(() => sleep(60_000));
          return new Response("unreachable");
      }
    } catch (error) {
      return new Response("error: " + error.message, { status: 500 });
    }
    return new Response("not found", { status: 404 });
  }
}

export default {
  fetch(request, env) {
    return env.PARENT.getByName("only").fetch(request);
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "facet-reset",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "PARENT", "class_name": "Parent" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Parent"] }]
}"#;

fn body(port: u16, path: &str) -> String {
    servers::get(port, path).expect("celld still listens").1
}

fn check(port: u16) {
    // The block outlives its 30 s limit, which resets the parent.
    replaced(port, "/block", "blockConcurrencyWhile", 0);
    // `ctx.abort()` terminates the event that stops the facets.
    replaced(port, "/abort", "stopped", 5);
}

/// The facet churns; `stop` replaces the parent; the replacement's run of
/// the facet then writes at once and the old run writes nothing more.
fn replaced(port: u16, stop: &str, answer: &str, first: usize) {
    let old = body(port, "/churn");
    std::thread::sleep(Duration::from_secs(2));
    assert!(body(port, "/churned").starts_with(&old), "the facet churns");

    let stopped = body(port, stop);
    assert!(stopped.contains(answer), "{stop} answered {stopped}");

    // The replacement's run writes at once, every time: no old run holds the
    // database's write lock between its transactions.
    for attempt in first..first + 5 {
        let started = Instant::now();
        let written = body(port, &format!("/write?a={attempt}"));
        assert_eq!(
            written,
            attempt.to_string(),
            "write {attempt} answered {written}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "write {attempt} waited {:?}",
            started.elapsed()
        );
    }

    // And the old run writes nothing more.
    let after = body(port, "/churned");
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        body(port, "/churned"),
        after,
        "after {stop}, the old run still writes"
    );
}

#[test]
fn a_parent_reset_stops_its_facets() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    check(port);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and a production celld node"]
fn a_parent_reset_stops_its_facets_on_s3() {
    let binary = std::env::var_os("CELLD_FACET_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_FACET_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("facet-reset", binary, WRANGLER, WORKER);
    let (_node, port) = bucket.node("facet-test", &durability, &[]);
    eprintln!("production node, durability={durability}");
    check(port);
}
