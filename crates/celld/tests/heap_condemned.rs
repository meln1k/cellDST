// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! One isolate filling its V8 heap takes down neither the other cells nor
//! the stateless handler, and not for good. Cells are placed by how full
//! their isolate's heap is, not only by count, and an isolate whose heap
//! stays over its limit after a full collection is retired: its cells move
//! to a fresh isolate and answer again, as Cloudflare resets an isolate that
//! runs out of memory.
//!
//! Before this, every cell of a script was packed into one isolate up to 32
//! cells, and an isolate over its limit stayed condemned while its resident
//! cells held their state, so every call through it failed until restart.
//!
//! ```sh
//! cargo test -p celld --test heap_condemned
//! ```
//!
//! The ignored test deploys through S3 and starts a production server.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test heap_condemned \
//!   -- --ignored --nocapture
//! ```
//!
//! Run it on another build with `CELLD_HEAP_TEST_BINARY`.

use std::time::{Duration, Instant};
mod servers;

const HEAP_LIMIT_MB: usize = 64;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

// Evaluated once per isolate, so it names the isolate a cell runs in.
const ISOLATE = crypto.randomUUID();

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.held = [];
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS hits (n INTEGER)");
  }
  ping() {
    this.ctx.storage.sql.exec("INSERT INTO hits VALUES (1)");
    const rows = this.ctx.storage.sql.exec("SELECT count(*) AS n FROM hits").toArray();
    return { isolate: ISOLATE, hits: rows[0].n };
  }
  // Retain `mb` more megabytes of live state in this object.
  hold(mb) {
    for (let i = 0; i < mb; i++) this.held.push(new Array(128 * 1024).fill(i + 0.5));
    return { isolate: ISOLATE, held: this.held.length };
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, kind, name, verb] = url.pathname.split("/");
    if (kind === "sign-in") return new Response("sign-in " + ISOLATE);
    if (kind !== "room") return new Response("not found", { status: 404 });
    try {
      const room = env.ROOM.getByName(name);
      const answer = verb === "hold"
        ? await room.hold(Number(url.searchParams.get("mb")))
        : await room.ping();
      return Response.json(answer);
    } catch (error) {
      return new Response("error: " + error.message, { status: 500 });
    }
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "heap-condemned",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "ROOM", "class_name": "Room" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }]
}"#;

/// `(status, isolate, the whole body)` of one GET.
fn call(port: u16, path: &str) -> (u16, String, String) {
    let (status, body) = servers::get(port, path).expect("celld still listens");
    let isolate = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|value| value["isolate"].as_str().map(str::to_string))
        .unwrap_or_default();
    (status, isolate, body)
}

fn ping(port: u16, room: &str) -> (u16, String, String) {
    call(port, &format!("/room/{room}/ping"))
}

/// Wait until `room` answers from an isolate other than `away_from`.
fn answers_elsewhere(port: u16, room: &str, away_from: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (status, isolate, body) = ping(port, room);
        if status == 200 && isolate != away_from {
            return isolate;
        }
        assert!(
            Instant::now() < deadline,
            "{room} never answered from another isolate: {status} {body}"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

fn check(port: u16) {
    // Small cells pack into one isolate.
    let rooms: Vec<String> = (0..6).map(|i| format!("r{i}")).collect();
    let mut first = None;
    for room in &rooms {
        let (status, isolate, body) = ping(port, room);
        assert_eq!(status, 200, "{room}: {body}");
        assert_eq!(
            first.get_or_insert(isolate.clone()),
            &isolate,
            "{room} packs"
        );
    }
    let first = first.unwrap();

    // Placement reads the heap: once one cell holds well over half of it,
    // a new cell goes to another isolate however few cells this one has.
    let (status, isolate, body) = call(port, "/room/r0/hold?mb=40");
    assert_eq!((status, isolate.as_str()), (200, first.as_str()), "{body}");
    let (status, crowded_out, body) = ping(port, "late");
    assert_eq!(status, 200, "{body}");
    assert_ne!(crowded_out, first, "a cell was placed into a crowded heap");

    // Now r0 takes its isolate over the limit with live state.
    let (status, _, body) = call(port, "/room/r0/hold?mb=48");
    eprintln!("over the limit: {status} {body}");

    // The stateless handler keeps answering throughout.
    let (status, _, body) = call(port, "/sign-in");
    assert_eq!(status, 200, "sign-in: {body}");

    // Every cell of the failed isolate answers again, from a fresh one,
    // and keeps its storage. r0 lost what it held in memory, as an object
    // of an isolate that Cloudflare reset does.
    for room in &rooms {
        answers_elsewhere(port, room, &first);
        let (status, _, body) = ping(port, room);
        assert_eq!(status, 200, "{room}: {body}");
        let hits = serde_json::from_str::<serde_json::Value>(&body).unwrap()["hits"]
            .as_i64()
            .unwrap();
        assert!(hits >= 3, "{room} kept its storage: {body}");
    }
    let (status, _, body) = ping(port, "late");
    assert_eq!(status, 200, "late: {body}");
    for _ in 0..10 {
        let (status, _, body) = call(port, "/sign-in");
        assert_eq!(status, 200, "sign-in: {body}");
    }
    // And r0 can grow again in its new isolate.
    let (status, _, body) = call(port, "/room/r0/hold?mb=8");
    assert_eq!(status, 200, "r0 holds again: {body}");
}

fn limit_heap() {
    // Every celld these tests start inherits the limit. This binary holds
    // only these tests, and both set the same value.
    std::env::set_var("CELLD_V8_HEAP_LIMIT_MB", HEAP_LIMIT_MB.to_string());
}

#[test]
fn a_full_isolate_neither_takes_down_its_neighbours_nor_stays_down() {
    limit_heap();
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    check(port);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and a production celld node"]
fn a_full_isolate_neither_takes_down_its_neighbours_nor_stays_down_on_s3() {
    limit_heap();
    let binary = std::env::var_os("CELLD_HEAP_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let bucket = servers::Bucket::deploy("heap-condemned", binary, WRANGLER, WORKER);
    let (_node, port) = bucket.node("heap-test", "bucket");
    check(port);
}
