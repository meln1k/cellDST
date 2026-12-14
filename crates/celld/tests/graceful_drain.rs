// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A node that shuts down lets work already running on its Durable Objects
//! finish before it hands them off, for up to `CELLD_DRAIN_GRACE_S`. A request
//! can stream a model's answer for minutes, and a drain that cut it paid for
//! that answer again on the successor. Before, a drain cancelled every
//! request, `waitUntil` task and alarm of a cell the moment the cell entered
//! its handoff batch.
//!
//! The test deploys through S3 and starts production servers. Supply a
//! VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test graceful_drain \
//!   -- --ignored --nocapture
//! ```

use std::time::Duration;
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Room extends DurableObject {
  // Answers at once and keeps working for 8 s, as a turn that streams a
  // model's answer into storage does.
  start() {
    this.ctx.waitUntil((async () => {
      await new Promise((resolve) => setTimeout(resolve, 8000));
      this.ctx.storage.kv.put("done", "yes");
    })());
    return "started";
  }
  read() {
    return this.ctx.storage.kv.get("done") ?? "missing";
  }
  // The same through the object's fetch handler.
  fetch() {
    return new Response(this.start());
  }
}

export default {
  async fetch(request, env) {
    const [, verb] = new URL(request.url).pathname.split("/");
    const room = env.ROOM.getByName("a");
    if (verb === "start") return new Response(await room.start());
    if (verb === "fetch") return room.fetch("http://room/");
    if (verb === "read") return new Response(await room.read());
    return new Response("not found", { status: 404 });
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "graceful-drain",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "ROOM", "class_name": "Room" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Room"] }]
}"#;

/// Starts the work at `start` on a node with `grace_s`, stops that node at
/// once, and returns what a successor node reads.
fn drain_during_work(name: &str, start: &str, grace_s: &str) -> String {
    let binary = std::env::var_os("CELLD_DRAIN_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let bucket = servers::Bucket::deploy(name, binary, WRANGLER, WORKER);
    let (mut donor, port) =
        bucket.node_with("donor", "bucket", &[("CELLD_DRAIN_GRACE_S", grace_s)]);
    assert_eq!(
        servers::get(port, start),
        Some((200, "started".to_string()))
    );
    donor.terminate();
    assert!(
        donor.exits_within(Duration::from_secs(60)),
        "the donor did not finish its drain"
    );
    let (_successor, port) = bucket.node("successor", "bucket");
    let (status, body) = servers::get(port, "/read").expect("the successor serves");
    assert_eq!(status, 200, "{body}");
    body
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and production celld nodes"]
fn a_drain_lets_running_work_finish_on_s3() {
    assert_eq!(drain_during_work("graceful-drain", "/start", "30"), "yes");
    assert_eq!(
        drain_during_work("graceful-fetch-drain", "/fetch", "30"),
        "yes"
    );
    // Without a grace the drain cancels the work, which is what the test
    // tells apart.
    assert_eq!(
        drain_during_work("graceless-drain", "/start", "0"),
        "missing"
    );
}
