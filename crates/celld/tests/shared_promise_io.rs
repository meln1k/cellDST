// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A stateless request that awaits a promise another request settles resumes
//! in that other request's turn, and the I/O it then starts is its own. It
//! used to belong to the request whose turn ran it: a timer, a fetch or a
//! Durable Object call the second request made there was cancelled when the
//! first request answered, and the second request hung without an error
//! (denoland/celld#319, #316).
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test shared_promise_io
//! ```
//!
//! The ignored test deploys through S3 and starts two production nodes, so a
//! Durable Object call from one of them crosses to the other. Supply a
//! VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test shared_promise_io \
//!   shared_promise_io_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_SHARED_TEST_DURABILITY=fleet`, and run it on another
//! build with `CELLD_SHARED_TEST_BINARY`.

use std::sync::mpsc;
use std::time::Duration;
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Other extends DurableObject {
  ping(value) { return "pong " + value; }
}

// Requests of one isolate share an in-flight promise through module scope.
const flights = new Map();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, role, key, then] = url.pathname.split("/");
    if (role === "plain") return new Response("plain");
    if (role === "park") {
      // Work this request leaves waiting, without waitUntil, until a later
      // request releases it; it then does I/O for that later request.
      let release;
      const released = new Promise((resolve) => { release = resolve; });
      flights.set(key, { release, work: released.then(() => sleep(100)).then(() => "parked") });
      return new Response("parked");
    }
    if (role === "release") {
      const parked = flights.get(key);
      if (!parked) return new Response("no flight: another isolate");
      parked.release();
      return new Response(await parked.work);
    }
    if (role === "start") {
      // The first request starts the work and answers as soon as it settles.
      const flight = sleep(1000).then(() => "shared");
      flights.set(key, flight);
      return new Response(await flight);
    }
    // The second request resumes in the first one's turn, then starts I/O.
    const flight = flights.get(key);
    if (!flight) return new Response("no flight: another isolate");
    const value = await flight;
    let result;
    if (then === "timer") {
      await sleep(300);
      result = "timer";
    } else if (then === "fetch") {
      result = await (await fetch(url.origin + "/plain")).text();
    } else if (then === "rpc") {
      result = await env.OTHER.getByName(key).ping(1);
    }
    return new Response(value + " " + result);
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "shared-promise-io",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "OTHER", "class_name": "Other" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Other"] }]
}"#;

/// GET `path`, or `None` if no answer came within `wait`. A hung request
/// waits for the 300 s handler budget, so the caller must not.
fn get_within(port: u16, path: &str, wait: Duration) -> Option<(u16, String)> {
    let (sender, answer) = mpsc::channel();
    let path = path.to_string();
    std::thread::spawn(move || {
        let _ = sender.send(servers::get(port, &path));
    });
    answer.recv_timeout(wait).ok().flatten()
}

/// `key` tells each case's promise and Durable Object apart, so a node
/// checked second reaches objects the first node already placed.
fn check(port: u16, node: &str) {
    let mut answers = Vec::new();
    for then in ["timer", "fetch", "rpc"] {
        let key = format!("{node}-{then}");
        let first = std::thread::spawn({
            let key = key.clone();
            move || get_within(port, &format!("/start/{key}"), Duration::from_secs(20))
        });
        // The first request is waiting on its timer when the second joins.
        std::thread::sleep(Duration::from_millis(300));
        let second = get_within(
            port,
            &format!("/join/{key}/{then}"),
            Duration::from_secs(15),
        );
        answers.push((then, first.join().unwrap(), second));
    }
    // The request that parked the work has ended before another releases it.
    let key = format!("{node}-parked");
    let wait = Duration::from_secs(15);
    answers.push((
        "parked",
        get_within(port, &format!("/park/{key}"), wait),
        get_within(port, &format!("/release/{key}"), wait),
    ));
    let ok = |body: &str| Some((200, body.to_string()));
    // `None` is a request that hung.
    assert_eq!(
        answers,
        [
            ("timer", ok("shared"), ok("shared timer")),
            ("fetch", ok("shared"), ok("shared plain")),
            ("rpc", ok("shared"), ok("shared pong 1")),
            ("parked", ok("parked"), ok("parked")),
        ],
        "on {node}: (what the second request did, the first answer, the second answer)"
    );
}

#[test]
fn a_request_resumed_by_another_keeps_its_io() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path());
    check(port, "dev");
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn shared_promise_io_on_s3() {
    let binary = std::env::var_os("CELLD_SHARED_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_SHARED_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("shared-promise-io", binary, WRANGLER, WORKER);
    let (_one, one) = bucket.node("node-one", &durability);
    let (_two, two) = bucket.node("node-two", &durability);
    eprintln!("two production nodes, durability={durability}");
    // Each node places the objects it calls first; the other node's calls to
    // the same names cross to it.
    check(one, "one");
    check(two, "two");
    check(one, "two");
    check(two, "one");
}
