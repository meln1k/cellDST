// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Durable Object's background work keeps its timers when another request
//! resumes it ([upstream #309](https://github.com/denoland/celld/issues/309)).
//!
//! Request A starts a loop it does not await, waiting on a timer that an
//! `AbortSignal` cuts short. Request B aborts: `clearTimeout` cancels A's last
//! timer and the loop's continuation runs in B's turn, where it sets its next
//! timer for A. A used to retire as soon as its cancelled timer came back,
//! with that next timer still in its mailbox, and the timer never fired.
//! Work that waits on a lock B releases after A retired lost its timer the
//! same way: B's turn handed it to A, which refused it.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test background_timers
//! ```
//!
//! The ignored test deploys through S3 and starts two production nodes.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test background_timers \
//!   background_timers_fire_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_TIMERS_TEST_DURABILITY=fleet`.

use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms, signal) => new Promise((resolve) => {
  if (signal.aborted) return resolve();
  const t = setTimeout(done, ms);
  signal.addEventListener("abort", done, { once: true });
  function done() { clearTimeout(t); signal.removeEventListener("abort", done); resolve(); }
});
export class Cell extends DurableObject {
  state = "idle";
  async finish() {
    this.state = "resumed";
    await new Promise((r) => setTimeout(r, 10));
    this.state = "done";
  }
  async fetch(req) {
    const u = new URL(req.url);
    if (u.pathname === "/start") {
      const c = new AbortController();
      this.c = c;
      this.state = "running";
      (async () => {
        while (!c.signal.aborted) await sleep(200, c.signal);
        await this.finish();
      })();
      return new Response("started");
    }
    if (u.pathname === "/abort") { this.c.abort(); return new Response("resumed"); }
    if (u.pathname === "/wait") {
      const lock = new Promise((r) => { this.unlock = r; });
      this.state = "waiting";
      lock.then(() => this.finish());
      return new Response("started");
    }
    if (u.pathname === "/unlock") { this.unlock(); return new Response("resumed"); }
    if (u.pathname === "/status") return new Response(this.state);
    return new Response("not found", { status: 404 });
  }
}
export default {
  fetch(req, env) {
    const u = new URL(req.url);
    return env.CELL.get(env.CELL.idFromName(u.searchParams.get("cell"))).fetch(req);
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "background-timers",
  "main": "index.js",
  "compatibility_date": "2025-01-01",
  "durable_objects": { "bindings": [{ "name": "CELL", "class_name": "Cell" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Cell"] }]
}"#;

fn body(port: u16, path: &str) -> String {
    servers::get(port, path).expect("celld still listens").1
}

/// Start background work on several objects and resume it from another
/// request, alternating the ports a request arrives on, then expect it to
/// have finished. `start` and `resume` are the issue's loop and its abort,
/// or work waiting on a lock that the second request releases after the
/// first has retired.
fn check(ports: &[u16]) {
    for (start, resume) in [("/start", "/abort"), ("/wait", "/unlock")] {
        let cells = 8;
        for cell in 0..cells {
            let port = |n: usize| ports[(cell + n) % ports.len()];
            let delay = Duration::from_millis(100 + 50 * (cell as u64 % 5));
            let cell = format!("?cell={}{cell}", &start[1..]);
            assert_eq!(body(port(0), &format!("{start}{cell}")), "started");
            std::thread::sleep(delay);
            assert_eq!(body(port(1), &format!("{resume}{cell}")), "resumed");
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let mut unfinished = Vec::new();
            for cell in 0..cells {
                let id = format!("{}{cell}", &start[1..]);
                let state = body(ports[cell % ports.len()], &format!("/status?cell={id}"));
                if state != "done" {
                    unfinished.push((id, state));
                }
            }
            if unfinished.is_empty() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{start} then {resume}: unfinished cells: {unfinished:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

#[test]
fn background_timers_fire_after_another_request_resumes_them() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    check(&[port]);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn background_timers_fire_on_s3() {
    let binary = std::env::var_os("CELLD_TIMERS_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_TIMERS_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("background-timers", binary, WRANGLER, WORKER);
    let (_a, a) = bucket.node("timers-a", &durability);
    let (_b, b) = bucket.node("timers-b", &durability);
    eprintln!("two production nodes, durability={durability}");
    check(&[a, b]);
}
