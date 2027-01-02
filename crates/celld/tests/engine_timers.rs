// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Worker that replaces `setTimeout` keeps its replacement, and the
//! engine's timers ignore it (meln1k/cellDST#168). The Worker installs fake
//! timers that park every callback and never run it. `QUEUE.send` must still
//! flush its batch, a workflow step must still time out, a workflow must
//! still suspend on `step.sleep` and wake, and `scheduler.wait`,
//! `setImmediate`, `node:timers/promises`, a `MessageChannel` and a
//! `WebSocketPair` must still fire or deliver, as on workerd, where none of
//! them goes through the global. The fakes count their calls, and only the
//! Worker's own may reach them, and the Worker clearing every timer and
//! immediate id it can count to cancels none of the engine's. The workflow's stall grace and
//! `EventSource`'s reconnect also use the engine's timers; this test does
//! not reach them.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test engine_timers
//! VERSITYGW=/path/to/versitygw CELLD_TIMERS_TEST_DURABILITY=fleet \
//!   cargo test -p celld --test engine_timers -- --ignored
//! ```
//!
//! `CELLD_TIMERS_TEST_BINARY` runs the S3 test on another build, such as
//! one without the fix.

use std::path::PathBuf;
use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
import { WorkflowEntrypoint } from "cloudflare:workers";
import { setTimeout as sleep } from "node:timers/promises";

// Fake timers, as a test library installs them: callbacks wait for a tick
// that never comes. Every call counts, so the engine reaching one shows.
const { setTimeout: realSetTimeout, clearTimeout: realClearTimeout } = globalThis;
const calls = { setTimeout: 0, clearTimeout: 0, queueMicrotask: 0 };
let results = 0;
for (const name of Object.keys(calls)) {
  globalThis[name] = () => calls[name]++;
}

export class Nap extends WorkflowEntrypoint {
  async run(event, step) {
    // One step beats its deadline, so the engine clears its timer; the next
    // never settles, so the engine's timer ends it.
    await step.do("quick", { timeout: "1 minute" }, async () => "done");
    let timedOut = false;
    try {
      await step.do(
        "stuck",
        { timeout: "1 second", retries: { limit: 0, delay: 0 } },
        () => new Promise(() => {}),
      );
    } catch (error) {
      timedOut = /timed out after/.test(error.message);
    }
    await step.sleep("nap", "1 second");
    return timedOut ? { calls, results } : "the stuck step did not time out";
  }
}

export default {
  async fetch(request, env) {
    switch (new URL(request.url).pathname) {
      case "/timers": {
        // Clearing every id up to the Worker's newest must not cancel the
        // engine's timer under the pending wait.
        const waited = scheduler.wait(10);
        for (let id = realSetTimeout(() => {}, 0); id > 0; id--) {
          realClearTimeout(id);
          clearImmediate(id);
        }
        await waited;
        await new Promise((resolve) => setImmediate(resolve));
        await sleep(10);
        await new Promise((resolve) => {
          const { port1, port2 } = new MessageChannel();
          port2.onmessage = resolve;
          port1.postMessage("message");
        });
        await new Promise((resolve) => {
          const [client, server] = Object.values(new WebSocketPair());
          client.accept();
          server.accept();
          client.addEventListener("message", resolve);
          server.send("message");
        });
        return new Response("fired");
      }
      case "/queue":
        await env.QUEUE.send("message");
        return new Response("sent");
      case "/workflow":
        await env.NAP.create({ id: "nap" });
        return new Response("created");
      default: {
        const workflow = await (await env.NAP.get("nap")).status();
        // The Worker's own replacements are still the globals; they and
        // nothing else call them once per `/result` this isolate served.
        results++;
        setTimeout(() => {});
        clearTimeout(0);
        queueMicrotask(() => {});
        return Response.json({
          fetch: { calls, results },
          queue: await env.KV.get("queue", "json"),
          workflow: workflow.output ?? workflow.status,
        });
      }
    }
  },
  async queue(batch, env) {
    await env.KV.put("queue", JSON.stringify({ calls, results }));
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "engine-timers",
  "main": "index.js",
  "compatibility_date": "2026-09-24",
  "compatibility_flags": ["nodejs_compat"],
  "queues": {
    "producers": [{ "binding": "QUEUE", "queue": "engine-timers" }],
    "consumers": [{ "queue": "engine-timers", "max_batch_size": 1, "max_batch_timeout": 1 }]
  },
  "workflows": [{ "name": "nap", "binding": "NAP", "class_name": "Nap" }],
  "kv_namespaces": [{ "binding": "KV", "id": "engine-timers" }]
}"#;

fn answer(port: u16, path: &str) -> String {
    // A timer the fake parked never fires, so the request never answers.
    let response = servers::get_within(port, path, Duration::from_secs(20));
    let (status, body) = response.unwrap_or_else(|| panic!("{path} did not answer in 20 s"));
    assert_eq!(status, 200, "{path} answered {body}");
    body
}

/// Asserts that only the Worker called the fakes in the realm `counts`
/// reports: once each per `/result` that realm served, and the engine never.
fn untouched(counts: &serde_json::Value, result: &serde_json::Value) {
    let own = &counts["results"];
    assert_eq!(
        counts["calls"],
        serde_json::json!({ "setTimeout": own, "clearTimeout": own, "queueMicrotask": own }),
        "{result}"
    );
}

fn check(ports: &[u16]) {
    for &port in ports {
        assert_eq!(answer(port, "/timers"), "fired");
    }
    assert_eq!(answer(ports[0], "/queue"), "sent");
    assert_eq!(answer(ports[ports.len() - 1], "/workflow"), "created");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let result: serde_json::Value = serde_json::from_str(&answer(ports[0], "/result")).unwrap();
        untouched(&result["fetch"], &result);
        if result["queue"].is_object() && result["workflow"].is_object() {
            // The queue consumer and the workflow each report the realm they
            // ran in, where the engine flushed the batch and timed the step.
            untouched(&result["queue"], &result);
            untouched(&result["workflow"], &result);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the message or the workflow's wake is missing after 30 s: {result}"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    for &port in &ports[1..] {
        let result: serde_json::Value = serde_json::from_str(&answer(port, "/result")).unwrap();
        untouched(&result["fetch"], &result);
    }
}

#[test]
fn a_worker_timer_does_not_replace_engine_timers() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    check(&[port]);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn engine_timers_on_s3() {
    let binary = std::env::var_os("CELLD_TIMERS_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_celld")));
    let durability =
        std::env::var("CELLD_TIMERS_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    assert!(matches!(durability.as_str(), "bucket" | "fleet"));
    let bucket = servers::Bucket::deploy("engine-timers", binary, WRANGLER, WORKER);
    let (_a, a) = bucket.node("timers-test-a", &durability);
    let (_b, b) = bucket.node("timers-test-b", &durability);
    eprintln!("two production nodes, durability={durability}");
    check(&[a, b]);
}
