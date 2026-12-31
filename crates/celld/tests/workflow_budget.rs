// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Workflow instance whose steps add up past `CELLD_HANDLER_BUDGET_S`
//! completes (denoland/celld#299). Its drive runs in one alarm handler, and
//! the budget ends that handler with a step in flight. The retried alarm
//! used to find the dead drive still marked as running in the isolate and
//! wait for it until its own budget ran out, every time, so the instance
//! reported `running` forever.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test workflow_budget
//! ```
//!
//! The ignored test deploys through S3 and starts two production servers.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test workflow_budget \
//!   steps_past_the_handler_budget_complete_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_WORKFLOW_TEST_DURABILITY=fleet`.
//! `CELLD_WORKFLOW_TEST_BINARY` can select an unfixed binary for a red control.

use std::path::PathBuf;
use std::time::{Duration, Instant};
mod servers;

// Ten steps of 400 ms: 4 s of steps, twice the 2 s budget, so at least one
// handler ends with a step in flight. No step comes close to its timeout.
const WORKER: &str = r#"
import { WorkflowEntrypoint } from "cloudflare:workers";

export class Slow extends WorkflowEntrypoint {
  async run(event, step) {
    let done = 0;
    for (let i = 1; i <= 10; i++) {
      done = await step.do(`step ${i}`, async () => {
        await new Promise((resolve) => setTimeout(resolve, 400));
        return i;
      });
    }
    return { done };
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/start") {
      await env.SLOW.create({ id: "slow" });
      return new Response("started");
    }
    return Response.json(await (await env.SLOW.get("slow")).status());
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "workflow-budget",
  "main": "index.js",
  "compatibility_date": "2026-09-24",
  "workflows": [{ "name": "slow", "binding": "SLOW", "class_name": "Slow" }]
}"#;

const BUDGET: &[(&str, &str)] = &[("CELLD_HANDLER_BUDGET_S", "2")];

/// Start the instance on `start` and wait until `status` reports it complete.
fn completes(start: u16, status: u16) {
    let started = servers::get(start, "/start").expect("celld still listens");
    assert_eq!(started, (200, "started".to_string()));
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (code, body) = servers::get(status, "/status").expect("celld still listens");
        assert_eq!(code, 200, "status answered {body}");
        if body.contains(r#""status":"complete""#) {
            assert!(body.contains(r#""output":{"done":10}"#), "{body}");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the instance did not complete within 60 s: {body}"
        );
        std::thread::sleep(Duration::from_millis(500));
    }
}

#[test]
fn steps_past_the_handler_budget_complete() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), BUDGET);
    completes(port, port);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn steps_past_the_handler_budget_complete_on_s3() {
    let binary = std::env::var_os("CELLD_WORKFLOW_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_WORKFLOW_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("workflow-budget", binary, WRANGLER, WORKER);
    let (_a, a) = bucket.node_with("workflow-test-a", &durability, BUDGET);
    let (_b, b) = bucket.node_with("workflow-test-b", &durability, BUDGET);
    eprintln!("two production nodes, durability={durability}");
    completes(a, b);
}
