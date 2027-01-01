// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Worker that replaces `Date.now` keeps its own clock, and the engine's
//! deadlines ignore it (meln1k/cellDST#163). The Worker pins `Date.now` to
//! 2100; a KV TTL, a queue delay, a workflow sleep and the cron cell's first
//! alarm must still run from the real turn time, which `performance.now()`
//! reports. `CELLD_TEST_CRON_FIRE_NOW` fires the cron trigger as soon as the
//! cell arms it, instead of at the next minute.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test engine_clock
//! ```
//!
//! `engine_clock_s3.py` runs a Worker like this one, with a cron schedule
//! that fires at the next minute, on two production nodes over S3.

use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
import { WorkflowEntrypoint } from "cloudflare:workers";
Date.now = () => Date.UTC(2100, 0, 1);

export class Nap extends WorkflowEntrypoint {
  async run(event, step) {
    await step.sleep("nap", "1 second");
    return performance.now();
  }
}

export default {
  async fetch(request, env) {
    const sent = performance.now();
    if (new URL(request.url).pathname === "/send") {
      // First, so the put reads the clock of this turn's start.
      await env.KV.put("key", "value", { expirationTtl: 60 });
      await env.QUEUE.send("late", { delaySeconds: 1 });
      await env.NAP.create({ id: "nap" });
      const { expiration } = (await env.KV.list({ prefix: "key" })).keys[0];
      return Response.json({
        sent,
        clock: Date.now(),
        ttl: expiration - Math.floor(sent / 1000),
      });
    }
    const workflow = await (await env.NAP.get("nap")).status();
    return Response.json({
      cron: await env.KV.get("cron", "json"),
      queue: await env.KV.get("queue", "json"),
      // A status other than complete stays visible in a failure message.
      workflow: workflow.status === "complete" ? workflow.output : workflow.status,
    });
  },
  async scheduled(controller, env) {
    await env.KV.put("cron", String(controller.scheduledTime));
  },
  async queue(batch, env) {
    await env.KV.put("queue", String(performance.now()));
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "engine-clock",
  "main": "index.js",
  "compatibility_date": "2026-09-24",
  "triggers": { "crons": ["* * * * *"] },
  "queues": {
    "producers": [{ "binding": "QUEUE", "queue": "engine-clock" }],
    "consumers": [{ "queue": "engine-clock", "max_batch_size": 1, "max_batch_timeout": 1 }]
  },
  "workflows": [{ "name": "nap", "binding": "NAP", "class_name": "Nap" }],
  "kv_namespaces": [{ "binding": "KV", "id": "engine-clock" }]
}"#;

fn json(port: u16, path: &str) -> serde_json::Value {
    let (status, body) = servers::get(port, path).expect("celld still listens");
    assert_eq!(status, 200, "{path} answered {body}");
    serde_json::from_str(&body).unwrap()
}

#[test]
fn a_worker_clock_does_not_move_engine_deadlines() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[("CELLD_TEST_CRON_FIRE_NOW", "1")]);

    let sent = json(port, "/send");
    assert_eq!(
        sent["clock"], 4_102_444_800_000u64,
        "the Worker keeps its own clock"
    );
    assert_eq!(
        sent["ttl"], 60,
        "the KV TTL runs from the real time: {sent}"
    );
    let sent = sent["sent"].as_f64().unwrap();

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let result = json(port, "/result");
        // When each ran, in milliseconds after `/send` began.
        let after = |key: &str| Some(result[key].as_f64()? - sent);
        if let (Some(cron), Some(queue), Some(workflow)) =
            (after("cron"), after("queue"), after("workflow"))
        {
            // The cron cell fired once armed at startup, just before `/send`.
            assert!(cron.abs() < 30_000.0, "{result}");
            // The queue and the workflow each waited a second, not until 2100.
            assert!((1000.0..30_000.0).contains(&queue), "{result}");
            assert!((1000.0..30_000.0).contains(&workflow), "{result}");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the cron run, the delayed message or the workflow sleep is missing after 30 s: {result}"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}
