// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! Work whose context has ended does no more, as on workerd, which ends a
//! request's `IoContext` with it and cancels the continuations of an ended
//! context with a warning. Three kinds of context:
//!
//! - An aborted Durable Object run. A retry loop of the old run, resumed by a
//!   promise the new run settles, used to keep retrying a write to the
//!   database the abort closed, forever, inside an event of the new run that
//!   then never finished.
//! - A stateless request (a fetch, an entrypoint RPC, a queue batch), once it
//!   is done: a later request awaiting a promise it left pending gets
//!   workerd's error instead of waiting forever, and its continuations do not
//!   run.
//! - A run of a cron trigger, the same way, against a later run.
//!
//! ```sh
//! cargo test -p celld --test ended_contexts
//! ```
//!
//! The ignored test deploys through S3 and starts a production server.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test ended_contexts \
//!   -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_ENDED_TEST_DURABILITY=fleet`, and run it on another
//! build with `CELLD_ENDED_TEST_BINARY`.

use std::time::Duration;
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Shared by every run of the facet: the module outlives an aborted run.
const shared = { kick: null, attempts: 0, last: "none", writes: 0, error: "none" };

export class Other extends DurableObject {
  ping(value) { return "pong " + value; }
}

// One writer per storage, kept by the module: opening one closes the one an
// earlier run left open, and closing waits for its task to end. Closing one
// whose run was aborted fails, as on workerd: its task can never end.
const writers = new Map();
const pause = (ms, signal) => new Promise((resolve) => {
  const timer = setTimeout(resolve, ms);
  signal.addEventListener("abort", () => { clearTimeout(timer); resolve(); }, { once: true });
});

export class Child extends DurableObject {
  async openWriter() {
    const open = writers.get("only");
    if (open !== undefined) await open.close().catch(() => {});
    const controller = new AbortController();
    let done;
    const writer = {
      ended: new Promise((resolve) => { done = resolve; }),
      async close() { controller.abort(); await writer.ended; },
    };
    // The writer's task calls another object until its writer closes.
    this.ctx.waitUntil((async () => {
      while (!controller.signal.aborted) {
        try { await this.env.OTHER.getByName("other").ping(1); } catch {}
        await pause(100, controller.signal);
      }
      try { await this.env.OTHER.getByName("other").ping(2); } catch {}
      // Then records what it did, retrying a failed write after a timer, as
      // a spend recorder does.
      for (;;) {
        try { await this.ctx.storage.put("spent", true); break; } catch {}
        await sleep(100);
      }
      done();
    })());
    writers.set("only", writer);
  }
  async writer() { await this.openWriter(); return "writing"; }
  // A later run's call: it takes the writer over, then stores and calls out.
  async takeOver() {
    await this.openWriter();
    await this.ctx.storage.put("taken", true);
    return "took over, " + await this.env.OTHER.getByName("other").ping(3);
  }
  // Starts work that waits for a later call, then retries a write every
  // 200 ms until it lands, as a spend recorder does.
  arm() {
    const released = new Promise((resolve) => { shared.kick = resolve; });
    (async () => {
      await released;
      for (;;) {
        shared.attempts++;
        try {
          await this.ctx.storage.put("spend", shared.attempts);
          shared.last = "ok";
          return;
        } catch (error) {
          shared.last = error.message;
          console.error("leftover retry: " + error.message);
        }
        await sleep(200);
      }
    })();
    return "armed";
  }
  // Writes every 200 ms in work its event keeps alive with waitUntil(),
  // retrying a failed write after a timer, as a spend recorder does.
  loop() {
    this.ctx.waitUntil((async () => {
      for (;;) {
        try {
          await this.ctx.storage.put("tick", shared.writes);
        } catch (error) {
          shared.error = error.message;
          console.error("loop retry: " + error.message);
        }
        shared.writes++;
        await sleep(200);
      }
    })());
    return "looping";
  }
  writes() { return String(shared.writes) + " " + shared.error; }
  kick() { shared.kick(); return "kicked"; }
  attempts() { return String(shared.attempts) + " " + shared.last; }
  async write(value) { await this.ctx.storage.put("value", value); return value; }
}

export class Parent extends DurableObject {
  facet() {
    return this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
  }
  async fetch(request) {
    const url = new URL(request.url);
    try {
      switch (url.pathname) {
        case "/arm": return new Response(await this.facet().arm());
        case "/kick": return new Response(await this.facet().kick());
        case "/loop": return new Response(await this.facet().loop());
        case "/writer": return new Response(await this.facet().writer());
        case "/takeover": return new Response(await this.facet().takeOver());
        case "/writes": return new Response(await this.facet().writes());
        case "/attempts": return new Response(await this.facet().attempts());
        case "/write": return new Response(await this.facet().write(url.searchParams.get("a")));
        case "/abort":
          this.ctx.abort(new Error("stopped"));
          return new Response("unreachable");
        // A failed blockConcurrencyWhile() resets the object; the event
        // that called it catches the error and goes on.
        case "/reset-then-wait":
          try {
            await this.ctx.blockConcurrencyWhile(async () => { throw new Error("reset"); });
          } catch {}
          await sleep(10);
          return new Response("waited");
      }
    } catch (error) {
      return new Response("error: " + error.message, { status: 500 });
    }
    return new Response("not found", { status: 404 });
  }
}

// What one kind of stateless request left: a promise, its settle function,
// and how often its continuation ran.
const left = () => ({ promise: null, settle: null, ran: 0 });

// The same three steps for any stateless request: leave a promise with a
// continuation, settle it from a later request, await it from a later one.
const steps = {
  leave(state) {
    state.promise = new Promise((resolve) => { state.settle = resolve; });
    state.promise.then(() => { state.ran++; });
    return "left";
  },
  async settle(state) {
    state.settle();
    await sleep(50);
    return "ran " + state.ran;
  },
  // How the promise ends, waiting at most 1 s.
  async await(state) {
    const timeout = sleep(1000).then(() => "still pending");
    try {
      return await Promise.race([state.promise.then(() => "settled"), timeout]);
    } catch (error) {
      return "rejected: " + error.message;
    }
  },
};

// A loaded Worker whose entrypoint RPC calls each run as a stateless request.
const LOADED = `
import { WorkerEntrypoint } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const steps = { ${Object.entries(steps).map(([name, step]) => step.toString()).join(", ")} };
const state = { promise: null, settle: null, ran: 0 };
export class Api extends WorkerEntrypoint {
  step(name) { return steps[name](state); }
}
export default { fetch() { return new Response("loaded"); } };
`;

// Module state outlives each stateless request: it is how one request's
// promise reaches the next.
const requests = { fetch: left(), queue: left(), held: null };

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    const [, prefix, kind, step] = path.split("/");
    if (prefix === "request" && step in steps) {
      switch (kind) {
        case "fetch":
          return new Response(await steps[step](requests.fetch));
        // The steps run in another isolate, as RPC calls to its entrypoint.
        case "rpc": {
          const api = env.LOADER.get("api", () => ({
            compatibilityDate: "2026-01-01",
            mainModule: "index.js",
            modules: { "index.js": LOADED },
          })).getEntrypoint("Api");
          return new Response(await api.step(step));
        }
        // The queue consumer leaves the promise; fetches settle and await it.
        case "queue":
          if (step !== "leave") {
            return new Response(await steps[step](requests.queue));
          }
          await env.JOBS.send("leave");
          for (let i = 0; i < 100 && requests.queue.promise === null; i++) await sleep(100);
          return new Response(requests.queue.promise === null ? "not consumed" : "left");
      }
    }
    switch (path) {
      // Leaves a promise, and ends 300 ms later.
      case "/request/hold":
        requests.held = new Promise(() => {});
        await sleep(300);
        return new Response("held");
      // Starts waiting on it while /request/hold still runs.
      case "/request/await-held":
        return new Response(await steps.await({ promise: requests.held }));
    }
    return env.PARENT.getByName("only").fetch(request);
  },
  async queue(batch) {
    steps.leave(requests.queue);
    for (const message of batch.messages) message.ack();
  },
};
"#;

/// A cron trigger whose first run leaves a promise, with a continuation,
/// and fails, so that it is retried 4 s later. The retry settles the promise,
/// then awaits it, and records what it saw in a Durable Object.
const CRON_WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Module state outlives each run in the cron cell's isolate.
const runs = { left: null, settle: null, ran: 0, count: 0 };

export class Probe extends DurableObject {
  record(seen) { return this.ctx.storage.put("seen", seen); }
  async seen() { return (await this.ctx.storage.get("seen")) ?? "nothing yet"; }
}

export default {
  async scheduled(controller, env) {
    runs.count++;
    if (runs.count === 1) {
      runs.left = new Promise((resolve) => { runs.settle = resolve; });
      runs.left.then(() => { runs.ran++; });
      throw new Error("fail, so that the trigger is retried");
    }
    runs.settle();
    await sleep(50);
    const timeout = sleep(1000).then(() => "still pending");
    let outcome;
    try {
      outcome = await Promise.race([runs.left.then(() => "settled"), timeout]);
    } catch (error) {
      outcome = "rejected: " + error.message;
    }
    await env.PROBE.getByName("only").record("ran " + runs.ran + ", " + outcome);
  },
  async fetch(request, env) {
    return new Response(await env.PROBE.getByName("only").seen());
  },
};
"#;

const CRON_WRANGLER: &str = r#"{
  "name": "cron-ended",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "triggers": { "crons": ["* * * * *"] },
  "durable_objects": { "bindings": [{ "name": "PROBE", "class_name": "Probe" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Probe"] }]
}"#;

const WRANGLER: &str = r#"{
  "name": "aborted-leftover",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [
    { "name": "PARENT", "class_name": "Parent" },
    { "name": "OTHER", "class_name": "Other" }
  ] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Parent", "Other"] }],
  "worker_loaders": [{ "binding": "LOADER" }],
  "queues": {
    "producers": [{ "binding": "JOBS", "queue": "leftover" }],
    "consumers": [{ "queue": "leftover", "max_batch_size": 1, "max_batch_timeout": 0 }]
  }
}"#;

fn body(port: u16, path: &str) -> String {
    servers::get(port, path).expect("celld still listens").1
}

fn writes(port: u16) -> (u32, String) {
    let answer = body(port, "/writes");
    let (count, error) = answer.split_once(' ').unwrap();
    (count.parse().unwrap(), error.to_string())
}

fn check(port: u16) {
    // A later run takes over the writer the aborted run left open: closing
    // it waits for the aborted run's task, which must end.
    assert_eq!(body(port, "/writer"), "writing");
    std::thread::sleep(Duration::from_millis(500));
    assert!(body(port, "/abort").contains("stopped"));
    let started = std::time::Instant::now();
    assert_eq!(body(port, "/takeover"), "took over, pong 3");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "taking the writer over took {:?}",
        started.elapsed()
    );

    // Work the aborted run's own event keeps alive stops with the run.
    assert_eq!(body(port, "/loop"), "looping");
    std::thread::sleep(Duration::from_secs(1));
    assert!(writes(port).0 >= 3, "the loop writes");
    assert!(body(port, "/abort").contains("stopped"));
    std::thread::sleep(Duration::from_secs(1));
    let (before, _) = writes(port);
    std::thread::sleep(Duration::from_secs(2));
    let (after, error) = writes(port);
    assert_eq!(
        before, after,
        "the aborted run's loop kept running: {before} -> {after}, last error {error}"
    );
    assert_eq!(body(port, "/write?a=0"), "0");

    // Work a later event of the replacement resumes does no I/O either.
    assert_eq!(body(port, "/arm"), "armed");
    assert!(body(port, "/abort").contains("stopped"));
    // The replacement run settles the promise the old run's work awaits.
    assert_eq!(body(port, "/kick"), "kicked");
    std::thread::sleep(Duration::from_secs(2));
    let attempts = body(port, "/attempts");
    // The old run's code may run up to its first I/O call (workerd stops it
    // before that), but it must not keep retrying.
    let count: u32 = attempts.split(' ').next().unwrap().parse().unwrap();
    assert!(
        count <= 1,
        "the aborted run's work kept retrying: {attempts}"
    );
    // The new run is healthy.
    assert_eq!(body(port, "/write?a=1"), "1");

    // An event of an instance that ends while it runs ends with it: it
    // answers at once, with an error, instead of waiting forever on a timer
    // its ended instance can no longer fire.
    let started = std::time::Instant::now();
    let (status, answer) = servers::get(port, "/reset-then-wait").expect("celld still listens");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the event of the reset instance took {:?}",
        started.elapsed()
    );
    assert_ne!((status, answer.as_str()), (200, "waited"));
    assert_eq!(body(port, "/write?a=2"), "2");
}

/// A promise a stateless request (a fetch, an entrypoint RPC or a queue
/// batch) left pending: settling it later drops the settlement, so its
/// continuation never runs, and awaiting it rejects, whether the wait starts
/// after its request ended or before.
fn check_requests(port: u16) {
    let ended = "rejected: This promise was created by a request that has since ended, \
                 so it can never settle.";
    for kind in ["fetch", "rpc", "queue"] {
        assert_eq!(
            body(port, &format!("/request/{kind}/leave")),
            "left",
            "{kind}"
        );
        assert_eq!(
            body(port, &format!("/request/{kind}/settle")),
            "ran 0",
            "{kind}"
        );
        assert_eq!(
            body(port, &format!("/request/{kind}/await")),
            ended,
            "{kind}"
        );
    }
    let hold = std::thread::spawn(move || body(port, "/request/hold"));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(body(port, "/request/await-held"), ended);
    assert_eq!(hold.join().unwrap(), "held");
}

fn dev_server(
    worker: &str,
    wrangler: &str,
    env: &[(&str, &str)],
) -> (tempfile::TempDir, servers::Server, u16) {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), worker).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), wrangler).unwrap();
    let (server, port) = servers::dev(project.path(), env);
    (project, server, port)
}

#[test]
fn an_aborted_runs_leftover_work_does_no_io() {
    let (_project, _server, port) = dev_server(WORKER, WRANGLER, &[]);
    check(port);
}

#[test]
fn an_ended_requests_promises_never_settle() {
    let (_project, _server, port) = dev_server(WORKER, WRANGLER, &[]);
    check_requests(port);
}

/// Each run of a cron trigger is a request of its own, as on workerd: the
/// promise an earlier run left never settles, its continuation never runs,
/// and a later run awaiting it gets workerd's error.
/// `CELLD_TEST_CRON_FIRE_NOW` runs the trigger at once rather than at the
/// next minute.
#[test]
fn an_ended_cron_runs_promises_never_settle() {
    let (_project, _server, port) = dev_server(
        CRON_WORKER,
        CRON_WRANGLER,
        &[("CELLD_TEST_CRON_FIRE_NOW", "1")],
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let seen = loop {
        let seen = body(port, "/");
        if seen != "nothing yet" || std::time::Instant::now() > deadline {
            break seen;
        }
        std::thread::sleep(Duration::from_millis(500));
    };
    assert_eq!(
        seen,
        "ran 0, rejected: This promise was created by a request that has since ended, \
         so it can never settle."
    );
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and a production celld node"]
fn an_aborted_runs_leftover_work_does_no_io_on_s3() {
    let binary = std::env::var_os("CELLD_ENDED_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_ENDED_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("aborted-leftover", binary, WRANGLER, WORKER);
    let (_node, port) = bucket.node("leftover-test", &durability);
    eprintln!("production node, durability={durability}");
    check(port);
    check_requests(port);
}
