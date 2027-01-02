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
//! An event that ended while its instance runs is the other case: the
//! background work it started is the instance's, and does what the
//! instance's events do. A transaction such work began after a later event
//! resumed it used to be refused ("the cell event ended before it could
//! acquire an input gate"), where workerd, which runs an instance's events in
//! one context, commits it.
//!
//! ```sh
//! cargo test -p celld --test ended_contexts
//! ```
//!
//! The ignored test deploys through S3 and starts two production servers,
//! so that in fleet durability the second follows the first's writes; one
//! node alone waits for the bucket, as in bucket durability.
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
import { DurableObject, waitUntil } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Shared by every run of the facet: the module outlives an aborted run.
const shared = { kick: null, attempts: 0, last: "none", writes: 0, error: "none" };

export class Other extends DurableObject {
  // Slow responses by URL, shared by every turn that asks for one.
  models = {};
  ping(value) { return "pong " + value; }
  // A WebSocket that echoes, as a tool server does, or, on
  // /waituntil-transactions and /waituntil-fetches, the two shapes of
  // denoland/celld#300.
  fetch(request) {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    const path = new URL(request.url).pathname;
    if (path === "/waituntil-transactions") {
      server.addEventListener("message", (event) => {
        if (event.data === "start") this.ctx.waitUntil(this.transactions(server));
        else if (event.data === "complete") this.resume();
      });
    } else if (path === "/waituntil-fetches") {
      server.addEventListener("message", (event) => {
        this.ctx.waitUntil(this.turn(server, JSON.parse(event.data)));
      });
    } else {
      server.addEventListener("message", (event) => server.send(event.data));
    }
    return new Response(null, { status: 101, webSocket: client });
  }
  // One message's waitUntil() work, resumed by a later message, commits two
  // transactions one after the other.
  async transactions(socket) {
    try {
      await new Promise((resolve) => {
        this.resume = resolve;
        socket.send("waiting");
      });
      await this.ctx.storage.transaction(async (tx) => { await tx.put("first", 1); });
      await this.ctx.storage.transaction(async (tx) => { await tx.put("second", 2); });
      socket.send(JSON.stringify({
        first: await this.ctx.storage.get("first"),
        second: await this.ctx.storage.get("second"),
      }));
    } catch (error) {
      socket.send(JSON.stringify({ error: error.message }));
    }
  }
  // denoland/celld#300's first shape: a message's waitUntil() work waits
  // for a slow HTTP response, as an agent waits for its model, then
  // persists the reply in two transactions. Four sockets of one object ask
  // for the same URL in each round, and the first message's request serves
  // all four, so the other three resume on another event's I/O. Each turn
  // reports whether it joined a request that was still on its way.
  async turn(socket, { turn, url }) {
    try {
      let model = this.models[url];
      if (model === undefined) {
        model = this.models[url] = { pending: true };
        model.reply = fetch(url).then(async (response) => {
          model.pending = false;
          const text = await response.text();
          if (text !== "reply") throw new Error(`the model answered ${response.status}`);
          return text;
        });
      }
      const joined = model.pending;
      const reply = await model.reply;
      await this.ctx.storage.transaction(async (tx) => { await tx.put(`reply:${turn}`, reply); });
      await this.ctx.storage.transaction(async (tx) => {
        await tx.put("turns", ((await tx.get("turns")) ?? 0) + 1);
      });
      socket.send(JSON.stringify({ turn, joined }));
    } catch (error) {
      socket.send(JSON.stringify({ turn, error: error.message }));
    }
  }
  async turns() {
    const replies = await this.ctx.storage.list({ prefix: "reply:" });
    return `turns=${(await this.ctx.storage.get("turns")) ?? 0} replies=${replies.size}`;
  }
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
  armTimer() {
    const released = new Promise((resolve) => { this.resumeTimer = resolve; });
    this.ctx.waitUntil((async () => {
      await released;
      this.timerState = "scheduled";
      await sleep(10);
      // The timer can fire even if the driver sealed the event too early.
      // Imported waitUntil throws outside an active event.
      try {
        waitUntil(Promise.resolve());
        this.timerState = "extended";
      } catch (error) {
        this.timerState = error.message;
      }
    })());
    return "armed";
  }
  startTimer() { this.resumeTimer(); return "resumed"; }
  timerStatus() { return this.timerState; }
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
  // Background work of a live instance whose event has ended, resumed by a
  // later event of the same instance, as a tool result arriving on a
  // WebSocket resumes an agent's generation: it commits in a transaction.
  // With a URL, the transaction also calls it, as a tool call does.
  armTransaction(url) {
    const resumed = new Promise((resolve) => { shared.resume = resolve; });
    // Register outside the transaction so this timer belongs to the
    // arming event, not the later event driving the transaction.
    let startTimer;
    const timer = url && new Promise(resolve => { startTimer = resolve; }).then(() => sleep(10));
    shared.committed = "waiting";
    shared.work = (async () => {
      await resumed;
      try {
        await this.ctx.storage.transaction(async () => {
          await this.ctx.storage.put("result", 1);
          if (url) {
            await fetch(url);
            startTimer();
            await Promise.race([timer, sleep(2000).then(() => { throw new Error("timer starved"); })]);
          }
        });
        shared.committed = "committed";
      } catch (error) {
        shared.committed = "failed: " + error.message;
      }
    })();
    return "armed";
  }
  resumeTransaction() { shared.resume(); return "resumed"; }
  startGreeting(url, mode) {
    // The second RPC releases work owned by the first, already ended RPC.
    const start = new Promise(resolve => { this.resumeGreeting = resolve; });
    this.greeting = start.then(() => this.greet(url, mode));
    this.ctx.waitUntil(this.greeting);
  }
  resumeDial() { this.resumeGreeting(); }
  readGreeting() { return this.greeting; }
  async greet(url, mode) {
    const dial = mode === "dial";
    const ws = dial ? new WebSocket(url.replace("http:", "ws:"))
      : (await fetch(url, { headers: { Upgrade: "websocket" } })).webSocket;
    const messages = [];
    if (!dial && mode !== "echo") {
      // Wait for actual transport termination, not an assumed network delay.
      ws.onclose = () => messages.push("early close");
      ws.onmessage = () => messages.push("early message");
      while (ws.readyState !== WebSocket.CLOSED) await sleep(10);
      if (mode === "abandon") return messages.join(",") || "closed";
    }
    if (!dial) {
      ws.accept();
      ws.accept();
      // An async opener returns the accepted socket to its caller, which
      // installs listeners after the promise resolves in this same turn.
      await Promise.resolve();
    }
    ws.binaryType = "arraybuffer";
    return new Promise(resolve => {
      ws.onopen = () => { messages.push("open"); ws.send("echo"); };
      ws.onmessage = ({ data }) => {
        messages.push(typeof data === "string" ? data : new Uint8Array(data)[0]);
        if (data === "echo") ws.close();
      };
      ws.onclose = event => resolve([...messages, event.code].join(","));
      if (mode === "echo") ws.send("echo");
    });
  }
  // The same work, armed by an event that also opens a WebSocket, as an
  // agent opens one to its tools. The socket keeps the event's context after
  // the event has ended and taken its last claim.
  async armTransactionWithSocket() {
    const response = await this.env.OTHER.getByName("tools").fetch("http://tools/", {
      headers: { Upgrade: "websocket" },
    });
    response.webSocket.accept();
    shared.socket = response.webSocket;
    return this.armTransaction();
  }
  // The same work, armed by an event that never answers, so its budget
  // retires it while the transaction waits for the gate.
  armTransactionAndWait() {
    this.armTransaction();
    return new Promise(() => {});
  }
  // Shuts the gate for 3 s, then resumes the armed work before its block
  // starts, so the work's transaction queues behind the block.
  resumeBehindBlock() {
    this.ctx.blockConcurrencyWhile(() => sleep(3000));
    shared.resume();
    return "resumed";
  }
  // The same work, kept by the event that arms it, as an agent keeps its
  // generation: the event is idle once it answers.
  armKeptTransaction(url) {
    this.armTransaction(url);
    this.ctx.waitUntil(shared.work);
    return "armed";
  }
  // Resumes the work while this event holds the gate, so its transaction
  // rides this block.
  async resumeInsideBlock() {
    await this.ctx.blockConcurrencyWhile(async () => {
      shared.resume();
      await sleep(100);
    });
    return "resumed";
  }
  async commitNext() {
    await this.ctx.storage.transaction(async () => { await this.ctx.storage.put("next", 1); });
    return "committed";
  }
  committed() { return shared.committed; }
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
        case "/greet": {
          const child = this.facet();
          const mode = url.searchParams.get("mode");
          await child.startGreeting(url.origin + "/peer?mode=" + mode, mode);
          await child.resumeDial();
          return new Response(await Promise.race([child.readGreeting(), sleep(5000).then(() => "timeout")]));
        }
        case "/arm-timer": return new Response(await this.facet().armTimer());
        case "/start-timer": return new Response(await this.facet().startTimer());
        case "/timer-status": return new Response(await this.facet().timerStatus());
        case "/arm": return new Response(await this.facet().arm());
        case "/kick": return new Response(await this.facet().kick());
        case "/loop": return new Response(await this.facet().loop());
        case "/writer": return new Response(await this.facet().writer());
        case "/takeover": return new Response(await this.facet().takeOver());
        case "/writes": return new Response(await this.facet().writes());
        case "/arm-transaction": return new Response(await this.facet().armTransaction());
        case "/arm-transaction-with-socket": return new Response(await this.facet().armTransactionWithSocket());
        case "/resume-transaction": return new Response(await this.facet().resumeTransaction());
        case "/committed": return new Response(await this.facet().committed());
        case "/arm-transaction-and-wait": return new Response(await this.facet().armTransactionAndWait());
        case "/resume-behind-block": return new Response(await this.facet().resumeBehindBlock());
        case "/commit-next": return new Response(await this.facet().commitNext());
        case "/arm-kept-transaction": return new Response(await this.facet().armKeptTransaction(url.searchParams.get("url")));
        case "/resume-inside-block": return new Response(await this.facet().resumeInsideBlock());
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
      case "/peer": {
        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        const mode = new URL(request.url).searchParams.get("mode");
        if (mode !== "close") {
          server.send(new Uint8Array([42]));
          server.send("ready");
        }
        if (mode === "overflow") server.send(new Uint8Array(1024 * 1024));
        else if (mode === "echo" || mode === "dial") server.onmessage = event => server.send(event.data);
        else server.close(1000, "done");
        return new Response(null, { status: 101, webSocket: client });
      }
      // Leaves a promise, and ends 300 ms later.
      case "/request/hold":
        requests.held = new Promise(() => {});
        await sleep(300);
        return new Response("held");
      // Starts waiting on it while /request/hold still runs.
      case "/request/await-held":
        return new Response(await steps.await({ promise: requests.held }));
      // The client of denoland/celld#300: starts the work, resumes it, and
      // answers what it reports, waiting at most 5 s.
      case "/waituntil-transactions": {
        const response = await env.OTHER.getByName("waituntil").fetch(
          "http://other/waituntil-transactions",
          { headers: { Upgrade: "websocket" } },
        );
        const socket = response.webSocket;
        socket.accept();
        const reply = () => new Promise((resolve) => {
          socket.addEventListener("message", (event) => resolve(event.data), { once: true });
        });
        const waiting = reply();
        socket.send("start");
        await waiting;
        const report = reply();
        socket.send("complete");
        return new Response(await Promise.race([report, sleep(5000).then(() => "no answer")]));
      }
      // A model that answers late.
      case "/slow":
        await sleep(100);
        return new Response("reply");
      // The client of denoland/celld#300's first shape: four sockets to one
      // object, five rounds of a turn on each. Answers each turn that
      // failed, each round in which more than one turn did not join another's
      // request, then what the object committed, waiting at most 10 s a round.
      case "/waituntil-fetches": {
        const other = env.OTHER.getByName("fetches");
        const slow = `${new URL(request.url).origin}/slow`;
        const sockets = await Promise.all([0, 1, 2, 3].map(async () => {
          const response = await other.fetch("http://other/waituntil-fetches", {
            headers: { Upgrade: "websocket" },
          });
          response.webSocket.accept();
          return response.webSocket;
        }));
        const failed = [];
        for (let round = 0; round < 5; round++) {
          const late = sleep(10000);
          const replies = sockets.map((socket, index) => {
            const turn = `${index}-${round}`;
            const reply = new Promise((resolve) => {
              const answer = (event) => {
                const data = JSON.parse(event.data);
                if (data.turn !== turn) return;
                socket.removeEventListener("message", answer);
                resolve(data);
              };
              socket.addEventListener("message", answer);
            });
            socket.send(JSON.stringify({ turn, url: `${slow}?round=${round}` }));
            return Promise.race([reply, late.then(() => ({ turn, error: "no answer" }))]);
          });
          let alone = 0;
          for (const reply of await Promise.all(replies)) {
            if (reply.error !== undefined) failed.push(`${reply.turn}: ${reply.error}`);
            else if (!reply.joined) alone++;
          }
          if (alone > 1) failed.push(`round ${round}: ${alone} turns did not join the pending request`);
        }
        for (const socket of sockets) socket.close();
        return new Response([...failed, await other.turns()].join("\n"));
      }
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
fn a_facet_receives_the_upgrade_greeting_after_accept_in_wire_order() {
    let (_project, _server, port) = dev_server(WORKER, WRANGLER, &[]);
    for (mode, expected) in [
        ("echo", "42,ready,echo,1000"),
        ("greeting", "42,ready,1000"),
        ("close", "1000"),
        ("abandon", "closed"),
        ("overflow", "42,ready,1009"),
    ] {
        assert_eq!(
            body(port, &format!("/greet?mode={mode}")),
            expected,
            "{mode}"
        );
    }
}

#[test]
fn a_background_facet_constructor_receives_host_events_without_polling() {
    let (_project, _server, port) = dev_server(WORKER, WRANGLER, &[]);
    assert_eq!(body(port, "/greet?mode=dial"), "open,42,ready,echo,1000");
}

#[test]
fn an_aborted_runs_leftover_work_does_no_io() {
    let (_project, _server, port) = dev_server(WORKER, WRANGLER, &[]);
    check(port);
}

/// Background work its event no longer holds commits a transaction once a
/// later event of its instance resumes it.
fn check_background(port: u16) {
    // denoland/celld#300's reproduction: the work a WebSocket message keeps
    // with waitUntil(), resumed by the next message.
    assert_eq!(
        body(port, "/waituntil-transactions"),
        r#"{"first":1,"second":2}"#
    );
    // Its first shape: four sockets' work, resumed each round by the slow
    // HTTP response one socket's event fetched, 20 turns of two
    // transactions in all.
    assert_eq!(body(port, "/waituntil-fetches"), "turns=20 replies=20");
    assert_eq!(body(port, "/arm-transaction"), "armed");
    assert_eq!(body(port, "/resume-transaction"), "resumed");
    assert_eq!(settled_transaction(port), "committed");
    // The same, when a WebSocket the ended event opened keeps its context: a
    // context that takes no more claims does not hold the work back either.
    assert_eq!(body(port, "/arm-transaction-with-socket"), "armed");
    // Long enough for the arming event to end.
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(body(port, "/resume-transaction"), "resumed");
    assert_eq!(settled_transaction(port), "committed");
    // The same, when the work resumes inside a block another event holds:
    // its transaction rides that block.
    assert_eq!(body(port, "/arm-transaction"), "armed");
    assert_eq!(body(port, "/resume-inside-block"), "resumed");
    assert_eq!(settled_transaction(port), "committed");
}

/// How the armed work's transaction ended, waiting at most 5 s.
fn settled_transaction(port: u16) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let committed = body(port, "/committed");
        if committed != "waiting" || std::time::Instant::now() > deadline {
            return committed;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_live_instances_background_work_commits_transactions() {
    let (_project, _server, port) = dev_server(WORKER, WRANGLER, &[]);
    check_background(port);
}

/// A transaction whose event retires while it waits for the gate rejects
/// with the gate's refusal and gives up its place in the object's
/// transaction queue. It used to resolve its block to nothing: the caller got
/// a TypeError, and the next transaction held the gate while it waited for
/// that place until the 30 s block limit reset the object.
#[test]
fn a_transaction_whose_event_retires_in_the_gate_queue_frees_its_place() {
    // The event that arms the work never answers, so the handler budget is
    // what retires it, 2 s in, while a block still holds the gate.
    let (_project, _server, port) =
        dev_server(WORKER, WRANGLER, &[("CELLD_HANDLER_BUDGET_S", "2")]);
    let waiting = std::thread::spawn(move || servers::get(port, "/arm-transaction-and-wait"));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(body(port, "/resume-behind-block"), "resumed");
    // Any request the block holds back would run out of budget too.
    std::thread::sleep(Duration::from_millis(3500));
    assert_eq!(
        settled_transaction(port),
        "failed: the cell event ended before it could acquire an input gate"
    );
    // Behind a place never freed, this one would wait out its budget.
    assert_eq!(body(port, "/commit-next"), "committed");
    let _ = waiting.join();
}

fn idle_server(barrier: &std::path::Path) -> (tempfile::TempDir, servers::Server, u16) {
    dev_server(
        WORKER,
        WRANGLER,
        &[("CELLD_TEST_IDLE_BARRIER", barrier.to_str().unwrap())],
    )
}

/// An event that is idle stays alive while a later event's turn uses it to
/// start a transaction for the work it left: the transaction commits. Such an
/// event used to be retired regardless when the later turn ran between its
/// idle verdict and its retirement, and the transaction was refused.
/// `CELLD_TEST_IDLE_BARRIER` holds the idle event between the two, and a
/// tool server the transaction calls holds the transaction open, so the
/// retirement comes while the later event's claim is held.
#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "CELLD_TEST_IDLE_BARRIER exists only in builds with debug assertions"
)]
fn an_idle_event_drives_a_timer_its_cross_entry_transaction_awaits() {
    let barriers = tempfile::tempdir().unwrap();
    let barrier = barriers.path().join("go");
    let (_project, _server, port) = idle_server(&barrier);
    let tools = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let arm = format!(
        "/arm-kept-transaction?url=http://127.0.0.1:{}/",
        tools.local_addr().unwrap().port()
    );
    assert_eq!(body(port, &arm), "armed");
    // The arming event has answered, and waits, found idle, at the barrier.
    wait_for_file(&barrier.with_extension("idle"));
    // A later event resumes the work: its transaction takes the gate, with
    // a claim on the idle event, and calls the tool server.
    let resuming = std::thread::spawn(move || body(port, "/resume-transaction"));
    let (mut call, _) = tools.accept().unwrap();
    use std::io::{Read, Write};
    let _ = call.read(&mut [0; 4096]).unwrap();
    // The idle event acts on its verdict while the transaction is open.
    std::fs::write(&barrier, "").unwrap();
    wait_for_file(&barrier.with_extension("acted"));
    // Only now let the transaction schedule work on the idle driver.
    call.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
        .unwrap();
    assert_eq!(resuming.join().unwrap(), "resumed");
    assert_eq!(settled_transaction(port), "committed");
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "CELLD_TEST_IDLE_BARRIER exists only in builds with debug assertions"
)]
fn an_idle_event_keeps_wait_until_open_for_a_handed_timer() {
    let barriers = tempfile::tempdir().unwrap();
    let barrier = barriers.path().join("go");
    let (_project, _server, port) = idle_server(&barrier);
    assert_eq!(body(port, "/arm-timer"), "armed");
    wait_for_file(&barrier.with_extension("idle"));
    // The second turn resumes the first event's work after its driver
    // observed an empty op set, before the driver acts on that observation.
    assert_eq!(body(port, "/start-timer"), "resumed");
    assert_eq!(body(port, "/timer-status"), "scheduled");
    std::fs::write(&barrier, "").unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while body(port, "/timer-status") == "scheduled" && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(body(port, "/timer-status"), "extended");
}

fn wait_for_file(path: &std::path::Path) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "{path:?} never appeared"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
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
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn an_aborted_runs_leftover_work_does_no_io_on_s3() {
    let binary = std::env::var_os("CELLD_ENDED_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_ENDED_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("aborted-leftover", binary, WRANGLER, WORKER);
    let (node, port) = bucket.node("leftover-test", &durability);
    let (_follower, _) = bucket.node("leftover-follower", &durability);
    // The node takes its follower in the background; until then its writes
    // still wait for the bucket.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while durability == "fleet" && !node.logs().contains("fleet acks enabled") {
        assert!(std::time::Instant::now() < deadline, "no follower joined");
        std::thread::sleep(Duration::from_millis(100));
    }
    eprintln!("two production nodes, durability={durability}");
    check_background(port);
    check(port);
    check_requests(port);
}
