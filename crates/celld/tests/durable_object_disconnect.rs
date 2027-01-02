// The test starts the built binary on a generated Worker, with a local
// origin it fetches from, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A timer or fetch a Durable Object starts outlives the request or alarm
//! that started it, when that request's client disconnects or its handler
//! throws (meln1k/cellDST#139, upstream denoland/celld#294). The object keeps the promise for later
//! requests, as a lazily started resource does (`this.ready ??= init()`);
//! dropping the work with the request left that promise pending, so every
//! later request to the object hung.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test durable_object_disconnect
//! ```
//!
//! The ignored test deploys through S3 and starts two production nodes.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test durable_object_disconnect \
//!   shared_work_outlives_its_request_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_DISCONNECT_TEST_DURABILITY=fleet`, and point
//! `CELLD_DISCONNECT_TEST_BINARY` at another build to run it on that one.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::{Duration, Instant};
mod servers;

/// How long the shared work takes: far longer than the first client waits.
const WORK: Duration = Duration::from_millis(2500);
/// When the first client gives up, well after the object has started the
/// work and well before the work ends.
const CANCEL_AFTER: Duration = Duration::from_millis(700);
/// How long a request that must answer may take.
const ANSWER_WITHIN: Duration = Duration::from_secs(10);

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

const sleep = (ms) => new Promise((resolve) => setTimeout(() => resolve("timer fired"), ms));

export class Lazy extends DurableObject {
  requests = 0;
  // How many of the object's requests saw their client disconnect.
  aborted = 0;
  // When each run of `alarm()` started.
  alarmRuns = [];

  async fetch(request) {
    const url = new URL(request.url);
    // Activates the object before any work, and names it.
    if (url.pathname === "/warm") return new Response(this.ctx.id.toString());
    const work = Number(url.searchParams.get("ms"));
    const request_number = ++this.requests;
    request.signal.addEventListener("abort", () => this.aborted++);
    switch (url.pathname) {
      case "/timer":
        this.ready ??= sleep(work);
        break;
      case "/fetch":
        this.ready ??= fetch(this.env.ORIGIN_URL).then((r) => r.text());
        break;
      case "/wait-until":
        this.ready ??= sleep(work);
        this.ctx.waitUntil(this.ready);
        break;
      case "/timer-throw":
        this.ready ??= sleep(work);
        if (request_number === 1) throw new Error("the first request throws");
        break;
      case "/fetch-throw":
        this.ready ??= fetch(this.env.ORIGIN_URL).then((r) => r.text());
        if (request_number === 1) throw new Error("the first request throws");
        break;
      case "/arm":
        await this.ctx.storage.put("ms", work);
        await this.ctx.storage.setAlarm(Date.now());
        return new Response("armed");
      case "/after-alarm": {
        // Waits for the alarm's retry, then for the work its first run
        // started.
        const deadline = Date.now() + 30000;
        while (this.alarmRuns.length < 2 && Date.now() < deadline) await sleep(50);
        if (this.alarmRuns.length < 2) {
          return new Response(`the alarm ran ${this.alarmRuns.length} times`, { status: 500 });
        }
        const gap = this.alarmRuns[1] - this.alarmRuns[0];
        return new Response(`${await this.ready}, retry ${gap < 10000 ? "prompt" : `after ${gap} ms`}`);
      }
      default:
        return new Response("not found", { status: 404 });
    }
    const result = await this.ready;
    return new Response(`${result}, request ${request_number}, aborted ${this.aborted}`);
  }

  // The `/timer` work, reached through an RPC call instead of `fetch`. An
  // RPC call has no `request.signal`.
  async timer(work, throwFirst) {
    const request_number = ++this.requests;
    this.ready ??= sleep(work);
    if (throwFirst && request_number === 1) throw new Error("the first call throws");
    return `${await this.ready}, request ${request_number}`;
  }

  // Starts the work and throws, once; its retry, due 2 s later, finds the
  // work started. The 30 s timer is work the object keeps past the retry:
  // a caller that waited for it before it retried would hold the retry past
  // the 15 s operation deadline (denoland/celld#228).
  async alarm() {
    this.alarmRuns.push(Date.now());
    this.ready ??= sleep(Number(await this.ctx.storage.get("ms")));
    this.kept ??= sleep(30000);
    if (this.alarmRuns.length === 1) throw new Error("the alarm throws");
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const stub = env.LAZY.get(env.LAZY.idFromName(url.searchParams.get("object")));
    const rpc = { "/rpc-timer": false, "/rpc-throw": true }[url.pathname];
    if (rpc !== undefined) {
      return new Response(await stub.timer(Number(url.searchParams.get("ms")), rpc));
    }
    return stub.fetch(request);
  },
};
"#;

/// An origin that answers every request after [`WORK`].
fn slow_origin() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local origin");
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let mut stream = stream;
                let _ = stream.read(&mut [0; 4096]);
                std::thread::sleep(WORK);
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 15\r\nConnection: close\r\n\r\norigin answered",
                );
            });
        }
    });
    port
}

fn wrangler(origin: u16) -> String {
    format!(
        r#"{{
  "name": "durable-object-disconnect",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "compatibility_flags": ["enable_request_signal"],
  "vars": {{ "ORIGIN_URL": "http://127.0.0.1:{origin}/" }},
  "durable_objects": {{ "bindings": [{{ "name": "LAZY", "class_name": "Lazy" }}] }},
  "migrations": [{{ "tag": "v1", "new_sqlite_classes": ["Lazy"] }}]
}}"#
    )
}

/// A node the test sends requests to: its public port, and for a
/// production node the internal one, whose `/state` names its cells.
#[derive(Clone, Copy)]
struct Node {
    public: u16,
    internal: Option<u16>,
}

/// Whether `node` holds the object whose id is `id`. `celld dev` is the
/// only node there is.
fn holds(node: Node, id: &str) -> bool {
    let Some(internal) = node.internal else {
        return true;
    };
    let (status, body) = servers::get(internal, "/state").expect("the node's /state");
    assert_eq!(status, 200, "/state: {body}");
    let state: serde_json::Value = serde_json::from_str(&body).expect("/state is JSON");
    state["deployment"]["cells"]
        .as_object()
        .unwrap_or_else(|| panic!("/state names its cells: {state}"))
        .keys()
        .any(|cell| *cell == format!("Lazy:{id}"))
}

/// Which node a request goes through: the object's, or its peer's.
#[derive(Clone, Copy, Debug)]
enum Via {
    Owner,
    Peer,
}

/// How the request that starts the work ends.
#[derive(Clone, Copy, PartialEq)]
enum First {
    /// Its client gives up after [`CANCEL_AFTER`].
    GivesUp,
    /// Its handler throws, and the client gets a 500.
    Throws,
}

/// Activate a fresh object named `object`, and return the public port of
/// the node a request goes through to reach it: the node that holds it, or
/// its peer (the same node when there is only one).
fn activate(nodes: &[Node], object: &str) -> impl Fn(Via) -> u16 {
    let (status, id) = servers::get(nodes[0].public, &format!("/warm?object={object}"))
        .expect("the object activates");
    assert_eq!(status, 200, "{object}: warm-up answered {id}");
    let owners: Vec<_> = nodes.iter().filter(|node| holds(**node, &id)).collect();
    let [owner] = owners[..] else {
        panic!("{object}: {} nodes hold {id}", owners.len());
    };
    let owner = owner.public;
    let peer = (nodes.iter())
        .map(|node| node.public)
        .find(|port| *port != owner)
        .unwrap_or(owner);
    move |via| match via {
        Via::Owner => owner,
        Via::Peer => peer,
    }
}

/// For each kind of shared work, on a fresh object: the first request,
/// through `first`, starts the work and its client gives up, or its handler
/// throws, before the work ends; a second request, through `second`, must
/// get the work's result from the same instance, which the body's request
/// count shows.
///
/// `label` keeps the objects of separate calls apart. Returns what went
/// wrong, one line per kind of work.
fn check(nodes: &[Node], [first, second]: [Via; 2], label: &str) -> Vec<String> {
    let ms = WORK.as_millis();
    let mut failures = Vec::new();
    for (kind, how, expected) in [
        // The object saw the first client leave, so the disconnect reached
        // it and did not take the work with it.
        ("timer", First::GivesUp, "timer fired, request 2, aborted 1"),
        (
            "fetch",
            First::GivesUp,
            "origin answered, request 2, aborted 1",
        ),
        (
            "timer-throw",
            First::Throws,
            "timer fired, request 2, aborted 0",
        ),
        (
            "fetch-throw",
            First::Throws,
            "origin answered, request 2, aborted 0",
        ),
        // Controls, which kept the work before the fix too: `waitUntil`,
        // and an RPC call whose caller disconnects or whose method throws.
        (
            "wait-until",
            First::GivesUp,
            "timer fired, request 2, aborted 1",
        ),
        ("rpc-timer", First::GivesUp, "timer fired, request 2"),
        ("rpc-throw", First::Throws, "timer fired, request 2"),
    ] {
        let object = format!("{label}-{kind}");
        let through = activate(nodes, &object);
        let path = format!("/{kind}?object={object}&ms={ms}");
        let started = Instant::now();
        let first_answer = servers::get_within(
            through(first),
            &path,
            match how {
                First::GivesUp => CANCEL_AFTER,
                First::Throws => ANSWER_WITHIN,
            },
        );
        let first_ok = matches!(
            (how, &first_answer),
            (First::GivesUp, None) | (First::Throws, Some((500, _)))
        );
        if !first_ok {
            failures.push(format!(
                "{label} /{kind}: the first request answered {first_answer:?}"
            ));
            continue;
        }
        let answer = servers::get_within(through(second), &path, ANSWER_WITHIN);
        let waited = started.elapsed();
        eprintln!("{label} /{kind}: {answer:?} after {waited:?} from the first request");
        if answer != Some((200, expected.to_string())) {
            failures.push(format!("{label} /{kind}: {answer:?} after {waited:?}"));
        }
    }
    // An alarm that starts the work and throws: a request through `second`
    // waits for the alarm's retry, then gets the work's result.
    let object = format!("{label}-alarm-throw");
    let through = activate(nodes, &object);
    let armed = servers::get(through(first), &format!("/arm?object={object}&ms={ms}"));
    assert_eq!(
        armed,
        Some((200, "armed".to_string())),
        "{label}: the alarm is set"
    );
    let started = Instant::now();
    let answer = servers::get_within(
        through(second),
        &format!("/after-alarm?object={object}"),
        Duration::from_secs(45),
    );
    eprintln!(
        "{label} alarm-throw: {answer:?} after {:?}",
        started.elapsed()
    );
    if answer != Some((200, "timer fired, retry prompt".to_string())) {
        failures.push(format!(
            "{label} alarm-throw: {answer:?} after {:?}",
            started.elapsed()
        ));
    }
    failures
}

fn assert_none(failures: Vec<String>) {
    assert!(
        failures.is_empty(),
        "a later request did not get the work an earlier one started:\n{}",
        failures.join("\n")
    );
}

#[test]
fn shared_work_outlives_its_request() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(
        project.path().join("wrangler.jsonc"),
        wrangler(slow_origin()),
    )
    .unwrap();
    let (_server, public) = servers::dev(project.path(), &[]);
    let node = Node {
        public,
        internal: None,
    };
    assert_none(check(&[node], [Via::Owner, Via::Owner], "dev"));
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn shared_work_outlives_its_request_on_s3() {
    let binary = std::env::var_os("CELLD_DISCONNECT_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_DISCONNECT_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("do-disconnect", binary, &wrangler(slow_origin()), WORKER);
    let running =
        ["disconnect-a", "disconnect-b"].map(|name| bucket.node_ports(name, &durability, &[]));
    let nodes = running.each_ref().map(|(_, public, internal)| Node {
        public: *public,
        internal: Some(*internal),
    });
    eprintln!(
        "production nodes on {} and {}, durability={durability}",
        nodes[0].public, nodes[1].public
    );
    // The cancelled request and the one after it reach the object's node
    // directly and through its peer.
    let mut failures = Vec::new();
    for route in [
        [Via::Owner, Via::Owner],
        [Via::Peer, Via::Owner],
        [Via::Owner, Via::Peer],
        [Via::Peer, Via::Peer],
    ] {
        let label = format!("{:?}-{:?}", route[0], route[1]).to_lowercase();
        failures.extend(check(&nodes, route, &label));
    }
    assert_none(failures);
}
