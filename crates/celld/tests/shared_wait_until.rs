// The test starts the built binary on a generated Worker and reads the
// node's `/state`, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Durable Object request whose `waitUntil` promise another request's
//! timer settles retires once the promise settles (meln1k/cellDST#135,
//! upstream denoland/celld#289). Its driver only looked at that promise when
//! something of its own moved it, and nothing did, so the request stayed in
//! flight for good: it held a concurrent request slot, and after a deploy
//! it kept the superseded generation's isolate from ever being freed.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test shared_wait_until
//! ```
//!
//! The ignored test deploys through S3 and starts two production nodes.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test shared_wait_until \
//!   shared_wait_until_retires_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_WAIT_UNTIL_TEST_DURABILITY=fleet`, and point
//! `CELLD_WAIT_UNTIL_TEST_BINARY` at another build to run it on that one.

use std::time::{Duration, Instant};
mod servers;

/// Requests that wait on one object's shared promise.
const REQUESTS: usize = 10;
/// How long, after another request settles the shared promise, every
/// request may take to retire.
const RETIRE_WITHIN: Duration = Duration::from_secs(10);

fn worker(version: &str) -> String {
    format!(
        r#"
import {{ DurableObject }} from "cloudflare:workers";

export class Held extends DurableObject {{
  shared = null;

  fetch(request) {{
    const url = new URL(request.url);
    if (url.pathname === "/warm") return new Response(this.ctx.id.toString());
    // A later request settles the shared promise in its own turn, as the
    // timer only the first request started does in the report.
    if (url.pathname === "/release") {{
      this.release();
      return new Response("released");
    }}
    // The control adds a timer of its own after the shared one, which moved
    // its request's driver before the fix too.
    return new Response(this.hold(url.pathname === "/own"));
  }}

  // `/rpc` reaches this through an RPC call instead of `fetch`.
  hold(own = false) {{
    this.shared ??= new Promise((resolve) => {{
      this.release = resolve;
    }});
    this.ctx.waitUntil(own ? this.shared.then(() => new Promise((r) => setTimeout(r, 0))) : this.shared);
    return "{version}";
  }}
}}

export default {{
  async fetch(request, env) {{
    const url = new URL(request.url);
    const stub = env.HELD.get(env.HELD.idFromName(url.searchParams.get("object")));
    if (url.pathname === "/rpc") return new Response(await stub.hold());
    return stub.fetch(request);
  }},
}};
"#
    )
}

const WRANGLER: &str = r#"{
  "name": "shared-wait-until",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "HELD", "class_name": "Held" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Held"] }]
}"#;

/// A node the test sends requests to, and the internal port whose `/state`
/// counts what its isolates still run.
#[derive(Clone, Copy)]
struct Node {
    public: u16,
    internal: u16,
}

/// `POST /reload`, which adopts the bucket's newest deployment.
fn reload(node: Node) -> serde_json::Value {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            reqwest::Client::new()
                .post(format!("http://127.0.0.1:{}/reload", node.internal))
                .timeout(Duration::from_secs(60))
                .send()
                .await
                .expect("the node's operator listener answers")
                .json()
                .await
                .expect("a reload outcome")
        })
}

fn state(node: Node) -> serde_json::Value {
    let (status, body) = servers::get(node.internal, "/state").expect("the node's /state");
    assert_eq!(status, 200, "/state: {body}");
    serde_json::from_str(&body).expect("/state is JSON")
}

/// Requests still in flight in the cell isolates of the generation the node
/// serves.
fn cell_requests(node: Node) -> u64 {
    let state = state(node);
    let pools = state["deployment"]["isolates"]["cells"]
        .as_object()
        .unwrap_or_else(|| panic!("/state counts its cell isolates: {state}"));
    pools
        .values()
        .map(|pool| {
            pool["requests"]
                .as_u64()
                .expect("a pool counts its requests")
        })
        .sum()
}

/// Whether `node` holds the object whose id is `id`.
fn holds(node: Node, id: &str) -> bool {
    let state = state(node);
    state["deployment"]["cells"]
        .as_object()
        .unwrap_or_else(|| panic!("/state names its cells: {state}"))
        .keys()
        .any(|cell| *cell == format!("Held:{id}"))
}

/// Activate the object `object` and return the node that holds it, with
/// the requests that node had in flight before.
fn owner(nodes: &[Node], object: &str) -> (Node, u64) {
    let before: Vec<_> = nodes.iter().map(|node| cell_requests(*node)).collect();
    let (status, id) = servers::get(nodes[0].public, &format!("/warm?object={object}"))
        .expect("the object activates");
    assert_eq!(status, 200, "{object}: warm-up answered {id}");
    let owners: Vec<_> = (nodes.iter().zip(before))
        .filter(|(node, _)| holds(**node, &id))
        .collect();
    let [(owner, before)] = owners[..] else {
        panic!("{object}: {} nodes hold {id}", owners.len());
    };
    (*owner, before)
}

/// Wait up to `within` for `node` to have no more than `count` requests in
/// flight; how many it has.
fn settles_to(node: Node, count: u64, within: Duration) -> u64 {
    let deadline = Instant::now() + within;
    loop {
        let now = cell_requests(node);
        if now <= count || Instant::now() >= deadline {
            return now;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Send [`REQUESTS`] requests to `path` on a fresh object through `via`,
/// settle their shared promise with one more, and wait for the object's
/// node to be back to the requests it had in flight before. Returns what
/// went wrong.
fn check(nodes: &[Node], via: u16, path: &str, object: &str, expected: &str) -> Option<String> {
    // A request an earlier object left in flight is counted in `before`,
    // so only this object's requests can fail the check.
    let (owner, before) = owner(nodes, object);
    let warm = settles_to(owner, before, RETIRE_WITHIN);
    assert!(
        warm <= before,
        "{object}: the warm-up request did not retire"
    );
    for _ in 0..REQUESTS {
        let answer = servers::get(via, &format!("{path}?object={object}"));
        assert_eq!(answer, Some((200, expected.to_string())), "{object}");
    }
    let released = servers::get(via, &format!("/release?object={object}"));
    assert_eq!(released, Some((200, "released".to_string())), "{object}");
    let left = settles_to(owner, before, RETIRE_WITHIN).saturating_sub(before);
    (left > 0).then(|| {
        format!(
            "{object}: {left} of {REQUESTS} requests still in flight {RETIRE_WITHIN:?} after another request settled their promise"
        )
    })
}

/// The control, then the shared promise through `fetch` and through RPC,
/// on fresh objects named after `label`.
fn check_all(nodes: &[Node], via: u16, label: &str, version: &str) -> Vec<String> {
    [
        ("/own", format!("{label}-own")),
        ("/shared", format!("{label}-shared")),
        ("/rpc", format!("{label}-rpc")),
    ]
    .into_iter()
    .filter_map(|(path, object)| check(nodes, via, path, &object, version))
    .collect()
}

fn assert_none(failures: Vec<String>) {
    assert!(
        failures.is_empty(),
        "a request whose waitUntil work settled did not retire:\n{}",
        failures.join("\n")
    );
}

#[test]
fn shared_wait_until_retires() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), worker("v1")).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (server, public) = servers::dev(project.path(), &[]);
    let internal =
        servers::announced_port(&server.logs(), "celld internal listening on 127.0.0.1:")
            .expect("celld dev names its node's internal port");
    let node = Node { public, internal };
    assert_none(check_all(&[node], public, "dev", "v1"));
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn shared_wait_until_retires_on_s3() {
    let binary = std::env::var_os("CELLD_WAIT_UNTIL_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_WAIT_UNTIL_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket = servers::Bucket::deploy("wait-until", binary, WRANGLER, &worker("v1"));
    let running =
        ["wait-until-a", "wait-until-b"].map(|name| bucket.node_ports(name, &durability, &[]));
    let nodes = running.each_ref().map(|(_, public, internal)| Node {
        public: *public,
        internal: *internal,
    });
    eprintln!(
        "production nodes on {} and {}, durability={durability}",
        nodes[0].public, nodes[1].public
    );
    // Each node sends the requests once: to objects it holds and to objects
    // its peer holds.
    let mut failures = Vec::new();
    for (i, node) in nodes.iter().enumerate() {
        failures.extend(check_all(&nodes, node.public, &format!("via-{i}"), "v1"));
    }

    // A superseded generation is freed once nothing runs in it. Every cell
    // event of v1 ran there, so a request left in flight keeps it forever.
    bucket.redeploy(&worker("v2"));
    for node in &nodes {
        let reload = reload(*node);
        assert_eq!(reload["outcome"], "adopted", "{reload}");
    }
    // The reap pass that frees a drained generation runs every 30 s.
    let deadline = Instant::now() + Duration::from_secs(100);
    for (i, node) in nodes.iter().enumerate() {
        let draining = loop {
            let draining = state(*node)["deployment"]["draining"].clone();
            if draining.as_array().is_some_and(Vec::is_empty) || Instant::now() >= deadline {
                break draining;
            }
            std::thread::sleep(Duration::from_secs(1));
        };
        if draining
            .as_array()
            .is_none_or(|draining| !draining.is_empty())
        {
            failures.push(format!("node {i} still drains v1: {draining}"));
        }
    }
    assert_none(failures);
}
