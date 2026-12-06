// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A parent Durable Object that a `blockConcurrencyWhile()` timeout resets,
//! or that `ctx.abort()` stops, takes its facets down with it, as on workerd.
//! The run of a facet that the old instance started used to keep running
//! beside the run its replacement starts, on the same database file through
//! a second connection: its timers, sockets and `waitUntil()` work went on,
//! and a write transaction it held made the new run's storage fail with
//! `database is locked`.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test facet_reset
//! ```
//!
//! The ignored test deploys through S3 and starts a production server.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test facet_reset \
//!   a_parent_reset_stops_its_facets_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_FACET_TEST_DURABILITY=fleet`.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Child extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.born = String(Date.now()) + Math.random();
  }
  // Writes in a transaction held for most of each second, until stopped.
  churn() {
    const born = this.born;
    this.ctx.waitUntil((async () => {
      for (let i = 1; i < 1000; i++) {
        try {
          await this.ctx.storage.transaction(async () => {
            this.ctx.storage.kv.put("churn", born + ":" + i);
            await sleep(900);
          });
        } catch {}
        await sleep(50);
      }
    })());
    return born;
  }
  churned() { return this.ctx.storage.kv.get("churn") ?? null; }
  async write(value) {
    await this.ctx.storage.transaction(async () => {
      this.ctx.storage.kv.put("value", value);
    });
    return value;
  }
}

export class Parent extends DurableObject {
  facet() {
    return this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
  }
  async fetch(request) {
    const url = new URL(request.url);
    const arg = url.searchParams.get("a");
    try {
      switch (url.pathname) {
        case "/churn": return new Response(await this.facet().churn());
        case "/churned": return new Response(String(await this.facet().churned()));
        case "/write": return new Response(await this.facet().write(arg));
        case "/abort":
          this.ctx.abort(new Error("stopped"));
          return new Response("unreachable");
        case "/block":
          await this.ctx.blockConcurrencyWhile(() => sleep(60_000));
          return new Response("unreachable");
      }
    } catch (error) {
      return new Response("error: " + error.message, { status: 500 });
    }
    return new Response("not found", { status: 404 });
  }
}

export default {
  fetch(request, env) {
    return env.PARENT.getByName("only").fetch(request);
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "facet-reset",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "PARENT", "class_name": "Parent" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Parent"] }]
}"#;

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free local port")
        .port()
}

/// One GET on a fresh connection; `None` while nothing listens yet.
fn get(port: u16, path: &str) -> Option<(u16, String)> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let response = reqwest::Client::new()
                .get(format!("http://127.0.0.1:{port}{path}"))
                .timeout(Duration::from_secs(90))
                .send()
                .await
                .ok()?;
            let status = response.status().as_u16();
            Some((status, response.text().await.ok()?))
        })
}

fn body(port: u16, path: &str) -> String {
    get(port, path).expect("celld still listens").1
}

fn wait_ready(server: &mut Server, port: u16) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.0.try_wait().expect("celld's status") {
            panic!("celld exited with {status}");
        }
        if get(port, "/.well-known/celld/health").is_some_and(|response| response.0 == 200) {
            return;
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn check(port: u16) {
    // The block outlives its 30 s limit, which resets the parent.
    replaced(port, "/block", "blockConcurrencyWhile", 0);
    // `ctx.abort()` terminates the event that stops the facets.
    replaced(port, "/abort", "stopped", 5);
}

/// The facet churns; `stop` replaces the parent; the replacement's run of
/// the facet then writes at once and the old run writes nothing more.
fn replaced(port: u16, stop: &str, answer: &str, first: usize) {
    let old = body(port, "/churn");
    std::thread::sleep(Duration::from_secs(2));
    assert!(body(port, "/churned").starts_with(&old), "the facet churns");

    let stopped = body(port, stop);
    assert!(stopped.contains(answer), "{stop} answered {stopped}");

    // The replacement's run writes at once, every time: no old run holds the
    // database's write lock between its transactions.
    for attempt in first..first + 5 {
        let started = Instant::now();
        let written = body(port, &format!("/write?a={attempt}"));
        assert_eq!(
            written,
            attempt.to_string(),
            "write {attempt} answered {written}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "write {attempt} waited {:?}",
            started.elapsed()
        );
    }

    // And the old run writes nothing more.
    let after = body(port, "/churned");
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        body(port, "/churned"),
        after,
        "after {stop}, the old run still writes"
    );
}

#[test]
fn a_parent_reset_stops_its_facets() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let port = free_port();
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_celld"))
            .arg("dev")
            .arg(project.path())
            .args(["--no-watch", "--port", &port.to_string()])
            .stdout(Stdio::null())
            .spawn()
            .expect("celld starts"),
    );
    wait_ready(&mut server, port);
    check(port);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and a production celld node"]
fn a_parent_reset_stops_its_facets_on_s3() {
    let gateway =
        std::env::var_os("VERSITYGW").expect("VERSITYGW points to a VersityGW v1.11.0 binary");
    let binary = std::env::var_os("CELLD_FACET_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_FACET_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let root = tempfile::tempdir().expect("an isolated node directory");
    let objects = root.path().join("objects");
    let metadata = root.path().join("metadata");
    std::fs::create_dir_all(objects.join("facet-reset")).unwrap();
    std::fs::create_dir(&metadata).unwrap();
    let s3_port = free_port();
    let endpoint = format!("http://127.0.0.1:{s3_port}");
    // Disposable credentials for this loopback-only test server, never a real account.
    let env = [
        ("AWS_ACCESS_KEY_ID", "facet-test"),
        ("AWS_SECRET_ACCESS_KEY", "facet-test-local-only"),
        ("AWS_REGION", "us-east-1"),
        ("S3_ENDPOINT", endpoint.as_str()),
        ("CELLD_BUCKET", "s3://facet-reset"),
    ];
    let mut s3 = Server(
        Command::new(gateway)
            .env("ROOT_ACCESS_KEY_ID", env[0].1)
            .env("ROOT_SECRET_ACCESS_KEY", env[1].1)
            .args([
                "--port",
                &format!("127.0.0.1:{s3_port}"),
                "posix",
                "--fsync",
                "--sidecar",
            ])
            .arg(&metadata)
            .arg(&objects)
            .stdout(Stdio::null())
            .spawn()
            .expect("the S3 server starts"),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    while get(s3_port, "/").is_none() {
        assert!(s3.0.try_wait().unwrap().is_none(), "the S3 server exited");
        assert!(Instant::now() < deadline, "the S3 server did not start");
        std::thread::sleep(Duration::from_millis(100));
    }
    std::fs::write(root.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    std::fs::write(root.path().join("index.js"), WORKER).unwrap();
    assert!(Command::new(&binary)
        .envs(env)
        .env_remove("AWS_SESSION_TOKEN")
        .arg("deploy")
        .arg(root.path())
        .status()
        .expect("deploy through S3")
        .success());
    let port = free_port();
    let peer = format!("127.0.0.1:{}", free_port());
    let mut server = Server(
        Command::new(&binary)
            .envs(env)
            .env_remove("AWS_SESSION_TOKEN")
            .env("CELLD_NODE", "facet-test")
            .env("CELLD_WATCH", root.path().join("node"))
            .env("CELLD_DURABILITY", &durability)
            .args([
                "--listen",
                &format!("127.0.0.1:{port}"),
                "--internal-listen",
                &peer,
                "--advertise",
                &peer,
            ])
            .stdout(Stdio::null())
            .spawn()
            .expect("the production server starts"),
    );
    wait_ready(&mut server, port);
    eprintln!("production node, durability={durability}, S3={endpoint}");
    check(port);
}
