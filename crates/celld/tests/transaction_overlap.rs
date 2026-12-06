// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! Transactions one event starts while others are still open run one after
//! another and commit (denoland/celld#325). They used to deadlock until the
//! 30 s `blockConcurrencyWhile()` limit reset the object: a transaction that
//! took the gate while the one ahead of it was being woken held the gate
//! while it waited for that one, which waited for the gate.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test transaction_overlap
//! ```
//!
//! The ignored test deploys through S3 and starts two production servers.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test transaction_overlap \
//!   overlapping_transactions_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_TRANSACTION_TEST_DURABILITY=fleet` for peer-backed writes.
//! `CELLD_TRANSACTION_TEST_BINARY` can select an unfixed binary for a red control.

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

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

/// One request on a fresh connection; `None` while nothing listens yet.
fn request(port: u16, path: &str) -> Option<(u16, String)> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            // Decode chunked peer-forwarded responses through the HTTP client.
            let response = reqwest::Client::new()
                .get(format!("http://127.0.0.1:{port}{path}"))
                // Longer than the 30 s limit, so a deadlock shows its rejections.
                .timeout(Duration::from_secs(45))
                .send()
                .await
                .ok()?;
            let status = response.status().as_u16();
            let body = response.text().await.expect("the complete response body");
            Some((status, body))
        })
}

const WRANGLER: &str = r#"{
  "name": "transaction-overlap",
  "main": "index.js",
  "compatibility_date": "2026-08-30",
  "durable_objects": { "bindings": [{ "name": "CELL", "class_name": "Cell" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Cell"] }]
}
"#;

// The Worker from the issue. Each transaction reads and writes its key, and
// each mode runs on its own object.
const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Cell extends DurableObject {
  tx(label, log) {
    return this.ctx.storage
      .transaction(async (t) => {
        await t.get(label);
        await t.put(label, 1);
      })
      .then(() => log.push(`${label} ok`), (e) => log.push(`${label} rejected: ${e.message}`));
  }

  async fetch(request) {
    const mode = new URL(request.url).searchParams.get("mode");
    const log = [];
    if (new URL(request.url).searchParams.has("read")) {
      // Inspect the same object through another production node, without writes.
    } else if (mode === "sequential") {
      await this.tx("a", log);
      await this.tx("b", log);
    } else if (mode === "overlap-pair") {
      await Promise.all([this.tx("a", log), this.tx("b", log)]);
    } else if (mode === "overlap-then-third") {
      const a = this.tx("a", log);
      const b = this.tx("b", log);
      await a;
      const c = this.tx("c", log);
      await Promise.all([b, c]);
    } else if (mode === "background-settle") {
      const job = (async () => {
        await this.tx("stage", log);
        await this.tx("settle", log);
      })();
      this.ctx.waitUntil(job);
      await this.tx("claim-next", log);
      await this.tx("rearm", log);
      await job;
    }
    const keys = [...(await this.ctx.storage.list()).keys()];
    return new Response(`${log.sort().join(",")} keys=${keys.join(",")}`);
  }
}

export default {
  fetch(request, env) {
    const mode = new URL(request.url).searchParams.get("mode") ?? "probe";
    return env.CELL.get(env.CELL.idFromName(mode)).fetch(request);
  },
};
"#;

#[test]
fn overlapping_transactions_in_one_event_all_commit() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("wrangler.jsonc");
    std::fs::write(project.path().join("index.js"), WORKER).expect("index.js");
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
    check_modes(&[port]);
}

fn wait_ready(server: &mut Server, port: u16) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.0.try_wait().expect("celld's status") {
            panic!("celld exited with {status}");
        }
        if request(port, "/.well-known/celld/health").is_some_and(|response| response.0 == 200) {
            break;
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn check_modes(ports: &[u16]) {
    let mut failures = Vec::new();
    for (index, (mode, expected)) in [
        ("sequential", "a ok,b ok keys=a,b"),
        ("overlap-pair", "a ok,b ok keys=a,b"),
        ("overlap-then-third", "a ok,b ok,c ok keys=a,b,c"),
        (
            "background-settle",
            "claim-next ok,rearm ok,settle ok,stage ok keys=claim-next,rearm,settle,stage",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let port = ports[index % ports.len()];
        let started = Instant::now();
        let response = request(port, &format!("/?mode={mode}")).expect("celld still listens");
        let elapsed = started.elapsed();
        eprintln!("{mode} answered after {elapsed:?}: {response:?}");
        // A deadlock ends only at the 30 s limit; a few seconds allow for a
        // slow debug build.
        if response.0 != 200 || response.1 != expected || elapsed >= Duration::from_secs(10) {
            failures.push(mode);
            continue;
        }
        let other = ports[(index + 1) % ports.len()];
        let read = request(other, &format!("/?mode={mode}&read=1")).expect("peer still listens");
        let keys = expected.split_once(" keys=").unwrap().1;
        assert!(
            read.0 == 200 && read.1 == format!(" keys={keys}"),
            "{mode} read through port {other}: {read:?}"
        );
    }
    assert!(failures.is_empty(), "failed modes: {failures:?}");
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn overlapping_transactions_on_s3() {
    let gateway =
        std::env::var_os("VERSITYGW").expect("VERSITYGW points to a VersityGW v1.11.0 binary");
    let binary = std::env::var_os("CELLD_TRANSACTION_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_celld")));
    let durability =
        std::env::var("CELLD_TRANSACTION_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    assert!(matches!(durability.as_str(), "bucket" | "fleet"));
    let root = tempfile::tempdir().expect("an isolated fleet directory");
    let objects = root.path().join("objects");
    let metadata = root.path().join("metadata");
    std::fs::create_dir_all(objects.join("transaction-overlap")).unwrap();
    std::fs::create_dir(&metadata).unwrap();
    let s3_port = free_port();
    let endpoint = format!("http://127.0.0.1:{s3_port}");
    // Disposable credentials for this loopback-only test server, never a real account.
    let env = [
        ("AWS_ACCESS_KEY_ID", "transaction-test"),
        ("AWS_SECRET_ACCESS_KEY", "transaction-test-local-only"),
        ("AWS_REGION", "us-east-1"),
        ("S3_ENDPOINT", endpoint.as_str()),
        ("CELLD_BUCKET", "s3://transaction-overlap"),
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
    while request(s3_port, "/").is_none() {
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
    let mut nodes = Vec::new();
    let mut ports = Vec::new();
    for node in ["a", "b"] {
        let port = free_port();
        let peer = format!("127.0.0.1:{}", free_port());
        let mut server = Server(
            Command::new(&binary)
                .envs(env)
                .env_remove("AWS_SESSION_TOKEN")
                .env("CELLD_NODE", format!("transaction-test-{node}"))
                .env("CELLD_WATCH", root.path().join(node))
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
        nodes.push(server);
        ports.push(port);
    }
    eprintln!("two production nodes, durability={durability}, S3={endpoint}");
    check_modes(&ports);
}
