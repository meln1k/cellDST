// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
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

use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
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
fn request(port: u16, path: &str) -> Option<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    // Longer than the 30 s limit, so a deadlock shows its rejections.
    stream
        .set_read_timeout(Some(Duration::from_secs(45)))
        .expect("a read timeout");
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
                .as_bytes(),
        )
        .expect("the request is written");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .unwrap_or_else(|error| panic!("GET {path} got no answer: {error}"));
    Some(response)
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
    if (mode === "overlap-then-third") {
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

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.0.try_wait().expect("celld's status") {
            panic!("celld exited with {status}; `celld dev` bundles with esbuild, on PATH or in CELLD_ESBUILD");
        }
        if request(port, "/.well-known/celld/health")
            .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
        {
            break;
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }

    for (mode, expected) in [
        ("overlap-then-third", "a ok,b ok,c ok keys=a,b,c"),
        (
            "background-settle",
            "claim-next ok,rearm ok,settle ok,stage ok keys=claim-next,rearm,settle,stage",
        ),
    ] {
        let started = Instant::now();
        let response = request(port, &format!("/?mode={mode}")).expect("celld still listens");
        let elapsed = started.elapsed();
        assert!(
            response.starts_with("HTTP/1.1 200") && response.ends_with(expected),
            "{mode} answered after {elapsed:?}: {response}"
        );
        // A deadlock ends only at the 30 s limit; a few seconds allow for a
        // slow debug build.
        assert!(elapsed < Duration::from_secs(10), "{mode} took {elapsed:?}");
    }
}
