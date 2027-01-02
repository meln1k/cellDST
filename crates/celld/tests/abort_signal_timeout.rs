// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A pending `AbortSignal.timeout()` does not keep a Durable Object event
//! open after it answers (denoland/celld#306). Its timer was an ordinary
//! `setTimeout`, which a completed cell event keeps alive, so every request
//! that created one held its `CELLD_MAX_CELL_REQUESTS` slot until the timer
//! fired: the 65th sequential request got `503 cell request limit reached`.
//! The signal still aborts while the handler waits on it, and a deadline of
//! 2^31 ms or more no longer wraps to zero and fires at once.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test abort_signal_timeout
//! ```
//!
//! The ignored test deploys through S3 and starts two production servers.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test abort_signal_timeout \
//!   abort_signal_timeout_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_ABORT_TEST_DURABILITY=fleet` for peer-backed writes.
//! `CELLD_ABORT_TEST_BINARY` can select an unfixed binary for a red control.

use std::path::PathBuf;
mod servers;
use servers::get as request;

const WRANGLER: &str = r#"{
  "name": "abort-signal-timeout",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "PROBE", "class_name": "Probe" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Probe"] }]
}
"#;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Probe extends DurableObject {
  async fetch(request) {
    const route = new URL(request.url).pathname;
    if (route === "/timeout-signal") {
      // Nothing awaits the signal; the handler answers at once.
      AbortSignal.timeout(60000);
    } else if (route === "/awaited-signal") {
      const signal = AbortSignal.timeout(50);
      const reason = await new Promise((resolve) =>
        signal.addEventListener("abort", () => resolve(signal.reason), { once: true }));
      return new Response(`${signal.aborted} ${reason.name}`);
    } else if (route === "/long-signal") {
      // 2^31 ms is past int32: truncated, it would fire at once.
      const signal = AbortSignal.timeout(2 ** 31);
      await new Promise((resolve) => setTimeout(resolve, 100));
      return new Response(String(signal.aborted));
    }
    return new Response("ok");
  }
}

export default {
  fetch(request, env) {
    const name = new URL(request.url).pathname;
    return env.PROBE.get(env.PROBE.idFromName(name)).fetch(request);
  },
};
"#;

/// Past the default limit of 64 slots per object.
const SEQUENTIAL: usize = 80;

fn check(ports: &[u16]) {
    for index in 0..SEQUENTIAL {
        let port = ports[index % ports.len()];
        let response = request(port, "/timeout-signal").expect("celld still listens");
        assert_eq!(
            response,
            (200, "ok".to_string()),
            "sequential request {} through port {port}",
            index + 1
        );
    }
    // The signal still fires while the handler is waiting on it.
    for &port in ports {
        let response = request(port, "/awaited-signal").expect("celld still listens");
        assert_eq!(response, (200, "true TimeoutError".to_string()));
        let response = request(port, "/long-signal").expect("celld still listens");
        assert_eq!(
            response,
            (200, "false".to_string()),
            "a 2^31 ms deadline fired"
        );
    }
}

#[test]
fn a_pending_timeout_signal_does_not_hold_a_request_slot() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("wrangler.jsonc");
    std::fs::write(project.path().join("index.js"), WORKER).expect("index.js");
    let (_server, port) = servers::dev(project.path(), &[]);
    check(&[port]);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn abort_signal_timeout_on_s3() {
    let binary = std::env::var_os("CELLD_ABORT_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_celld")));
    let durability =
        std::env::var("CELLD_ABORT_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    assert!(matches!(durability.as_str(), "bucket" | "fleet"));
    let bucket = servers::Bucket::deploy("abort-signal-timeout", binary, WRANGLER, WORKER);
    let (_a, a) = bucket.node("abort-test-a", &durability);
    let (_b, b) = bucket.node("abort-test-b", &durability);
    eprintln!("two production nodes, durability={durability}");
    check(&[a, b]);
}
