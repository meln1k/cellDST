// The test starts the built binary on a generated Worker, with a local
// upstream it fetches from, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A stateless Worker request that awaits a promise another request started
//! settles when that other request's client disconnects
//! (denoland/celld#317). The disconnect drops the fetch the first request
//! started; its promise used to stay pending, so every request awaiting it
//! hung until the handler budget. Ending the request now rejects it, as on
//! workerd.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test shared_promise_disconnect
//! ```
//!
//! The ignored test deploys through S3 and starts two production nodes.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test shared_promise_disconnect \
//!   a_disconnect_settles_shared_work_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_SHARED_TEST_DURABILITY=fleet`.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
const flights = new Map();

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const key = url.searchParams.get("key");
    // Starts the shared work and waits for it.
    if (url.pathname === "/start") {
      const flight = fetch(env.SLOW_URL)
        .then((r) => r.text())
        .catch((e) => "error: " + e.message);
      flights.set(key, flight);
      return new Response(await flight);
    }
    // Waits for the work another request started.
    if (url.pathname === "/join") {
      const flight = flights.get(key);
      if (!flight) return new Response("no flight in this isolate", { status: 409 });
      try {
        return new Response(await flight);
      } catch (e) {
        return new Response("rejected: " + e.message);
      }
    }
    return new Response("not found", { status: 404 });
  },
};
"#;

/// An upstream whose every answer takes 20 s, far past the test's waits, so
/// only the disconnect can settle the shared fetch.
fn slow_upstream() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local upstream");
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let mut stream = stream;
                let _ = stream.read(&mut [0; 4096]);
                std::thread::sleep(Duration::from_secs(20));
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nlate");
            });
        }
    });
    port
}

fn wrangler(upstream: u16) -> String {
    format!(
        r#"{{
  "name": "shared-promise-disconnect",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "vars": {{ "SLOW_URL": "http://127.0.0.1:{upstream}/slow" }}
}}"#
    )
}

/// A starts the shared fetch, B awaits it, and A's client leaves. B must
/// answer with the rejection within seconds, long before the upstream would.
/// Once with B already waiting when A leaves, once with B arriving after.
fn check(port: u16) {
    for (key, b_first) in [("waiting", true), ("after", false)] {
        let start = format!("/start?key={key}");
        let a = std::thread::spawn(move || {
            servers::get_within(port, &start, Duration::from_millis(800))
        });
        std::thread::sleep(Duration::from_millis(300));
        let join = format!("/join?key={key}");
        let b = if b_first {
            Some(std::thread::spawn(move || {
                let started = Instant::now();
                (
                    servers::get_within(port, &join, Duration::from_secs(10)),
                    started.elapsed(),
                )
            }))
        } else {
            None
        };
        assert_eq!(a.join().unwrap(), None, "A's client gives up");
        let (answer, waited) = match b {
            Some(b) => b.join().unwrap(),
            None => {
                std::thread::sleep(Duration::from_millis(500));
                let started = Instant::now();
                (
                    servers::get_within(port, &format!("/join?key={key}"), Duration::from_secs(10)),
                    started.elapsed(),
                )
            }
        };
        let (status, body) = answer.unwrap_or_else(|| {
            panic!("B ({key}) never answered after A's client left: the shared promise hangs")
        });
        assert_eq!(status, 200, "B ({key}) answered {body}");
        assert!(
            body == "rejected: This promise was created by a request that has since ended, \
                     so it can never settle.",
            "B ({key}) answered {body}"
        );
        assert!(
            waited < Duration::from_secs(5),
            "B ({key}) waited {waited:?}"
        );
    }
}

#[test]
fn a_disconnect_settles_shared_work() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(
        project.path().join("wrangler.jsonc"),
        wrangler(slow_upstream()),
    )
    .unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    check(port);
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn a_disconnect_settles_shared_work_on_s3() {
    let binary = std::env::var_os("CELLD_SHARED_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let durability =
        std::env::var("CELLD_SHARED_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    let bucket =
        servers::Bucket::deploy("shared-promise", binary, &wrangler(slow_upstream()), WORKER);
    let nodes = [
        bucket.node("shared-a", &durability),
        bucket.node("shared-b", &durability),
    ];
    for (_node, port) in &nodes {
        eprintln!("production node on {port}, durability={durability}");
        check(*port);
    }
}
