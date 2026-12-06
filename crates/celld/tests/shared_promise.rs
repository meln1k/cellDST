// The test starts the built binary on a generated project and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A stateless request that awaits a promise another request settles owns
//! what it starts after that (denoland/celld#316). V8 runs its continuation
//! inside the settling request's turn; a timer or fetch started there used to
//! be adopted by that request and cancelled when it answered, so the waiting
//! request hung to its budget.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test shared_promise
//! ```

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

mod common;
use common::DevServer;

const WORKER: &str = r#"
const flights = new Map();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const key = url.searchParams.get("key");
    if (url.pathname === "/start") {
      const flight = fetch(env.UPSTREAM + "/slow").then((r) => r.text());
      flights.set(key, flight);
      return new Response(await flight);
    }
    const flight = flights.get(key);
    if (!flight) return new Response("no flight in this isolate", { status: 409 });
    const value = await flight;
    if (url.pathname === "/timer") await sleep(300);
    if (url.pathname === "/fetch") await fetch(env.UPSTREAM + "/fast").then((r) => r.text());
    return new Response(`joined ${value}`);
  },
};
"#;

/// Answers `/slow` after a second and anything else at once.
fn upstream() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("an upstream port");
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || {
                let mut line = String::new();
                let mut reader = BufReader::new(&stream);
                reader.read_line(&mut line).ok();
                while reader.read_line(&mut String::new()).is_ok_and(|n| n > 2) {}
                if line.contains("/slow") {
                    thread::sleep(Duration::from_secs(1));
                }
                let _ = (&stream).write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                );
            });
        }
    });
    port
}

#[test]
fn a_request_resumed_by_another_requests_promise_owns_its_next_op() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(
        project.path().join("wrangler.json"),
        format!(
            r#"{{"name":"shared-promise","main":"index.js","compatibility_date":"2026-01-01",
                "vars":{{"UPSTREAM":"http://127.0.0.1:{}"}}}}"#,
            upstream()
        ),
    )
    .unwrap();
    let server = DevServer::start(project.path(), 128);
    let get = |path: &str| {
        server
            .request(path, b"Connection: close\r\n")
            .expect("celld listens")
    };

    // The starter answers when the shared fetch does, after about a second.
    // Each joiner starts its own timer or fetch once the starter's turn
    // resumes it, and must answer shortly after the starter. A joiner that
    // lost its op answers nothing, and `request` gives up after a minute.
    thread::scope(|scope| {
        let starter = scope.spawn(|| get("/start?key=k"));
        let joiners = ["/timer?key=k", "/fetch?key=k", "/join?key=k"].map(|path| {
            // Apart, so that celld serves them all from the starter's isolate.
            thread::sleep(Duration::from_millis(150));
            (path, scope.spawn(move || get(path)))
        });
        let starter = starter.join().unwrap();
        assert!(
            starter.ends_with("\r\n\r\nok"),
            "the starter answered {starter}"
        );
        for (path, joiner) in joiners {
            let response = joiner.join().unwrap();
            assert!(
                response.ends_with("\r\n\r\njoined ok"),
                "{path} answered {response}"
            );
        }
    });
}
