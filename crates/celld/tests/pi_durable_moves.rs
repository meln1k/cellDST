// The test starts the built binary and a local proxy, and talks to both over
// plain sockets, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A real coding agent keeps its model call when celld moves its cell. The
//! agent is pi-durable in the pi-celld app (https://github.com/meln1k/pi-celld),
//! on OpenCode Go's Muse Ember 1.1 Free, or the model `PI_MODEL` names, such as
//! `deepseek-v4.1-flash` (DeepSeek V4.1 Flash 1017). Its model calls go through a local
//! proxy that counts the ones that stream an answer, and notices one cut
//! before its stream ended.
//!
//! Two moves land in the middle of a streaming turn:
//!
//! - a drain: the node holding the session stops, and a peer takes the
//!   session over;
//! - a deploy: the node adopts a new version of the app.
//!
//! In both, the turn finishes with its first model call, which no move cut,
//! and the session then runs on its new home. Before graceful moves, both cut
//! the stream, and pi-durable's recovery alarm paid for the turn again.
//!
//! Build pi-celld with Muse Ember first (`deno task build`; the model is not
//! yet in pi-ai's table, so the build needs the test shim that adds it and
//! honours `OPENCODE_BASE_URL`), then:
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw PI_CELLD=/path/to/pi-celld OPENCODE_API_KEY=... \
//!   cargo test -p celld --test pi_durable_moves -- --ignored --nocapture
//! ```

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;

mod servers;

/// The OpenCode Go model the agent runs on, unless `PI_MODEL` names another.
const DEFAULT_MODEL: &str = "muse-ember-1.1-free";
/// Long enough to stream for several seconds at Muse Ember's pace, so a
/// move lands in the middle of it.
const PROMPT: &str = "This is a streaming test of a long reply; your output limit is far \
                      larger than it needs. Without using any tools, count from 1 to 3000 in \
                      English words, one number per line, nothing else. After the last line \
                      write END_OF_COUNT.";

/// The model calls the proxy saw.
#[derive(Default)]
struct Calls {
    started: AtomicUsize,
    /// Streamed to its end.
    finished: AtomicUsize,
    /// Dropped before its end: the caller went away mid-answer.
    cut: AtomicUsize,
}

impl Calls {
    fn get(&self) -> (usize, usize, usize) {
        (
            self.started.load(Ordering::SeqCst),
            self.finished.load(Ordering::SeqCst),
            self.cut.load(Ordering::SeqCst),
        )
    }
}

/// Counts one model call as finished or cut when its body goes away.
struct Tally {
    calls: Arc<Calls>,
    ended: bool,
    status: u16,
    bytes: usize,
    started: Instant,
}

impl Drop for Tally {
    fn drop(&mut self) {
        let (counter, how) = if self.ended {
            (&self.calls.finished, "finished")
        } else {
            (&self.calls.cut, "CUT")
        };
        counter.fetch_add(1, Ordering::SeqCst);
        eprintln!(
            "model call {how}: status {}, {} bytes in {:?}",
            self.status,
            self.bytes,
            self.started.elapsed()
        );
    }
}

type ProxyBody = http_body_util::combinators::BoxBody<Bytes, std::io::Error>;

/// Forward one request to OpenCode, streaming the answer back.
async fn forward(
    request: hyper::Request<hyper::body::Incoming>,
    client: reqwest::Client,
    calls: Arc<Calls>,
) -> Result<hyper::Response<ProxyBody>, std::io::Error> {
    let (parts, body) = request.into_parts();
    let model_call = parts.method == hyper::Method::POST
        && ["/responses", "/chat/completions", "/messages"]
            .iter()
            .any(|api| parts.uri.path().ends_with(api));
    let body = body
        .collect()
        .await
        .map_err(std::io::Error::other)?
        .to_bytes();
    let url = format!("https://opencode.ai{}", parts.uri);
    let mut upstream = client.request(parts.method.as_str().parse().unwrap(), url);
    for (name, value) in &parts.headers {
        if !matches!(name.as_str(), "host" | "content-length" | "connection") {
            upstream = upstream.header(name.as_str(), value.as_bytes());
        }
    }
    let answer = upstream
        .body(body)
        .send()
        .await
        .map_err(std::io::Error::other)?;
    let mut response = hyper::Response::builder().status(answer.status().as_u16());
    for (name, value) in answer.headers() {
        if !matches!(
            name.as_str(),
            "content-length" | "transfer-encoding" | "connection"
        ) {
            response = response.header(name.as_str(), value.as_bytes());
        }
    }
    // A call the provider refused (OpenCode answers 503 while Muse Ember is
    // unavailable, and pi-ai retries) streamed nothing to cut or repeat.
    let tally = (model_call && answer.status().is_success()).then(|| {
        calls.started.fetch_add(1, Ordering::SeqCst);
        Tally {
            calls,
            ended: false,
            status: answer.status().as_u16(),
            bytes: 0,
            started: Instant::now(),
        }
    });
    let frames = futures_util::stream::unfold(
        (answer.bytes_stream(), tally),
        |(mut stream, mut tally)| async move {
            match stream.next().await {
                Some(Ok(chunk)) => {
                    if let Some(tally) = tally.as_mut() {
                        tally.bytes += chunk.len();
                    }
                    Some((Ok(Frame::data(chunk)), (stream, tally)))
                }
                Some(Err(error)) => Some((Err(std::io::Error::other(error)), (stream, tally))),
                None => {
                    if let Some(tally) = tally.as_mut() {
                        tally.ended = true;
                    }
                    None
                }
            }
        },
    );
    Ok(response
        .body(BodyExt::boxed(StreamBody::new(frames)))
        .unwrap())
}

/// Start the counting proxy to OpenCode; its origin.
fn proxy(calls: Arc<Calls>) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let client = reqwest::Client::new();
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (client, calls) = (client.clone(), calls.clone());
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |request| {
                        forward(request, client.clone(), calls.clone())
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                        .await;
                });
            }
        });
    });
    origin
}

/// The app's Worker config, with the model and the proxy. `version` tells
/// one deploy from the next.
fn wrangler(proxy: &str, version: u32) -> String {
    let model = std::env::var("PI_MODEL").unwrap_or_else(|_| DEFAULT_MODEL.to_string());
    // A throwaway key for this test's local bucket only.
    let encryption_key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    format!(
        r#"{{
  "name": "pi-celld",
  "main": "dist/worker.js",
  "no_bundle": true,
  "compatibility_date": "2026-10-05",
  "vars": {{
    "AGENT_MODEL": "{model}",
    "OPENCODE_BASE_URL": "{proxy}",
    "USER_KEY_ENCRYPTION_KEY": "{encryption_key}",
    "TEST_VERSION": "{version}"
  }},
  "durable_objects": {{
    "bindings": [
      {{ "name": "AGENT_SESSIONS", "class_name": "AgentSession" }},
      {{ "name": "USERS", "class_name": "User" }}
    ]
  }},
  "migrations": [
    {{ "tag": "v1", "new_sqlite_classes": ["AgentSession"] }},
    {{ "tag": "v2", "new_sqlite_classes": ["User"] }}
  ],
  "assets": {{ "directory": "dist/public", "html_handling": "none", "not_found_handling": "none" }}
}}"#
    )
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' => {
                (byte as char).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// One form POST, as the app's pages send it; its status and body.
fn post(port: u16, path: &str, form: &[(&str, &str)]) -> (u16, String) {
    let body = (form.iter())
        .map(|(key, value)| format!("{}={}", encode(key), encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    let origin = format!("http://127.0.0.1:{port}");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let response = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap()
                .post(format!("{origin}{path}"))
                .header("origin", &origin)
                .header("content-type", "application/x-www-form-urlencoded")
                .body(body)
                .timeout(Duration::from_secs(90))
                .send()
                .await
                .expect("celld answers");
            let status = response.status().as_u16();
            (status, response.text().await.unwrap_or_default())
        })
}

fn json(port: u16, path: &str) -> serde_json::Value {
    let (status, body) = servers::get(port, path).expect("celld answers");
    assert_eq!(status, 200, "{path}: {body}");
    serde_json::from_str(&body).expect("JSON")
}

/// [`json`], but `None` while a move is still settling: a node can answer
/// for a peer that has just exited before it reads the new owner.
fn json_settled(port: u16, path: &str) -> Option<serde_json::Value> {
    let (status, body) = servers::get(port, path)?;
    if status != 200 {
        eprintln!("{path}: {status} {body}");
        return None;
    }
    Some(serde_json::from_str(&body).expect("JSON"))
}

fn wait_until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Wait for the session's `turns`th turn to settle on the node at `port`;
/// its final answer. A turn that calls tools adds messages of its own.
fn answer(port: u16, session: &str, turns: usize) -> String {
    let path = format!("/sessions/{session}/state");
    let mut state = serde_json::Value::Null;
    wait_until("the turn settles", Duration::from_secs(600), || {
        let Some(now) = json_settled(port, &path) else {
            return false;
        };
        state = now;
        let messages = state["messages"].as_array().unwrap();
        let asked = (messages.iter())
            .filter(|message| message["role"] == "user")
            .count();
        !state["busy"].as_bool().unwrap()
            && asked == turns
            && (messages.last()).is_some_and(|message| message["role"] == "assistant")
    });
    let last = state["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    assert!(last["error"].is_null(), "the turn failed: {last}");
    last["text"].as_str().unwrap().to_string()
}

/// Whether `answer` is the whole count, not a refusal that names its end.
fn counted(answer: &str) -> bool {
    answer.trim_end().ends_with("END_OF_COUNT") && answer.lines().count() > 2_900
}

/// The generation the node at internal `port` serves, and each resident
/// cell's.
fn generations(port: u16) -> (u64, Vec<u64>) {
    let state = json(port, "/state");
    let deployment = &state["deployment"];
    let cells = (deployment["cells"].as_object().unwrap().values())
        .map(|generation| generation.as_u64().unwrap())
        .collect();
    (deployment["generation"].as_u64().unwrap(), cells)
}

#[test]
#[ignore = "requires VERSITYGW, PI_CELLD and OPENCODE_API_KEY; calls a real model"]
fn a_pi_durable_turn_survives_a_drain_and_a_deploy_on_s3() {
    let app = std::path::PathBuf::from(std::env::var_os("PI_CELLD").expect("PI_CELLD"));
    let api_key = std::env::var("OPENCODE_API_KEY").expect("OPENCODE_API_KEY");
    let calls = Arc::new(Calls::default());
    let proxy = proxy(calls.clone());

    let project = tempfile::tempdir().unwrap();
    copy_dir(&app.join("dist"), &project.path().join("dist"));
    let config = project.path().join("wrangler.jsonc");
    std::fs::write(&config, wrangler(&proxy, 1)).unwrap();
    let bucket = servers::Bucket::start("pi-durable-moves", env!("CARGO_BIN_EXE_celld").into());
    bucket.deploy_project(project.path());
    // A reasoning model's turn can stream for over two minutes, so the
    // drain's grace is longer than that. The default fetch timeout (300 s)
    // covers it too.
    let env = [("CELLD_DRAIN_GRACE_S", "600"), ("CELLD_DEPLOY_POLL_S", "2")];

    // The donor holds the session while its first turn streams; its peer
    // is up before the turn starts, so the drain begins mid-answer.
    let (mut donor, port, _) = bucket.node_ports("donor", "bucket", &env);
    let (_successor, successor_port, internal) = bucket.node_ports("successor", "bucket", &env);
    let (status, body) = post(port, "/settings", &[("apiKey", &api_key)]);
    assert_eq!(status, 303, "{body}");
    let session = "8f14e45f-ceea-4672-9a2c-7a1b3c5d6e7f";
    let (status, body) = post(port, "/sessions", &[("sessionId", session)]);
    assert_eq!(status, 303, "{body}");
    let messages = format!("/sessions/{session}/messages");
    let (status, body) = post(
        port,
        &messages,
        &[("content", PROMPT), ("requestId", "turn-1")],
    );
    assert_eq!(status, 202, "{body}");
    wait_until("the model streams", Duration::from_secs(60), || {
        calls.get().0 == 1
    });

    // Drain: the donor stops mid-answer.
    donor.terminate();
    assert_eq!(calls.get(), (1, 0, 0), "the answer ended before the drain");
    let port = successor_port;
    assert!(
        donor.exits_within(Duration::from_secs(700)),
        "the donor did not finish its drain"
    );
    assert_eq!(calls.get(), (1, 1, 0), "the drain cut the model's answer");
    let first = answer(port, session, 1);
    assert!(counted(&first), "{first}");
    assert_eq!(calls.get(), (1, 1, 0), "the turn called the model again");

    // Deploy: a new version arrives while the successor's turn streams.
    let (status, body) = post(
        port,
        &messages,
        &[("content", PROMPT), ("requestId", "turn-2")],
    );
    assert_eq!(status, 202, "{body}");
    wait_until("the model streams", Duration::from_secs(60), || {
        calls.get().0 == 2
    });
    let (old, _) = generations(internal);
    std::fs::write(&config, wrangler(&proxy, 2)).unwrap();
    bucket.deploy_project(project.path());
    wait_until("the node takes the deploy", Duration::from_secs(60), || {
        generations(internal).0 != old
    });
    let (new, cells) = generations(internal);
    assert_eq!(calls.get(), (2, 1, 0), "the answer ended before the deploy");
    assert!(
        cells.contains(&old),
        "the deploy moved the working session: {cells:?}"
    );
    let second = answer(port, session, 2);
    assert!(counted(&second), "{second}");
    assert_eq!(
        calls.get(),
        (2, 2, 0),
        "the deploy cut or repeated the call"
    );
    wait_until("the idle session moves", Duration::from_secs(60), || {
        generations(internal)
            .1
            .iter()
            .all(|generation| *generation == new)
    });
}
