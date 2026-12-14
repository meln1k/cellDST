// The tests start the built binary on the examples and talk to it over HTTP
// and WebSocket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! End-to-end tests of the projects in `examples/`. Each test deploys an
//! example's own files, unchanged, and drives it as a client would: over
//! HTTP and WebSocket, and through the node's console output where the
//! example's only effect is a log line.
//!
//! Each example has three tests:
//!
//! - `<example>::dev` runs it on `celld dev`, which bundles with esbuild,
//!   found on `PATH` or in `CELLD_ESBUILD`.
//! - `<example>::bucket` and `<example>::fleet` deploy it to a local S3
//!   server and serve it from two production nodes in that durability. They
//!   need VersityGW v1.11.0 (https://github.com/versity/versitygw/releases)
//!   in `VERSITYGW`, so plain `cargo test` ignores them.
//!
//! A scenario that crashes a node SIGKILLs one: on two production nodes the
//! other node takes over every cell the dead one owned, and `celld dev`
//! restarts on its own state directory. Every write acknowledged before the
//! crash must still be there.
//!
//! ```sh
//! cargo test -p celld --test examples
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test examples -- --ignored
//! ```
//!
//! A `known_bug_*` test asserts a celld bug as it behaves today, so it fails
//! when the bug changes or is fixed; its note says what to change then.
//!
//! The `container`, `sandbox`, `pi`, `opencode`, `python` and `wasm`
//! examples need Docker, npm packages, a model key or a build step first,
//! and have no tests here.

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use fastwebsockets::{Frame, OpCode, Payload};
use reqwest::{Method, RequestBuilder};

// The examples deploy whole projects and never use `dev` or `deploy`.
#[allow(dead_code)]
#[path = "../servers/mod.rs"]
mod servers;

/// The tests of the example in `examples/<$dir>`, each running `scenario`.
macro_rules! example {
    ($dir:literal) => {
        #[test]
        fn dev() {
            scenario(&mut crate::App::dev($dir));
        }

        #[test]
        #[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
        fn bucket() {
            scenario(&mut crate::App::fleet($dir, "bucket"));
        }

        #[test]
        #[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
        fn fleet() {
            scenario(&mut crate::App::fleet($dir, "fleet"));
        }
    };
}

mod alarm;
mod async_storage;
mod body;
mod counter;
mod cron;
mod d1;
mod dynamic_worker_tails;
mod facets;
mod hello;
mod kv;
mod queues;
mod r2;
mod router;
mod rpc;
mod static_assets;
mod vectordb;
mod webapi;
mod workflow;
mod wsclient;
mod wsecho;

/// How long a call retries a cell whose owner crashed: two 10 s lease
/// lifetimes and some slack, so a slower takeover fails the test.
const ROUTING_RETRY: Duration = Duration::from_secs(30);

/// An example served by `celld dev`, or by two production nodes on a local
/// S3 server.
pub struct App {
    // Fields drop in order: the nodes stop before their state goes.
    /// The nodes that serve, with their ports.
    nodes: Vec<(servers::Server, u16)>,
    /// The nodes [`Self::crash`] killed, kept for their logs.
    dead: Vec<servers::Server>,
    host: Host,
    client: reqwest::Client,
    runtime: tokio::runtime::Runtime,
}

enum Host {
    /// The project `celld dev` serves and keeps its state in.
    Dev(tempfile::TempDir),
    Fleet(servers::Bucket),
}

impl App {
    pub fn dev(example: &str) -> Self {
        let project = copy_example(example);
        let node = servers::dev_with_logs(project.path());
        Self::new(vec![node], Host::Dev(project))
    }

    pub fn fleet(example: &str, durability: &str) -> Self {
        let bucket = servers::Bucket::start(
            &format!("e2e-{example}"),
            env!("CARGO_BIN_EXE_celld").into(),
        );
        bucket.deploy_project(copy_example(example).path());
        let nodes = ["a", "b"]
            .iter()
            .map(|node| bucket.node(&format!("{example}-{node}"), durability))
            .collect();
        Self::new(nodes, Host::Fleet(bucket))
    }

    fn new(nodes: Vec<(servers::Server, u16)>, host: Host) -> Self {
        Self {
            nodes,
            dead: Vec::new(),
            host,
            // No redirects, so a test sees each 3xx. The timeout outlasts a
            // takeover after a crash.
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(90))
                .build()
                .expect("an HTTP client"),
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("a runtime"),
        }
    }

    /// SIGKILL the first node. On a fleet the second node serves from then
    /// on; `celld dev` starts again on the same project.
    ///
    /// On a fleet, until the dead node's lease expires, a call to a cell it
    /// owned fails; from then on [`Self::send`] and [`Self::websocket`]
    /// retry such a failure as a client should.
    pub fn crash(&mut self) {
        let (mut node, _) = self.nodes.remove(0);
        node.kill();
        self.dead.push(node);
        if let Host::Dev(project) = &self.host {
            self.nodes.push(servers::dev_with_logs(project.path()));
        }
    }

    /// Whether the app runs on a fleet of production nodes, not `celld dev`.
    pub fn on_fleet(&self) -> bool {
        matches!(self.host, Host::Fleet(_))
    }

    /// How many nodes serve the example.
    pub fn nodes(&self) -> usize {
        self.nodes.len()
    }

    /// The port of node `node`, counted modulo the serving nodes, so a
    /// scenario can spread requests with any index.
    pub fn port(&self, node: usize) -> u16 {
        self.nodes[node % self.nodes.len()].1
    }

    pub fn url(&self, node: usize, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.port(node))
    }

    pub fn request(&self, method: Method, node: usize, path: &str) -> RequestBuilder {
        self.client.request(method, self.url(node, path))
    }

    pub fn get(&self, node: usize, path: &str) -> Reply {
        self.send(self.request(Method::GET, node, path))
    }

    pub fn send(&self, request: RequestBuilder) -> Reply {
        self.runtime.block_on(self.reply(request))
    }

    /// Send every request at once and wait for all the replies, in order.
    pub fn send_all(&self, requests: impl IntoIterator<Item = RequestBuilder>) -> Vec<Reply> {
        self.runtime.block_on(futures_util::future::join_all(
            requests.into_iter().map(|request| self.reply(request)),
        ))
    }

    async fn reply(&self, mut request: RequestBuilder) -> Reply {
        let deadline = Instant::now() + ROUTING_RETRY;
        loop {
            let next = request.try_clone();
            let reply = send_once(request).await;
            match next {
                Some(next) if self.may_retry(reply.status, &reply.body, deadline) => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    request = next;
                }
                _ => return reply,
            }
        }
    }

    /// Whether a failed call may be sent again: only after a fleet node
    /// crashed, only before `deadline`, and only for an owner it could not
    /// reach (`owner_unreachable`).
    fn may_retry(&self, status: u16, body: &[u8], deadline: Instant) -> bool {
        // Only after a fleet node died may a call meet a dead owner; before,
        // or on `celld dev`, which has no peers, such a failure is a bug.
        let retry = self.on_fleet()
            && !self.dead.is_empty()
            && status == 500
            && owner_unreachable(body)
            && Instant::now() < deadline;
        if retry {
            eprintln!(
                "retrying after the crash: {}",
                String::from_utf8_lossy(body)
            );
        }
        retry
    }

    /// Serve `router` on a free loopback port, for the app to reach.
    pub fn serve(&self, router: axum::Router) -> u16 {
        let listener = self
            .runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .expect("a loopback listener");
        let port = listener.local_addr().unwrap().port();
        self.runtime
            .spawn(async move { axum::serve(listener, router).await.unwrap() });
        port
    }

    /// The `console` lines of every process so far, oldest first, without
    /// their log prefix.
    pub fn console(&self) -> Vec<String> {
        let mut lines: Vec<String> = self
            .nodes
            .iter()
            .map(|(node, _)| node)
            .chain(&self.dead)
            .flat_map(|node| {
                node.logs()
                    .lines()
                    .filter(|line| line.contains(" cell_console: "))
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .collect();
        // Each line starts with its RFC 3339 time, so this merges the nodes.
        lines.sort();
        lines
            .iter()
            .map(|line| line.split_once(" cell_console: ").unwrap().1.to_string())
            .collect()
    }

    /// The celld binary with the fleet bucket's credentials, for a
    /// subcommand that reads the bucket directly. Only on a fleet.
    pub fn cli(&self) -> Command {
        match &self.host {
            Host::Dev(_) => panic!("`celld dev` has no fleet bucket"),
            Host::Fleet(bucket) => bucket.command(),
        }
    }

    pub fn websocket(&self, node: usize, path: &str) -> Socket<'_> {
        let url = format!("ws://127.0.0.1:{}{path}", self.port(node));
        let deadline = Instant::now() + ROUTING_RETRY;
        let connection = self.runtime.block_on(async {
            loop {
                let opened = tokio::time::timeout(
                    Duration::from_secs(60),
                    celld::ws_client::connect(&url, Default::default()),
                )
                .await
                .unwrap_or_else(|_| panic!("{url} did not open within 60 seconds"));
                match opened {
                    Ok(connection) => break connection,
                    Err(celld::ws_client::Error::Declined(declined))
                        if self.may_retry(declined.status.as_u16(), &declined.body, deadline) =>
                    {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    Err(celld::ws_client::Error::Declined(declined)) => panic!(
                        "open {url}: {} {}",
                        declined.status,
                        String::from_utf8_lossy(&declined.body)
                    ),
                    Err(error) => panic!("open {url}: {error}"),
                }
            }
        });
        Socket {
            app: self,
            connection,
        }
    }
}

/// A WebSocket a test opened to the app.
pub struct Socket<'a> {
    app: &'a App,
    connection: celld::ws_client::Connection,
}

impl Socket<'_> {
    /// Send `text` and return the text message that answers it.
    pub fn ask(&mut self, text: &str) -> String {
        let socket = &mut self.connection.socket;
        self.app.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(30), async {
                socket
                    .write_frame(Frame::text(Payload::Borrowed(text.as_bytes())))
                    .await
                    .expect("the message is sent");
                let frame = socket.read_frame().await.expect("a reply frame");
                assert_eq!(frame.opcode, OpCode::Text, "the reply to {text:?} is text");
                String::from_utf8(frame.payload.to_vec()).expect("a UTF-8 reply")
            })
            .await
            .unwrap_or_else(|_| panic!("no reply to {text:?} within 30 seconds"))
        })
    }
}

/// Whether a failed reply says the cell's owner was unreachable. The
/// harness trusts celld here and proves nothing: a `DurableObjectRoutingError`
/// is `retryable`, but celld raises it for any peer failure, even one after
/// the owner ran the call. An RPC (and D1 and KV, which use it) fails
/// instead with a plain transport error (`known_bug_rpc_to_a_crashed_owner_
/// is_not_retryable` in `rpc.rs`); only its refused connection, which never
/// ran anything, is retried. Any other RPC failure after a crash fails the
/// test, so a call can never run twice behind its back.
fn owner_unreachable(body: &[u8]) -> bool {
    let body = String::from_utf8_lossy(body);
    body.contains("DurableObjectRoutingError")
        || (body.contains("remote RPC transport failed") && body.contains("(Connect)"))
}

/// A complete response.
pub struct Reply {
    pub status: u16,
    pub headers: reqwest::header::HeaderMap,
    pub body: Vec<u8>,
}

impl Reply {
    pub fn text(&self) -> String {
        String::from_utf8(self.body.clone()).unwrap_or_else(|_| panic!("a UTF-8 body: {self:?}"))
    }

    pub fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|_| panic!("a JSON body: {self:?}"))
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(name)
            .map(|value| value.to_str().expect("an ASCII header"))
    }
}

impl std::fmt::Debug for Reply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let body = String::from_utf8_lossy(&self.body);
        let body: String = body.chars().take(400).collect();
        write!(f, "{} {:?} {body:?}", self.status, self.headers)
    }
}

/// One attempt, without the retry after a crash.
async fn send_once(request: RequestBuilder) -> Reply {
    let response = request.send().await.expect("the app answers");
    Reply {
        status: response.status().as_u16(),
        headers: response.headers().clone(),
        body: response
            .bytes()
            .await
            .expect("the complete response body")
            .to_vec(),
    }
}

/// Poll `check` until it returns a value, failing after `limit`.
pub fn eventually<T>(what: &str, limit: Duration, mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(Instant::now() < deadline, "{what} within {limit:?}");
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Milliseconds since the Unix epoch, the unit of `Date.now()`.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// `len` bytes of deterministic text that no shorter period repeats, so a
/// misplaced chunk changes the bytes.
pub fn text_of_len(len: usize) -> Vec<u8> {
    let mut state: u32 = 0x2545_f491;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            b'a' + (state % 26) as u8
        })
        .collect()
}

/// A copy of `examples/<name>`, so a test never writes into the checkout.
fn copy_example(name: &str) -> tempfile::TempDir {
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples")
        .join(name);
    let project = tempfile::tempdir().expect("a project directory");
    copy_dir(&source, project.path());
    project
}

fn copy_dir(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).unwrap_or_else(|error| panic!("{from:?}: {error}")) {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            if entry.file_name() == ".celld" || entry.file_name() == "node_modules" {
                continue;
            }
            std::fs::create_dir(&target).unwrap();
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
