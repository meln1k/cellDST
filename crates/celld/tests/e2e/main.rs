// The tests start the built binary on whole projects and talk to it over
// HTTP and WebSocket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! End-to-end tests that deploy whole projects and drive them as a client
//! would: over HTTP and WebSocket, and through the node's console output
//! where a project's only effect is a log line.
//!
//! - `examples::<name>` runs `examples/<name>` unchanged.
//! - `features::<name>` runs `tests/fixtures/features/<name>`, a project
//!   that walks the success paths of one service's API, the parts the
//!   examples leave out. Failure cases belong to the simulators.
//!
//! Each project has three tests:
//!
//! - `dev` runs it on `celld dev`, which bundles with esbuild, found on
//!   `PATH` or in `CELLD_ESBUILD`.
//! - `bucket` and `fleet` deploy it to a local S3 server and serve it from
//!   two production nodes in that durability. They need VersityGW v1.11.0
//!   (https://github.com/versity/versitygw/releases) in `VERSITYGW`, so
//!   plain `cargo test` ignores them.
//!
//! `features::cron_calendar` is the exception: it has only `bucket` and
//! `fleet`, on nodes whose clock libfaketime (in `LIBFAKETIME`) shifts to a
//! date a cron fires on, so it also needs that library.
//!
//! A scenario that crashes a node SIGKILLs one. On production nodes it
//! kills the node that serves the most cells, and the test checks at its
//! end that the other node took at least one of them over; `celld dev`
//! restarts on its own state directory. Every write acknowledged before the
//! crash must still be there.
//!
//! ```sh
//! cargo test -p celld --test e2e
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test e2e -- --ignored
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

mod resign;
#[path = "../servers/mod.rs"]
mod servers;

/// The `dev`, `bucket` and `fleet` tests of the project at `$dir`, relative
/// to `crates/celld`, each running the module's `scenario`.
macro_rules! e2e {
    ($dir:literal) => {
        #[test]
        fn dev() {
            let mut app = crate::App::dev($dir);
            scenario(&mut app);
        }

        #[test]
        #[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
        fn bucket() {
            let mut app = crate::App::production($dir, crate::Durability::Bucket);
            scenario(&mut app);
            app.check_takeover();
        }

        #[test]
        #[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
        fn fleet() {
            let mut app = crate::App::production($dir, crate::Durability::Fleet);
            scenario(&mut app);
            app.check_takeover();
        }
    };
}

mod examples {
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
}

mod features {
    mod assets;
    mod cron_calendar;
    mod d1;
    mod durable_objects;
    mod kv;
    mod loader;
    mod queues;
    mod r2;
    mod request_signal;
    mod scheduling;
    mod static_site;
    mod websockets;
    mod workers;
    mod workflows;
}

/// How long a call retries a cell whose owner crashed: two 10 s lease
/// lifetimes and some slack, so a slower takeover fails the test.
const ROUTING_RETRY: Duration = Duration::from_secs(30);

/// A production node's durability, `CELLD_DURABILITY`.
#[derive(Clone, Copy)]
enum Durability {
    Bucket,
    Fleet,
}

/// A project served by `celld dev`, or by two production nodes on a local
/// S3 server.
struct App {
    // Fields drop in order: the nodes stop before their state goes.
    /// The nodes that serve.
    nodes: Vec<Node>,
    /// The nodes [`Self::crash`] killed, kept for their logs.
    dead: Vec<servers::Server>,
    /// The cells the crashed production node served.
    orphans: Vec<String>,
    host: Host,
    /// The copy of the project the app runs, which `celld dev` keeps its
    /// state in.
    project: tempfile::TempDir,
    client: reqwest::Client,
    runtime: tokio::runtime::Runtime,
}

struct Node {
    server: servers::Server,
    port: u16,
    /// The internal port, which serves `/state`; production nodes only.
    internal: Option<u16>,
}

enum Host {
    Dev,
    /// The bucket production nodes serve the project from.
    Nodes(servers::Bucket),
}

impl App {
    /// `project`, a path relative to `crates/celld`, on `celld dev`.
    fn dev(project: &str) -> Self {
        let project = copy_project(project);
        let node = dev_node(project.path());
        Self::new(vec![node], Host::Dev, project)
    }

    /// `project`, a path relative to `crates/celld`, on two production
    /// nodes in `durability`.
    fn production(project: &str, durability: Durability) -> Self {
        let name = project.rsplit('/').next().unwrap();
        let bucket =
            servers::Bucket::start(&format!("e2e-{name}"), env!("CARGO_BIN_EXE_celld").into());
        let project = copy_project(project);
        bucket.deploy_project(project.path());
        let durability = match durability {
            Durability::Bucket => "bucket",
            Durability::Fleet => "fleet",
        };
        let nodes = ["a", "b"]
            .iter()
            .map(|node| {
                let (server, port, internal) =
                    bucket.node_ports(&format!("{name}-{node}"), durability, &[]);
                Node {
                    server,
                    port,
                    internal: Some(internal),
                }
            })
            .collect();
        Self::new(nodes, Host::Nodes(bucket), project)
    }

    fn new(nodes: Vec<Node>, host: Host, project: tempfile::TempDir) -> Self {
        Self {
            nodes,
            dead: Vec::new(),
            orphans: Vec::new(),
            host,
            project,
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

    /// SIGKILL a node. On production nodes it is the one that serves the
    /// most cells, which must be at least one, and the other node serves
    /// from then on; `celld dev` starts again on the same project.
    ///
    /// On production nodes, until the dead node's lease expires, a call to
    /// a cell it owned fails; from then on [`Self::send`] and
    /// [`Self::websocket`] retry such a failure as a client should.
    fn crash(&mut self) {
        self.crash_where(|cells| cells.len());
    }

    /// [`Self::crash`] the node that serves `cell`, such as a Durable
    /// Object's `Class:hex id`; on `celld dev`, which serves every cell,
    /// `cell` does not matter.
    fn crash_owner(&mut self, cell: &str) {
        self.crash_where(|cells| usize::from(cells.iter().any(|served| served == cell)));
    }

    /// [`Self::crash`] for an app that keeps all its state in the bucket,
    /// such as R2 objects, so no node serves a cell: SIGKILL the first
    /// node.
    fn crash_stateless(&mut self) {
        if self.on_production() {
            let cells: Vec<Vec<String>> = self.nodes.iter().map(resident_cells).collect();
            assert!(
                cells.iter().all(Vec::is_empty),
                "a node serves a cell, so crash its owner: {cells:?}"
            );
        }
        self.kill(0);
    }

    /// Kill the first production node with the highest `rank` of the cells
    /// it serves, which must be one with a cell, or `celld dev`.
    fn crash_where(&mut self, rank: impl Fn(&[String]) -> usize) {
        let victim = if self.on_production() {
            let cells: Vec<Vec<String>> = self.nodes.iter().map(resident_cells).collect();
            let victim = (0..cells.len())
                .max_by_key(|&node| (rank(&cells[node]), std::cmp::Reverse(node)))
                .unwrap();
            assert!(
                rank(&cells[victim]) > 0,
                "no node serves the cell to crash: {cells:?}"
            );
            eprintln!("crashing node {victim}, which serves {:?}", cells[victim]);
            self.orphans = cells[victim].clone();
            victim
        } else {
            0
        };
        self.kill(victim);
    }

    /// SIGKILL node `victim`; `celld dev` starts again on the same project.
    fn kill(&mut self, victim: usize) {
        let mut node = self.nodes.remove(victim);
        node.server.kill();
        self.dead.push(node.server);
        if !self.on_production() {
            self.nodes.push(dev_node(self.project.path()));
        }
    }

    /// Every cell the production nodes serve; none on `celld dev`.
    fn cells(&self) -> Vec<String> {
        if !self.on_production() {
            return Vec::new();
        }
        self.nodes.iter().flat_map(resident_cells).collect()
    }

    /// After a crash on production nodes, a surviving node serves at least
    /// one of the cells the dead node served, so the scenario's calls after
    /// the crash went through a takeover.
    fn check_takeover(&self) {
        if self.orphans.is_empty() {
            return;
        }
        let survivors = self.cells();
        assert!(
            self.orphans.iter().any(|cell| survivors.contains(cell)),
            "no survivor took over a cell of the crashed node: it served {:?}, the survivors {survivors:?}",
            self.orphans
        );
    }

    /// Whether production nodes serve the app, not `celld dev`.
    fn on_production(&self) -> bool {
        matches!(self.host, Host::Nodes(_))
    }

    /// How many nodes serve the app.
    fn nodes(&self) -> usize {
        self.nodes.len()
    }

    /// The port of node `node`, counted modulo the serving nodes, so a
    /// scenario can spread requests with any index.
    fn port(&self, node: usize) -> u16 {
        self.nodes[node % self.nodes.len()].port
    }

    fn url(&self, node: usize, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.port(node))
    }

    fn request(&self, method: Method, node: usize, path: &str) -> RequestBuilder {
        self.client.request(method, self.url(node, path))
    }

    fn get(&self, node: usize, path: &str) -> Reply {
        self.send(self.request(Method::GET, node, path))
    }

    /// The JSON body of a GET of `path` through `node`, which must answer
    /// 200.
    fn json(&self, node: usize, path: &str) -> serde_json::Value {
        let reply = self.get(node, path);
        assert_eq!(reply.status, 200, "{path}: {reply:?}");
        reply.json()
    }

    fn send(&self, request: RequestBuilder) -> Reply {
        self.runtime.block_on(self.reply(request))
    }

    /// Send every request at once and wait for all the replies, in order.
    fn send_all(&self, requests: impl IntoIterator<Item = RequestBuilder>) -> Vec<Reply> {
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

    /// Whether a failed call may be sent again: only after a production
    /// node crashed, in either durability, only before `deadline`, and
    /// only for an owner it could not reach (`owner_unreachable`).
    fn may_retry(&self, status: u16, body: &[u8], deadline: Instant) -> bool {
        // Only after a production node died may a call meet a dead owner;
        // before, or on `celld dev`, which has no peers, such a failure is
        // a bug.
        let retry = self.on_production()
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
    fn serve(&self, router: axum::Router) -> u16 {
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
    fn console(&self) -> Vec<String> {
        let mut lines: Vec<String> = self
            .nodes
            .iter()
            .map(|node| &node.server)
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

    /// The celld binary with the bucket's credentials, for a subcommand
    /// that reads the bucket directly. Only on production nodes.
    fn cli(&self) -> Command {
        match &self.host {
            Host::Dev => panic!("`celld dev` has no bucket"),
            Host::Nodes(bucket) => bucket.command(),
        }
    }

    /// The directory of the project the app runs, for a subcommand that
    /// reads its `wrangler.jsonc`.
    fn project(&self) -> &Path {
        self.project.path()
    }

    /// Run `celld <args>` against the bucket, which must succeed, and
    /// return its standard output.
    fn run_cli(&self, args: &[&str]) -> String {
        let output = self.cli().args(args).output().expect("celld runs");
        assert!(
            output.status.success(),
            "celld {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).expect("UTF-8 output")
    }

    fn websocket(&self, node: usize, path: &str) -> Socket<'_> {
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
struct Socket<'a> {
    app: &'a App,
    connection: celld::ws_client::Connection,
}

impl Socket<'_> {
    /// Send `text` and return the text message that answers it.
    fn ask(&mut self, text: &str) -> String {
        self.send(OpCode::Text, text.as_bytes());
        let (opcode, payload) = self.recv();
        assert_eq!(opcode, OpCode::Text, "the reply to {text:?} is text");
        String::from_utf8(payload).expect("a UTF-8 reply")
    }

    /// Send one frame.
    fn send(&mut self, opcode: OpCode, payload: &[u8]) {
        let socket = &mut self.connection.socket;
        self.app.runtime.block_on(async {
            let frame = Frame::new(true, opcode, None, Payload::Borrowed(payload));
            socket.write_frame(frame).await.expect("the frame is sent");
        });
    }

    /// The next frame, within 30 seconds.
    fn recv(&mut self) -> (OpCode, Vec<u8>) {
        let socket = &mut self.connection.socket;
        self.app.runtime.block_on(async {
            let frame = tokio::time::timeout(Duration::from_secs(30), socket.read_frame())
                .await
                .expect("a frame within 30 seconds")
                .expect("a frame");
            (frame.opcode, frame.payload.to_vec())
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
struct Reply {
    status: u16,
    headers: reqwest::header::HeaderMap,
    body: Vec<u8>,
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8(self.body.clone()).unwrap_or_else(|_| panic!("a UTF-8 body: {self:?}"))
    }

    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|_| panic!("a JSON body: {self:?}"))
    }

    fn header(&self, name: &str) -> Option<&str> {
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
fn eventually<T>(what: &str, limit: Duration, mut check: impl FnMut() -> Option<T>) -> T {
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
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// `len` bytes of deterministic text that no shorter period repeats, so a
/// misplaced chunk changes the bytes.
fn text_of_len(len: usize) -> Vec<u8> {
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

fn dev_node(project: &Path) -> Node {
    let (server, port) = servers::dev(project, &[]);
    Node {
        server,
        port,
        internal: None,
    }
}

/// The cells production node `node` holds in memory, from its `/state`.
fn resident_cells(node: &Node) -> Vec<String> {
    let internal = node.internal.expect("a production node");
    let (status, body) = servers::get(internal, "/state").expect("the node's /state");
    assert_eq!(status, 200, "/state: {body}");
    let state: serde_json::Value = serde_json::from_str(&body).expect("/state is JSON");
    state["deployment"]["cells"]
        .as_object()
        .unwrap_or_else(|| panic!("/state names its cells: {state}"))
        .keys()
        .cloned()
        .collect()
}

/// A copy of `project`, a path relative to `crates/celld`, so a test never
/// writes into the checkout.
fn copy_project(project: &str) -> tempfile::TempDir {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join(project);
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
