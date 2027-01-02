//! Real celld servers for tests that talk HTTP to them: `celld dev` on a
//! project, and production nodes on a Worker deployed to a local S3 server.
//!
//! The S3 server is VersityGW v1.11.0
//! (https://github.com/versity/versitygw/releases), found in `VERSITYGW`.

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A process stopped when dropped, even if the test panics. Its output goes
/// to the test's output and into [`Server::logs`].
pub struct Server {
    child: Child,
    logs: Arc<Mutex<String>>,
}

impl Server {
    fn spawn(command: &mut Command) -> Self {
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the server starts");
        let logs = Arc::new(Mutex::new(String::new()));
        // A production node logs to stdout, `celld dev` to stderr.
        pump(child.stdout.take().expect("piped stdout"), &logs);
        pump(child.stderr.take().expect("piped stderr"), &logs);
        Self { child, logs }
    }

    /// Everything the process wrote so far, even after it stopped.
    #[allow(dead_code)]
    pub fn logs(&self) -> String {
        self.logs.lock().unwrap().clone()
    }

    /// SIGKILL the process and wait for it; its logs stay readable.
    pub fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Copy each line of `stream` to the test's output and to `logs`, decoding
/// invalid UTF-8 lossily: the reader must drain the pipe until the process
/// closes it, or the process's next write fails.
fn pump(stream: impl std::io::Read + Send + 'static, logs: &Arc<Mutex<String>>) {
    let logs = Arc::clone(logs);
    std::thread::spawn(move || {
        let mut stream = BufReader::new(stream);
        let mut line = Vec::new();
        while stream
            .read_until(b'\n', &mut line)
            .is_ok_and(|read| read > 0)
        {
            let text = String::from_utf8_lossy(&line);
            let text = text.trim_end_matches(['\r', '\n']);
            eprintln!("{text}");
            let mut logs = logs.lock().unwrap();
            logs.push_str(text);
            logs.push('\n');
            drop(logs);
            line.clear();
        }
    });
}

impl Server {
    /// Ask the process to shut down gracefully, as an orchestrator does.
    #[allow(dead_code)]
    pub fn terminate(&self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(status.success(), "SIGTERM reaches celld");
    }

    /// Wait up to `limit` for the process to exit; whether it did.
    #[allow(dead_code)]
    pub fn exits_within(&mut self, limit: Duration) -> bool {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if self.child.try_wait().expect("celld's status").is_some() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

/// VersityGW on a free port, serving `objects` with credentials of its own
/// for bucket `name`, and the environment a client of it needs; `None` if
/// another process took the port first.
fn start_gateway(
    gateway: &std::ffi::OsStr,
    name: &str,
    metadata: &Path,
    objects: &Path,
) -> Option<(Server, Vec<(&'static str, String)>)> {
    let s3_port = free_port();
    // Disposable credentials for this loopback-only server, never a real account.
    let env = vec![
        ("AWS_ACCESS_KEY_ID", format!("{name}-test")),
        ("AWS_SECRET_ACCESS_KEY", format!("{name}-test-local-only")),
        ("AWS_REGION", "us-east-1".to_string()),
        ("S3_ENDPOINT", format!("http://127.0.0.1:{s3_port}")),
        ("CELLD_BUCKET", format!("s3://{name}")),
    ];
    let mut server = Server::spawn(
        Command::new(gateway)
            .env("ROOT_ACCESS_KEY_ID", &env[0].1)
            .env("ROOT_SECRET_ACCESS_KEY", &env[1].1)
            .args([
                "--port",
                &format!("127.0.0.1:{s3_port}"),
                "posix",
                "--fsync",
                "--sidecar",
            ])
            .arg(metadata)
            .arg(objects),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    // Another process may answer on the port while the gateway fails to
    // bind it, so the gateway must still run after the port answers; it
    // exits at once when its bind fails.
    let mut answered = false;
    loop {
        if server.child.try_wait().unwrap().is_some() {
            // Let the pump take the last lines.
            std::thread::sleep(Duration::from_millis(200));
            let logs = server.logs().to_lowercase();
            assert!(
                logs.contains("address already in use"),
                "the S3 server exited"
            );
            return None;
        }
        if answered {
            break;
        }
        answered = get(s3_port, "/").is_some();
        assert!(Instant::now() < deadline, "the S3 server did not start");
        std::thread::sleep(Duration::from_millis(if answered { 300 } else { 100 }));
    }
    eprintln!("S3 server on port {s3_port}");
    Some((server, env))
}

/// Build the C `source` in `directory` into a library for `LD_PRELOAD`,
/// with the C compiler in `CC`, or `cc`.
#[allow(dead_code)]
pub fn preload(directory: &Path, source: &str) -> PathBuf {
    let (file, library) = (directory.join("preload.c"), directory.join("preload.so"));
    std::fs::write(&file, source).unwrap();
    let compiler = std::env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let built = Command::new(compiler)
        .args(["-shared", "-fPIC", "-o"])
        .arg(&library)
        .arg(&file)
        .arg("-ldl")
        .status()
        .expect("a C compiler");
    assert!(built.success(), "the preload library builds");
    library
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free local port")
        .port()
}

/// One GET on a fresh connection; `None` while nothing listens yet. The
/// timeout is longer than the 30 s `blockConcurrencyWhile()` limit, so a
/// request that waits on it shows its rejection.
pub fn get(port: u16, path: &str) -> Option<(u16, String)> {
    get_within(port, path, Duration::from_secs(90))
}

/// [`get`], whose client gives up and closes the connection after `timeout`.
pub fn get_within(port: u16, path: &str, timeout: Duration) -> Option<(u16, String)> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            // Decode chunked peer-forwarded responses through the HTTP client.
            let response = reqwest::Client::new()
                .get(format!("http://127.0.0.1:{port}{path}"))
                .timeout(timeout)
                .send()
                .await
                .ok()?;
            let status = response.status().as_u16();
            let body = response.text().await.expect("the complete response body");
            Some((status, body))
        })
}

/// Start `command` and wait until it serves; `None` if it exited because
/// another process took its port first.
///
/// The port is the one the process names on its own line starting with
/// `announced`, so a health check never reaches another test's process.
fn ready(mut command: Command, announced: &str) -> Option<(Server, u16)> {
    // The tests read `console` lines at INFO, without color codes, whatever
    // the developer's shell sets; a `RUST_LOG` the test sets, or else the
    // developer's own, still applies to everything else.
    let set = (command.get_envs())
        .find(|(name, _)| *name == "RUST_LOG")
        .and_then(|(_, filter)| filter?.to_str().map(str::to_string));
    let filter = match set.or_else(|| std::env::var("RUST_LOG").ok()) {
        Some(filter) if !filter.is_empty() => format!("{filter},cell_console=info"),
        _ => "info".to_string(),
    };
    command
        .env("RUST_LOG", filter)
        .env("NO_COLOR", "1")
        .env_remove("FORCE_COLOR");
    let mut server = Server::spawn(&mut command);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.child.try_wait().expect("celld's status") {
            // The pump may still hold the last lines; let it finish.
            std::thread::sleep(Duration::from_millis(200));
            if server
                .logs()
                .to_lowercase()
                .contains("address already in use")
            {
                return None;
            }
            panic!("celld exited with {status}");
        }
        let port = announced_port(&server.logs(), announced);
        if let Some(port) = port {
            if get(port, "/.well-known/celld/health").is_some_and(|response| response.0 == 200) {
                return Some((server, port));
            }
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// The port right after the first `prefix` in `logs`.
#[allow(dead_code)]
pub fn announced_port(logs: &str, prefix: &str) -> Option<u16> {
    let after = &logs[logs.find(prefix)? + prefix.len()..];
    let digits = after.split(|c: char| !c.is_ascii_digit()).next()?;
    digits.parse().ok()
}

/// `celld dev --logs` on `project`, which bundles with esbuild, found on
/// `PATH` or in `CELLD_ESBUILD`, with `env` set in its environment.
/// [`Server::logs`] holds the node's lines, `console.log` among them.
#[allow(dead_code)]
pub fn dev(project: &Path, env: &[(&str, &str)]) -> (Server, u16) {
    // `celld dev` takes no port 0, so a port can be gone by the time it
    // binds; then it starts again on another.
    for _ in 0..5 {
        let port = free_port();
        let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
        command
            .arg("dev")
            .arg(project)
            .args(["--no-watch", "--logs", "--port", &port.to_string()])
            .envs(env.iter().copied());
        if let Some(started) = ready(command, "ready  http://127.0.0.1:") {
            return started;
        }
    }
    panic!("celld dev found no free port in five tries");
}

/// A bucket of a local S3 server with a Worker deployed to it, which
/// production nodes serve.
pub struct Bucket {
    binary: PathBuf,
    env: Vec<(&'static str, String)>,
    _gateway: Server,
    // After the gateway, so the gateway stops before its files go.
    root: tempfile::TempDir,
}

impl Bucket {
    /// Start the S3 server and deploy the Worker to bucket `name` with
    /// `binary`.
    #[allow(dead_code)]
    pub fn deploy(name: &str, binary: PathBuf, wrangler: &str, worker: &str) -> Self {
        let bucket = Self::start(name, binary);
        std::fs::write(bucket.root.path().join("wrangler.jsonc"), wrangler).unwrap();
        bucket.redeploy(worker);
        bucket
    }

    /// Start the S3 server with an empty bucket `name`, which `binary`
    /// deploys to and serves.
    pub fn start(name: &str, binary: PathBuf) -> Self {
        let gateway =
            std::env::var_os("VERSITYGW").expect("VERSITYGW points to a VersityGW v1.11.0 binary");
        let root = tempfile::tempdir().expect("an isolated fleet directory");
        let objects = root.path().join("objects");
        let metadata = root.path().join("metadata");
        std::fs::create_dir_all(objects.join(name)).unwrap();
        std::fs::create_dir(&metadata).unwrap();
        // VersityGW names no port it bound, so the test picks one, and
        // another process can take it first; then the gateway starts again.
        let (gateway, env) = (0..5)
            .find_map(|_| start_gateway(&gateway, name, &metadata, &objects))
            .expect("the S3 server found a free port in five tries");
        Self {
            binary,
            env,
            _gateway: gateway,
            root,
        }
    }

    /// The bucket's client environment variable `name`, such as
    /// `S3_ENDPOINT`.
    #[allow(dead_code)]
    pub fn var(&self, name: &str) -> &str {
        let (_, value) = (self.env.iter())
            .find(|(key, _)| *key == name)
            .unwrap_or_else(|| panic!("the bucket sets {name}"));
        value
    }

    /// Set the bucket's client environment variable `name` for every client
    /// started from now on, nodes and deploys alike.
    #[allow(dead_code)]
    pub fn set_var(&mut self, name: &str, value: String) {
        let (_, old) = (self.env.iter_mut())
            .find(|(key, _)| *key == name)
            .unwrap_or_else(|| panic!("the bucket sets {name}"));
        *old = value;
    }

    /// Deploy `worker` as the bucket's next version.
    #[allow(dead_code)]
    pub fn redeploy(&self, worker: &str) {
        std::fs::write(self.root.path().join("index.js"), worker).unwrap();
        self.deploy_project(self.root.path());
    }

    /// Deploy the project in `dir`, with its own `wrangler.jsonc`, as the
    /// bucket's next version.
    pub fn deploy_project(&self, dir: &Path) {
        assert!(self
            .command()
            .arg("deploy")
            .arg(dir)
            .status()
            .expect("deploy through S3")
            .success());
    }

    /// The binary with the bucket's credentials, for a `celld` subcommand
    /// such as `r2`.
    pub fn command(&self) -> Command {
        let mut command = Command::new(&self.binary);
        command
            .envs(self.env.iter().map(|(key, value)| (key, value)))
            .env_remove("AWS_SESSION_TOKEN");
        command
    }

    /// A production node named `node` serving the bucket, in `durability`.
    #[allow(dead_code)]
    pub fn node(&self, node: &str, durability: &str) -> (Server, u16) {
        self.node_with(node, durability, &[])
    }

    /// [`Bucket::node`] with `env` set in its environment.
    #[allow(dead_code)]
    pub fn node_with(&self, node: &str, durability: &str, env: &[(&str, &str)]) -> (Server, u16) {
        let (server, port, _) = self.node_ports(node, durability, env);
        (server, port)
    }

    /// [`Bucket::node_with`], also returning the internal port, which
    /// serves `/state`.
    #[allow(dead_code)]
    pub fn node_ports(
        &self,
        node: &str,
        durability: &str,
        env: &[(&str, &str)],
    ) -> (Server, u16, u16) {
        // Both listeners bind port 0 and the node names the ports it got,
        // advertising the internal one to its peers.
        let mut command = self.command();
        command
            .env("CELLD_NODE", node)
            .env("CELLD_WATCH", self.root.path().join(node))
            .env("CELLD_DURABILITY", durability)
            .args(["--listen", "127.0.0.1:0"])
            .args(["--internal-listen", "127.0.0.1:0"])
            .envs(env.iter().copied());
        let (server, port) =
            ready(command, "celld listening on 127.0.0.1:").expect("port 0 is always free");
        let internal = announced_port(&server.logs(), "celld internal listening on 127.0.0.1:")
            .expect("the node names its internal port");
        (server, port, internal)
    }
}
