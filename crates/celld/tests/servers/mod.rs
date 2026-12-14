//! Real celld servers for tests that talk HTTP to them: `celld dev` on a
//! project, and production nodes on a Worker deployed to a local S3 server.
//!
//! The S3 server is VersityGW v1.11.0
//! (https://github.com/versity/versitygw/releases), found in `VERSITYGW`.

// Each test that includes this module uses only part of it.
#![allow(dead_code)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A process stopped when dropped, even if the test panics.
pub struct Server(Child);

impl Server {
    /// Ask the process to shut down gracefully, as an orchestrator does.
    #[allow(dead_code)]
    pub fn terminate(&self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(status.success(), "SIGTERM reaches celld");
    }

    /// Wait up to `limit` for the process to exit; whether it did.
    #[allow(dead_code)]
    pub fn exits_within(&mut self, limit: Duration) -> bool {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if self.0.try_wait().expect("celld's status").is_some() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }
}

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

/// One GET on a fresh connection; `None` while nothing listens yet. The
/// timeout is longer than the 30 s `blockConcurrencyWhile()` limit, so a
/// request that waits on it shows its rejection.
pub fn get(port: u16, path: &str) -> Option<(u16, String)> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            // Decode chunked peer-forwarded responses through the HTTP client.
            let response = reqwest::Client::new()
                .get(format!("http://127.0.0.1:{port}{path}"))
                .timeout(Duration::from_secs(90))
                .send()
                .await
                .ok()?;
            let status = response.status().as_u16();
            let body = response.text().await.expect("the complete response body");
            Some((status, body))
        })
}

/// Start `command`, which listens on `port`, and wait until it serves.
fn ready(mut command: Command, port: u16) -> (Server, u16) {
    let mut server = Server(command.stdout(Stdio::null()).spawn().expect("celld starts"));
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.0.try_wait().expect("celld's status") {
            panic!("celld exited with {status}");
        }
        if get(port, "/.well-known/celld/health").is_some_and(|response| response.0 == 200) {
            return (server, port);
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// `celld dev` on `project`, which bundles with esbuild, found on `PATH` or
/// in `CELLD_ESBUILD`, with `env` set in its environment.
#[allow(dead_code)]
pub fn dev(project: &Path, env: &[(&str, &str)]) -> (Server, u16) {
    let port = free_port();
    let mut command = Command::new(env!("CARGO_BIN_EXE_celld"));
    command
        .arg("dev")
        .arg(project)
        .args(["--no-watch", "--port", &port.to_string()])
        .envs(env.iter().copied());
    ready(command, port)
}

/// A Worker deployed to a bucket of a local S3 server, which production
/// nodes serve.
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
        let s3_port = free_port();
        // Disposable credentials for this loopback-only server, never a real account.
        let env = vec![
            ("AWS_ACCESS_KEY_ID", format!("{name}-test")),
            ("AWS_SECRET_ACCESS_KEY", format!("{name}-test-local-only")),
            ("AWS_REGION", "us-east-1".to_string()),
            ("S3_ENDPOINT", format!("http://127.0.0.1:{s3_port}")),
            ("CELLD_BUCKET", format!("s3://{name}")),
        ];
        let mut gateway = Server(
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
                .arg(&metadata)
                .arg(&objects)
                .stdout(Stdio::null())
                .spawn()
                .expect("the S3 server starts"),
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        while get(s3_port, "/").is_none() {
            assert!(
                gateway.0.try_wait().unwrap().is_none(),
                "the S3 server exited"
            );
            assert!(Instant::now() < deadline, "the S3 server did not start");
            std::thread::sleep(Duration::from_millis(100));
        }
        eprintln!("S3 server on port {s3_port}");
        Self {
            binary,
            env,
            _gateway: gateway,
            root,
        }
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

    /// Run `celld deploy` on another project, `name`, into the same bucket.
    pub fn deploy_project(&self, name: &str, wrangler: &str, worker: &str) -> std::process::Output {
        let project = self.root.path().join(name);
        std::fs::create_dir(&project).unwrap();
        std::fs::write(project.join("wrangler.jsonc"), wrangler).unwrap();
        std::fs::write(project.join("index.js"), worker).unwrap();
        self.command()
            .arg("deploy")
            .arg(&project)
            .output()
            .expect("deploy through S3")
    }

    fn command(&self) -> Command {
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
        let port = free_port();
        let internal = free_port();
        let peer = format!("127.0.0.1:{internal}");
        let mut command = self.command();
        command
            .env("CELLD_NODE", node)
            .env("CELLD_WATCH", self.root.path().join(node))
            .env("CELLD_DURABILITY", durability)
            .args(["--listen", &format!("127.0.0.1:{port}")])
            .args(["--internal-listen", &peer, "--advertise", &peer])
            .envs(env.iter().copied());
        let (server, port) = ready(command, port);
        (server, port, internal)
    }
}
