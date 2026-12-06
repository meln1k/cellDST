//! Shared lifecycle and HTTP transport for real-binary Worker tests.

use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

pub struct Server {
    child: Child,
    port: u16,
}

impl Server {
    pub fn start(project: &Path, heap_limit_mb: usize) -> Self {
        let port = TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a free local port")
            .port();
        let mut server = Self {
            child: Command::new(env!("CARGO_BIN_EXE_celld"))
                .arg("dev")
                .arg(project)
                .args(["--no-watch", "--port", &port.to_string()])
                .env("CELLD_V8_HEAP_LIMIT_MB", heap_limit_mb.to_string())
                .stdout(Stdio::null())
                .spawn()
                .expect("celld starts"),
            port,
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = server.child.try_wait().expect("celld's status") {
                panic!("celld exited with {status}; `celld dev` bundles with esbuild, on PATH or in CELLD_ESBUILD");
            }
            if request(port, "/.well-known/celld/health")
                .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
            {
                return server;
            }
            assert!(Instant::now() < deadline, "celld did not become ready");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    pub fn request(&self, path: &str) -> String {
        request(self.port, path).expect("celld still listens")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One request on a fresh connection; `None` while nothing listens yet.
fn request(port: u16, path: &str) -> Option<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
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
