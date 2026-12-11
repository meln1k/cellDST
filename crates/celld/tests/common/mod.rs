//! Shared lifecycle and HTTP transport for real-binary Worker tests.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A real `celld dev` process, stopped even if a test panics.
pub struct DevServer {
    child: Child,
    port: u16,
}

impl DevServer {
    /// `env` adds variables to the ones this process has.
    pub fn start(project: &Path, heap_limit_mb: usize, env: &[(&str, &str)]) -> Self {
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
                .envs(env.iter().copied())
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
            if server
                .request("/.well-known/celld/health", b"Connection: close\r\n")
                .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
            {
                return server;
            }
            assert!(Instant::now() < deadline, "celld did not become ready");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// The port `celld dev` listens on, for a client other than [`Self::request`].
    #[allow(dead_code)]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// GET with raw header lines, including `Connection: close` so a rejected
    /// upgrade closes too. `None` while the listener is not yet up.
    pub fn request(&self, path: &str, headers: &[u8]) -> Option<String> {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .expect("a read timeout");
        let mut head = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n").into_bytes();
        head.extend_from_slice(headers);
        head.extend_from_slice(b"\r\n");
        stream.write_all(&head).expect("the request is written");
        let mut response = Vec::new();
        stream
            .read_to_end(&mut response)
            .unwrap_or_else(|error| panic!("GET {path} got no answer: {error}"));
        Some(String::from_utf8(response).expect("a UTF-8 response"))
    }
}

impl Drop for DevServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
