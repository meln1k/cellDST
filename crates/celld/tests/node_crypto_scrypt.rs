// The test starts the built binary on a generated Worker and talks to it over
// a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! `scrypt` and `scryptSync` from `node:crypto` derive the key Node derives,
//! with Node's defaults and its parameter errors. They threw
//! `ERR_METHOD_NOT_IMPLEMENTED`, which broke Better Auth's password sign-in:
//! denoland/celld#326. Each expected key below is what Node 26 returns for
//! the same call.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test node_crypto_scrypt
//! ```

use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

struct Server(Child);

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

const WRANGLER: &str = r#"{ "name": "scrypt", "main": "worker.js", "compatibility_date": "2026-09-08", "compatibility_flags": ["nodejs_compat"] }"#;

/// Answers one `name=hex key` or `name=ErrorName CODE` line per case.
const WORKER: &str = r#"
import { scrypt, scryptSync } from "node:crypto";
const derive = (...args) => new Promise((resolve, reject) =>
  scrypt(...args, (error, key) => (error ? reject(error) : resolve(key))));
const cases = {
  // The issue's reproduction, as Better Auth calls it.
  issue: () => derive("password", "salt", 64,
    { N: 16384, r: 16, p: 1, maxmem: 128 * 16384 * 16 * 2 }),
  // RFC 7914, section 12, through the aliases.
  rfc7914: () => derive("password", "NaCl", 64,
    { cost: 1024, blockSize: 8, parallelization: 16 }),
  defaults: () => scryptSync("pw", "salt", 32),
  empty: () => scryptSync("pw", "salt", 0),
  // 128 * 16 * (16384 + 2) + 128 * 16 bytes: just over the default 32 MiB.
  overDefaultMaxmem: () => scryptSync("password", "salt", 64, { N: 16384, r: 16 }),
  notPowerOfTwo: () => derive("a", "b", 16, { N: 3 }),
  aliasPair: () => scryptSync("a", "b", 16, { N: 2, cost: 2 }),
  // 1 GiB of working set: Node would allocate it; celld holds scrypt to the
  // isolate's heap limit.
  overHeapLimit: () => scryptSync("a", "b", 16, { N: 2 ** 20, r: 8, maxmem: 2 ** 40 }),
};
export default {
  async fetch() {
    const lines = [];
    for (const [name, run] of Object.entries(cases)) {
      try {
        lines.push(`${name}=${(await run()).toString("hex")}`);
      } catch (error) {
        lines.push(`${name}=${error.name} ${error.code}`);
      }
    }
    return new Response(lines.join("\n") + "\n");
  },
};
"#;

#[test]
fn scrypt_derives_the_key_node_derives() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("wrangler.jsonc");
    std::fs::write(project.path().join("worker.js"), WORKER).expect("worker.js");
    let port = free_port();
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_celld"))
            .arg("dev")
            .arg(project.path())
            .args(["--no-watch", "--port", &port.to_string()])
            .stdout(Stdio::null())
            .spawn()
            .expect("celld starts"),
    );

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = server.0.try_wait().expect("celld's status") {
            panic!("celld exited with {status}; `celld dev` bundles with esbuild, on PATH or in CELLD_ESBUILD");
        }
        if request(port, "/.well-known/celld/health")
            .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
        {
            break;
        }
        assert!(Instant::now() < deadline, "celld did not become ready");
        std::thread::sleep(Duration::from_millis(200));
    }

    let response = request(port, "/").expect("celld still listens");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let body = response.split_once("\r\n\r\n").expect("a body").1;
    let expected = [
        "issue=4492c239e5f7cde6b80026c442569a0a51ac2e47e57af11519f19cfec693ad10\
         da45c7615a5eebd7286336f1e35727d895114939b08e5d1bc23a9d2ddb610bb9",
        "rfc7914=fdbabe1c9d3472007856e7190d01e9fe7c6ad7cbc8237830e77376634b373162\
         2eaf30d92e22a3886ff109279d9830dac727afb94a83ee6d8360cbdfa2cc0640",
        "defaults=c0b515908e61334cae6d6003c00be60e2e675878c9ac8ba282e1d70c335d3012",
        "empty=",
        "overDefaultMaxmem=RangeError ERR_CRYPTO_INVALID_SCRYPT_PARAMS",
        "notPowerOfTwo=RangeError ERR_CRYPTO_INVALID_SCRYPT_PARAMS",
        "aliasPair=TypeError ERR_INCOMPATIBLE_OPTION_PAIR",
        "overHeapLimit=RangeError ERR_CRYPTO_INVALID_SCRYPT_PARAMS",
    ];
    assert_eq!(body.lines().collect::<Vec<_>>(), expected);
}
