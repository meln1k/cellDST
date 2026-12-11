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

mod common;

use common::DevServer;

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
// Under a 16 MiB isolate limit: 16,264,832 bytes of scratch plus the
// two-byte password, four-byte salt and 512,378-byte output fit exactly.
const budgetOptions = { N: 4096, r: 31, p: 1, maxmem: 16264832 };
const budgetCases = {
  boundary: () => scryptSync("pw", "salt", 512378, budgetOptions),
  aboveBoundary: () => derive("pw", "salt", 512379, budgetOptions),
  largerInput: () => scryptSync("pw", "12345", 512378, budgetOptions),
  oversizedOutput: () => scryptSync("pw", "salt", 32 * 1024 * 1024,
    { N: 2, r: 1, p: 1 }),
  // maxmem still limits scratch, not output or input copies.
  maxmemIsScratchOnly: () => scryptSync("pw", "salt", 1024,
    { N: 2, r: 1, p: 1, maxmem: 640 }),
};
export default {
  async fetch(request) {
    const budget = new URL(request.url).pathname === "/budget";
    const lines = [];
    for (const [name, run] of Object.entries(budget ? budgetCases : cases)) {
      try {
        const key = await run();
        const value = budget
          ? `${key.length}:${key.subarray(0, 16).toString("hex")}`
          : key.toString("hex");
        lines.push(`${name}=${value}`);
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
    let server = DevServer::start(project.path(), 128, &[]);
    let response = server
        .request("/", b"Connection: close\r\n")
        .expect("celld still listens");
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

#[test]
fn scrypt_holds_inputs_scratch_and_output_to_the_isolate_budget() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("wrangler.jsonc");
    std::fs::write(project.path().join("worker.js"), WORKER).expect("worker.js");
    let server = DevServer::start(project.path(), 16, &[]);
    let response = server
        .request("/budget", b"Connection: close\r\n")
        .expect("celld still listens");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let body = response.split_once("\r\n\r\n").expect("a body").1;
    // Prefixes independently derived with Python's hashlib.scrypt (OpenSSL).
    let expected = [
        "boundary=512378:eef2415f6831797bda2c74d6e67a2fbc",
        "aboveBoundary=RangeError ERR_CRYPTO_INVALID_SCRYPT_PARAMS",
        "largerInput=RangeError ERR_CRYPTO_INVALID_SCRYPT_PARAMS",
        "oversizedOutput=RangeError ERR_CRYPTO_INVALID_SCRYPT_PARAMS",
        "maxmemIsScratchOnly=1024:a22ef056777184a8f40be275b0749299",
    ];
    assert_eq!(body.lines().collect::<Vec<_>>(), expected);
}
