// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Worker Loader module that is not the main module sees every name of
//! `cloudflare:workers` it imports (denoland/celld#304). The stub for an
//! external specifier used to carry only the names of the first module that
//! imported it, so a sibling's other names failed to link and its namespace
//! import listed only those names.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test loader_sibling_imports
//! ```
//!
//! The ignored test deploys through S3 and starts two production servers.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test loader_sibling_imports \
//!   sibling_imports_on_s3 -- --ignored --nocapture
//! ```
//!
//! `CELLD_LOADER_TEST_BINARY` can select an unfixed binary for a red control.

use std::path::PathBuf;
mod servers;

const WRANGLER: &str = r#"{
  "name": "loader-sibling-imports",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "worker_loaders": [{ "binding": "LOADER" }]
}
"#;

// Each mode loads one bundle. `issue` is the issue's bundle: the main module
// and a sibling import different names. In `siblings` the main module
// imports none, and two siblings import different names. In `namespace` a
// sibling takes the whole module while the main module names one export.
const WORKER: &str = r#"
const ENTRY = `import { WorkerEntrypoint } from "cloudflare:workers";
import { probe } from "./lib.js";
export default class extends WorkerEntrypoint { fetch() { return Response.json(probe()); } }`;

const BUNDLES = {
  issue: {
    "main.js": ENTRY,
    "lib.js": `import { RpcTarget, waitUntil, env } from "cloudflare:workers";
export const probe = () => [typeof RpcTarget, typeof waitUntil, typeof env];`,
  },
  siblings: {
    "main.js": `import { a } from "./a.js";
import { b } from "./b.js";
export default { fetch() { return Response.json([...a(), ...b()]); } };`,
    "a.js": `import { RpcTarget } from "cloudflare:workers";
export const a = () => [typeof RpcTarget];`,
    "b.js": `import { waitUntil, env } from "cloudflare:workers";
export const b = () => [typeof waitUntil, typeof env];`,
  },
  namespace: {
    "main.js": ENTRY,
    "lib.js": `import * as W from "cloudflare:workers";
export const probe = () => [typeof W.RpcTarget, typeof W.waitUntil, typeof W.env];`,
  },
};

export default {
  async fetch(request, env) {
    const mode = new URL(request.url).searchParams.get("mode");
    const worker = env.LOADER.get(mode, () => ({
      compatibilityDate: "2026-01-01", mainModule: "main.js", modules: BUNDLES[mode],
    }));
    try {
      return await worker.getEntrypoint().fetch(request);
    } catch (error) {
      return new Response(String(error), { status: 500 });
    }
  },
};
"#;

#[test]
fn sibling_sees_every_name_it_imports() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("wrangler.jsonc");
    std::fs::write(project.path().join("index.js"), WORKER).expect("index.js");
    let (_server, port) = servers::dev(project.path());
    check_modes(&[port]);
}

fn check_modes(ports: &[u16]) {
    let mut failures = Vec::new();
    for (index, mode) in ["issue", "siblings", "namespace"].into_iter().enumerate() {
        let port = ports[index % ports.len()];
        let response = servers::get(port, &format!("/?mode={mode}")).expect("celld still listens");
        eprintln!("{mode} on port {port}: {response:?}");
        if response != (200, r#"["function","function","object"]"#.to_string()) {
            failures.push(mode);
        }
    }
    assert!(failures.is_empty(), "failed modes: {failures:?}");
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn sibling_imports_on_s3() {
    let binary = std::env::var_os("CELLD_LOADER_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_celld")));
    let bucket = servers::Bucket::deploy("loader-sibling-imports", binary, WRANGLER, WORKER);
    let (_a, a) = bucket.node("loader-test-a", "bucket");
    let (_b, b) = bucket.node("loader-test-b", "bucket");
    check_modes(&[a, b]);
}
