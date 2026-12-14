// The test runs the built binary on generated projects, outside the
// execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Durable Object binding that names another script with `script_name` is
//! refused at deploy, naming the key, as a queue consumer's or a workflow's
//! `script_name` is (denoland/celld#312). celld read only `name` and
//! `class_name`, so it counted the other script's class as the deploying
//! script's own: `celld deploy` accepted the binding, and every node that then
//! loaded both scripts refused to start, "Durable Object class Counter is
//! exported by more than one co-hosted script".
//!
//! `celld deploy --dry-run` bundles with esbuild, found on `PATH` or in
//! `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test do_binding_script_name
//! ```
//!
//! The ignored test deploys through S3 and starts two production nodes.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test do_binding_script_name \
//!   a_foreign_script_name_is_refused_on_s3 -- --ignored --nocapture
//! ```

use std::process::Command;
mod servers;

/// Worker `a` exports `Counter` and binds it.
const WRANGLER_A: &str = r#"{
  "name": "a", "main": "index.js", "compatibility_date": "2026-09-08",
  "durable_objects": { "bindings": [{ "name": "COUNTER", "class_name": "Counter" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Counter"] }]
}"#;

const WORKER_A: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Counter extends DurableObject {
  async fetch() {
    const count = (this.ctx.storage.kv.get("count") ?? 0) + 1;
    this.ctx.storage.kv.put("count", count);
    return new Response(String(count));
  }
}
export default {
  fetch(request, env) { return env.COUNTER.getByName("one").fetch(request); },
};
"#;

/// Worker `b` binds `a`'s class with `script_name` and calls `a` through a
/// service binding: the issue's layout.
const WRANGLER_B: &str = r#"{
  "name": "b", "main": "index.js", "compatibility_date": "2026-09-08",
  "durable_objects": { "bindings": [{ "name": "COUNTER", "class_name": "Counter", "script_name": "a" }] },
  "services": [{ "binding": "A", "service": "a" }]
}"#;

const WORKER_B: &str = r#"
export default { fetch(request, env) { return env.A.fetch(request); } };
"#;

/// `celld deploy --dry-run` on a project, which reads its config as a deploy
/// does without a bucket.
fn dry_run(wrangler: &str, worker: &str) -> std::process::Output {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), wrangler).unwrap();
    std::fs::write(project.path().join("index.js"), worker).unwrap();
    Command::new(env!("CARGO_BIN_EXE_celld"))
        .args(["deploy", "--dry-run"])
        .arg(project.path())
        .output()
        .expect("celld deploy runs")
}

fn assert_refused(output: &std::process::Output) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "deploy accepted b: {stderr}");
    assert!(
        stderr.contains("COUNTER") && stderr.contains("`script_name` \"a\""),
        "the refusal names the binding and its `script_name`: {stderr}"
    );
}

#[test]
fn a_foreign_script_name_is_refused() {
    assert_refused(&dry_run(WRANGLER_B, WORKER_B));
    // A binding that names its own script binds its own class, as on
    // Cloudflare.
    let own = dry_run(
        &WRANGLER_A.replace(
            r#""class_name": "Counter" }"#,
            r#""class_name": "Counter", "script_name": "a" }"#,
        ),
        WORKER_A,
    );
    assert!(
        own.status.success(),
        "{}",
        String::from_utf8_lossy(&own.stderr)
    );
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn a_foreign_script_name_is_refused_on_s3() {
    let binary = std::env::var_os("CELLD_DO_SCRIPT_NAME_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let bucket = servers::Bucket::deploy("do-script-name", binary, WRANGLER_A, WORKER_A);
    assert_refused(&bucket.deploy_project("b", WRANGLER_B, WORKER_B));
    // Both nodes start on `a` alone and share its one counter.
    let (_first, first) = bucket.node("first", "bucket");
    let (_second, second) = bucket.node("second", "bucket");
    for (expected, port) in [(1, first), (2, second)] {
        let (status, body) = servers::get(port, "/").expect("celld serves");
        assert_eq!((status, body), (200, expected.to_string()));
    }
}
