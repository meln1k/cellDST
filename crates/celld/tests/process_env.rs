// The test starts the built binary on a generated Worker and talks to it over
// HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! `process.env` holds the Worker's vars under the flags workerd populates it
//! with, and `node:process` is the global `process`. `process.env` stayed
//! empty, and `node:process` was a stub whose every `env` name read as a
//! truthy function: denoland/celld#296. The expected lines are what
//! `wrangler dev` answers for the same Worker, from the issue's table, and
//! what workerd's `getInitialEnv()` copies from a loaded Worker's env.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test process_env
//! ```
//!
//! The ignored test deploys through S3 and serves the Worker from two
//! production nodes. Supply a VersityGW v1.11.0 binary
//! (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test process_env \
//!   process_env_holds_the_vars_on_two_nodes_on_s3 -- --ignored --nocapture
//! ```
//!
//! Run it on another build with `CELLD_PROCESS_ENV_TEST_BINARY`.

mod servers;

/// One `name=typeof:value` line per read; a module-scope read comes first.
/// `/loaded` answers the same reads from a Worker Loader worker, and
/// `/durable` from a Durable Object, which stores what it read.
const WORKER: &str = r#"
import nodeProcess, { env as importedEnv } from "node:process";
import { DurableObject } from "cloudflare:workers";
const atLoad = process.env.FROM_VARS;
const show = (value) => `${typeof value}:${typeof value === "string" ? value : ""}`;
const reads = (env) => [
  `atLoad=${show(atLoad)}`,
  `handlerEnv=${show(env.FROM_DEV_VARS)}`,
  `global=${show(globalThis.process.env.FROM_VARS)}`,
  `globalDevVars=${show(globalThis.process.env.FROM_DEV_VARS)}`,
  `keys=${Object.keys(globalThis.process.env).sort().join(",")}`,
  `imported=${show(nodeProcess.env.FROM_VARS)}`,
  `importedUnset=${show(nodeProcess.env.UNSET_NAME)}`,
  `namedEnv=${show(importedEnv.FROM_VARS)}`,
  `same=${nodeProcess === globalThis.process}`,
];
const LOADED = `
const atLoad = process.env.TEXT;
export default {
  fetch() {
    const keys = Object.keys(process.env).sort();
    return new Response([
      "atLoad=" + atLoad,
      "keys=" + keys.join(","),
      ...keys.map((key) => key + "=" + process.env[key]),
    ].join("\\n") + "\\n");
  },
};`;
export class Seen extends DurableObject {
  async fetch() {
    const count = ((await this.ctx.storage.get("count")) ?? 0) + 1;
    await this.ctx.storage.put({ count, seen: process.env.FROM_VARS });
    return new Response(`count=${count}\nseen=${await this.ctx.storage.get("seen")}\n`);
  }
}
export default {
  fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/durable") return env.SEEN.getByName("one").fetch(request);
    if (path === "/loaded") {
      // A string, JSON values, and a binding, which workerd leaves out.
      return env.LOADER.get("loaded", () => ({
        compatibilityDate: "2026-01-01", compatibilityFlags: ["nodejs_compat"],
        mainModule: "index.js", modules: { "index.js": LOADED },
        env: { TEXT: "text", COUNT: 3, LIST: [1, { a: null }], SELF: env.SELF },
      })).getEntrypoint().fetch(request);
    }
    return new Response(reads(env).join("\n") + "\n");
  },
};
"#;

fn wrangler(flags: &str) -> String {
    format!(
        r#"{{ "name": "env-probe", "main": "index.js", "compatibility_date": "2026-01-01",
             "compatibility_flags": [{flags}], "vars": {{ "FROM_VARS": "set-in-vars" }},
             "services": [{{ "binding": "SELF", "service": "env-probe" }}],
             "worker_loaders": [{{ "binding": "LOADER" }}],
             "durable_objects": {{ "bindings": [{{ "name": "SEEN", "class_name": "Seen" }}] }},
             "migrations": [{{ "tag": "v1", "new_sqlite_classes": ["Seen"] }}] }}"#
    )
}

fn lines(port: u16, path: &str) -> Vec<String> {
    let (status, body) = servers::get(port, path).expect("celld still listens");
    assert_eq!(status, 200, "{path}: {body}");
    body.lines().map(str::to_owned).collect()
}

/// `celld dev` on the probe with `flags`, and its answer to `path`.
fn dev(flags: &str, path: &str) -> Vec<String> {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), wrangler(flags)).unwrap();
    std::fs::write(
        project.path().join(".dev.vars"),
        "FROM_VARS=set-in-vars\nFROM_DEV_VARS=set-in-dev-vars\n",
    )
    .unwrap();
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    lines(port, path)
}

#[test]
fn process_env_holds_the_vars_with_nodejs_compat() {
    let populated = [
        "atLoad=string:set-in-vars",
        "handlerEnv=string:set-in-dev-vars",
        "global=string:set-in-vars",
        "globalDevVars=string:set-in-dev-vars",
        "keys=FROM_DEV_VARS,FROM_VARS",
        "imported=string:set-in-vars",
        "importedUnset=undefined:",
        "namedEnv=string:set-in-vars",
        "same=true",
    ];
    assert_eq!(dev(r#""nodejs_compat""#, "/"), populated);
    assert_eq!(
        dev(
            r#""nodejs_compat", "nodejs_compat_populate_process_env""#,
            "/"
        ),
        populated
    );
}

#[test]
fn process_env_stays_empty_without_the_populate_flags() {
    // `process` is still the one object, and an unset name still reads as
    // undefined; only the vars are withheld.
    let empty = [
        "atLoad=undefined:",
        "handlerEnv=string:set-in-dev-vars",
        "global=undefined:",
        "globalDevVars=undefined:",
        "keys=",
        "imported=undefined:",
        "importedUnset=undefined:",
        "namedEnv=undefined:",
        "same=true",
    ];
    assert_eq!(
        dev(
            r#""nodejs_compat", "nodejs_compat_do_not_populate_process_env""#,
            "/"
        ),
        empty
    );
    assert_eq!(
        dev(r#""nodejs_compat", "disallow_importable_env""#, "/"),
        empty
    );
    // Before 2026-08-04 the date alone does not turn on Node.js compatibility.
    assert_eq!(dev("", "/"), empty);
}

#[test]
fn a_loaded_worker_reads_its_own_env_from_process_env() {
    assert_eq!(
        dev(r#""nodejs_compat""#, "/loaded"),
        [
            "atLoad=text",
            "keys=COUNT,LIST,TEXT",
            "COUNT=3",
            r#"LIST=[1,{"a":null}]"#,
            "TEXT=text",
        ]
    );
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn process_env_holds_the_vars_on_two_nodes_on_s3() {
    let binary = std::env::var_os("CELLD_PROCESS_ENV_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let bucket = servers::Bucket::deploy(
        "process-env",
        binary,
        &wrangler(r#""nodejs_compat""#),
        WORKER,
    );
    let nodes = [
        bucket.node("process-env-a", "bucket"),
        bucket.node("process-env-b", "bucket"),
    ];
    for (_, port) in &nodes {
        assert_eq!(
            lines(*port, "/"),
            [
                "atLoad=string:set-in-vars",
                "handlerEnv=undefined:",
                "global=string:set-in-vars",
                "globalDevVars=undefined:",
                "keys=FROM_VARS",
                "imported=string:set-in-vars",
                "importedUnset=undefined:",
                "namedEnv=string:set-in-vars",
                "same=true",
            ]
        );
    }
    // The object lives on one node; the other forwards to it, and each
    // write it acknowledges records what its process.env held.
    for (count, (_, port)) in nodes.iter().enumerate() {
        assert_eq!(
            lines(*port, "/durable"),
            [format!("count={}", count + 1), "seen=set-in-vars".into()]
        );
    }
}
