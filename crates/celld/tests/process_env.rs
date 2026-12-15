// The test starts the built binary on a generated Worker and talks to it over
// a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! `process.env` holds the Worker's vars under the flags workerd populates it
//! with, and `node:process` is the global `process`. `process.env` stayed
//! empty, and `node:process` was a stub whose every `env` name read as a
//! truthy function: denoland/celld#296. The expected lines are what
//! `wrangler dev` answers for the same Worker, from the issue's table.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test process_env
//! ```

mod common;

use common::DevServer;

/// One `name=typeof:value` line per read; a module-scope read comes first.
const WORKER: &str = r#"
import nodeProcess, { env as importedEnv } from "node:process";
const atLoad = process.env.FROM_VARS;
const show = (value) => `${typeof value}:${typeof value === "string" ? value : ""}`;
export default {
  fetch(request, env) {
    const lines = [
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
    return new Response(lines.join("\n") + "\n");
  },
};
"#;

fn lines(flags: &str) -> Vec<String> {
    let project = tempfile::tempdir().expect("a project directory");
    let wrangler = format!(
        r#"{{ "name": "env-probe", "main": "worker.js", "compatibility_date": "2026-01-01",
             "compatibility_flags": [{flags}], "vars": {{ "FROM_VARS": "set-in-vars" }} }}"#
    );
    std::fs::write(project.path().join("wrangler.jsonc"), wrangler).expect("wrangler.jsonc");
    std::fs::write(
        project.path().join(".dev.vars"),
        "FROM_VARS=set-in-vars\nFROM_DEV_VARS=set-in-dev-vars\n",
    )
    .expect(".dev.vars");
    std::fs::write(project.path().join("worker.js"), WORKER).expect("worker.js");
    let server = DevServer::start(project.path(), 128);
    let response = server
        .request("/", b"Connection: close\r\n")
        .expect("celld still listens");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let body = response.split_once("\r\n\r\n").expect("a body").1;
    body.lines().map(str::to_owned).collect()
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
    assert_eq!(lines(r#""nodejs_compat""#), populated);
    assert_eq!(
        lines(r#""nodejs_compat", "nodejs_compat_populate_process_env""#),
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
        lines(r#""nodejs_compat", "nodejs_compat_do_not_populate_process_env""#),
        empty
    );
    assert_eq!(
        lines(r#""nodejs_compat", "disallow_importable_env""#),
        empty
    );
    // Before 2026-08-04 the date alone does not turn on Node.js compatibility.
    assert_eq!(lines(""), empty);
}
