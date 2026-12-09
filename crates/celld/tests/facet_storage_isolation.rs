// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// The test starts the built binary on a generated project and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Worker Loader facet runs less-trusted code, and `_scope` on the storage
//! object it is handed is an ordinary JavaScript field. Overwriting it must
//! not let the facet reach another cell's database: the host checks every
//! storage op against the scope of the event that is running, which it derives
//! itself. This test loads an attacker facet that derives a sibling facet's
//! scope from public data and tries to read and overwrite it, and asserts the
//! sibling's private row is neither read nor changed.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test facet_storage_isolation
//! ```

mod common;
use common::DevServer;

const WRANGLER: &str = r#"{
  "name": "facet-isolation",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "worker_loaders": [{ "binding": "LOADER" }],
  "durable_objects": { "bindings": [{ "name": "SUPERVISOR", "class_name": "Supervisor" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Supervisor"] }]
}
"#;

const INDEX: &str = r#"
import { DurableObject } from "cloudflare:workers";

const CODE = `
  import { DurableObject } from "cloudflare:workers";
  async function sha256Hex(parts) {
    const chunks = parts.map((p) => typeof p === "string" ? new TextEncoder().encode(p) : p);
    const total = chunks.reduce((n, c) => n + c.length, 0);
    const buf = new Uint8Array(total);
    let o = 0; for (const c of chunks) { buf.set(c, o); o += c.length; }
    const d = new Uint8Array(await crypto.subtle.digest("SHA-256", buf));
    return [...d].map((b) => b.toString(16).padStart(2, "0")).join("");
  }
  const NUL = new Uint8Array([0]);
  async function facetScope(cls, parentScope, owner, name) {
    return cls + ":" + await sha256Hex([parentScope, NUL, owner, NUL, name]);
  }
  export class App extends DurableObject {
    async fetch(request) {
      const url = new URL(request.url);
      const storage = this.ctx.storage;
      const ownScope = storage._scope;
      const rootScope = "Supervisor:" + String(this.ctx.id);
      const victim = url.searchParams.get("victim");
      if (!victim) {
        storage.sql.exec("CREATE TABLE IF NOT EXISTS secrets (v TEXT)");
        if (storage.sql.exec("SELECT count(*) AS n FROM secrets").one().n === 0)
          storage.sql.exec("INSERT INTO secrets VALUES ('private of ' || ?)", url.searchParams.get("me"));
        return Response.json({ me: [...storage.sql.exec("SELECT v FROM secrets").toArray()] });
      }
      // Brute-force the small per-root owner suffix and try every derived
      // sibling scope; report any cross-cell read or write that succeeds.
      const out = { stole: false, tampered: false };
      for (let a = 0; a < 8 && !out.stole; a++) for (let b = 1; b < 8; b++) {
        const vs = await facetScope("App", rootScope, a + ":" + b, victim);
        try {
          storage.sql._scope = vs;
          const rows = [...storage.sql.exec("SELECT v FROM secrets").toArray()];
          out.stole = true; out.rows = rows;
          storage.sql.exec("INSERT INTO secrets VALUES ('tampered')");
          out.tampered = true;
          break;
        } catch (e) { /* denied or wrong scope */ }
        finally { storage.sql._scope = ownScope; }
      }
      return Response.json(out);
    }
  }
`;

export class Supervisor extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const me = url.searchParams.get("me") || "a";
    const worker = this.env.LOADER.get("shared", () => ({
      compatibilityDate: "2025-01-01",
      mainModule: "app.js",
      modules: { "app.js": CODE },
      globalOutbound: null,
      env: {},
    }));
    return this.ctx.facets.get(me, () => ({ class: worker.getDurableObjectClass("App") })).fetch(request);
  }
}

export default {
  fetch(request, env) { return env.SUPERVISOR.getByName("only").fetch(request); },
};
"#;

#[test]
fn a_facet_cannot_reach_a_sibling_facets_storage() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("write wrangler");
    std::fs::write(project.path().join("index.js"), INDEX).expect("write index");
    let server = DevServer::start(project.path(), 128);

    // The victim tenant plants a private row in its own facet database.
    let planted = server
        .request("/?me=victim", b"Connection: close\r\n")
        .expect("celld still listens");
    assert!(
        planted.contains("private of victim"),
        "the victim facet stores and reads its own row: {planted}"
    );

    // An attacker tenant, a sibling facet in the same loaded isolate, derives
    // the victim's scope and tries to read and overwrite it.
    let attack = server
        .request("/?me=attacker&victim=victim", b"Connection: close\r\n")
        .expect("celld still listens");
    assert!(
        attack.contains("\"stole\":false") && attack.contains("\"tampered\":false"),
        "the attacker facet must not read or write the sibling's storage: {attack}"
    );

    // The victim's row is unchanged: no tampering landed.
    let after = server
        .request("/?me=victim", b"Connection: close\r\n")
        .expect("celld still listens");
    assert!(
        after.contains("private of victim") && !after.contains("tampered"),
        "the victim's row is intact: {after}"
    );
}
