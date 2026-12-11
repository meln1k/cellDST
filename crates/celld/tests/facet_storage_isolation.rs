// The test starts the built binary on a generated project and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Worker Loader facet runs less-trusted code, and the `_scope` and `_id`
//! fields on its `ctx`, storage, facets and WebSocket objects are ordinary
//! JavaScript fields. Overwriting them must not reach another cell: every
//! Durable Object op acts on the cell whose event is running, which the host
//! records itself, and socket and cursor ids cannot be counted to. The
//! attacker facet here derives a sibling facet's scope from public data, then
//! tries to read and overwrite the sibling's database through its SQL handle,
//! to step a SQL cursor the sibling left in a module global the two share,
//! to open the sibling's own child facet through its facets object, and,
//! from a loaded Worker of its own, to read and send on the sibling's
//! WebSockets.
//!
//! The same rule refuses a handle the application itself carried to the wrong
//! cell: one a facet's aborted run left in a module global, or one another
//! object stashed.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test facet_storage_isolation
//! ```

mod common;
use common::DevServer;
use fastwebsockets::{Frame, Payload};

const WRANGLER: &str = r#"{
  "name": "facet-isolation",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "worker_loaders": [{ "binding": "LOADER" }],
  "durable_objects": { "bindings": [{ "name": "SUPERVISOR", "class_name": "Supervisor" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Supervisor"] }]
}
"#;

const INDEX: &str = r#"import { DurableObject } from "cloudflare:workers";

const CODE = `
  import { DurableObject } from "cloudflare:workers";
  async function sha256Hex(parts) {
    const chunks = parts.map((p) => typeof p === "string" ? new TextEncoder().encode(p) : p);
    const buf = new Uint8Array(chunks.reduce((n, c) => n + c.length, 0));
    let o = 0; for (const c of chunks) { buf.set(c, o); o += c.length; }
    const d = new Uint8Array(await crypto.subtle.digest("SHA-256", buf));
    return [...d].map((b) => b.toString(16).padStart(2, "0")).join("");
  }
  const NUL = new Uint8Array([0]);
  // Every scope a sibling facet named victim could have: the owner suffix
  // is a small per-root counter.
  async function* siblingScopes(rootScope, victim) {
    for (let a = 0; a < 8; a++) for (let b = 1; b < 8; b++)
      yield "App:" + await sha256Hex([rootScope, NUL, a + ":" + b, NUL, victim]);
  }
  const rows = (sql) => sql.exec("SELECT v FROM secrets").toArray().map((r) => r.v);
  const child = (ctx) => ctx.facets.get("child", () => ({ class: ctx.exports.App }));
  export class App extends DurableObject {
    async fetch(request) {
      const params = new URL(request.url).searchParams;
      const sql = this.ctx.storage.sql;
      sql.exec("CREATE TABLE IF NOT EXISTS secrets (v TEXT)");
      const root = "Supervisor:" + String(this.ctx.id);
      const seen = [];
      switch (params.get("do")) {
        case "plant":
          if (rows(sql).length === 0)
            sql.exec("INSERT INTO secrets VALUES ('private of ' || ?)", params.get("me"));
          return Response.json(rows(sql));
        case "hold":
          // Sibling facets of one loaded Worker share its module globals.
          globalThis.held = sql.exec("SELECT v FROM secrets");
          return new Response("held");
        case "step":
          try { return Response.json([...globalThis.held]); }
          catch (e) { return new Response("refused: " + e.message); }
        case "plant-child":
          return child(this.ctx).fetch("http://x/?do=plant&me=" + params.get("me") + "-child");
        case "read-child":
          return child(this.ctx).fetch("http://x/?do=plant&me=unused");
        case "steal-sql": {
          const own = sql._scope;
          for await (const scope of siblingScopes(root, params.get("victim"))) {
            sql._scope = scope;
            try {
              seen.push(...rows(sql));
              sql.exec("INSERT INTO secrets VALUES ('tampered')");
            } catch {} finally { sql._scope = own; }
          }
          return Response.json(seen);
        }
        case "socket": {
          const [client, server] = Object.values(new WebSocketPair());
          this.ctx.acceptWebSocket(server, ["private"]);
          server.serializeAttachment("token of " + params.get("me"));
          return new Response(null, { status: 101, webSocket: client });
        }
        case "steal-socket": {
          // Name the victim's cell to list its sockets.
          const own = this.ctx._scope;
          for await (const scope of siblingScopes(root, params.get("victim"))) {
            this.ctx._scope = scope;
            try {
              for (const ws of this.ctx.getWebSockets()) {
                seen.push(ws.deserializeAttachment());
                ws.send("injected");
              }
            } catch {} finally { this.ctx._scope = own; }
          }
          // Then send on every socket id it can count to, and on the ids of
          // its own SQL and list cursors, in case one kind of id reveals
          // another's.
          const ids = [];
          for (let n = 1; n < 64; n++) ids.push(n);
          for (let n = 0; n < 64; n++) {
            ids.push(sql.exec("SELECT 1 UNION ALL SELECT 2")._cursorId);
            ids.push(this.ctx.storage.kv.list()._cursor);
          }
          const [, mine] = Object.values(new WebSocketPair());
          this.ctx.acceptWebSocket(mine);
          const id = mine._id;
          for (const n of ids) {
            mine._id = n;
            try { mine.send("injected"); } catch {}
          }
          mine._id = id;
          return Response.json(seen);
        }
        case "steal-facet": {
          const state = this.ctx.facets._state, own = state._scope;
          for await (const scope of siblingScopes(root, params.get("victim"))) {
            state._scope = scope;
            try {
              seen.push(...await (await child(this.ctx).fetch("http://x/?do=plant&me=attacker")).json());
            } catch {} finally { state._scope = own; }
          }
          return Response.json(seen);
        }
      }
      return new Response("unknown", { status: 400 });
    }
    webSocketMessage(ws, message) { ws.send("echo " + message); }
  }
`;

export class Supervisor extends DurableObject {
  async fetch(request) {
    const params = new URL(request.url).searchParams;
    const me = params.get("me");
    // With "own", the tenant gets a loaded Worker of its own, as untrusted
    // code should; without it, the tenants share one.
    const loaded = params.has("own") ? "tenant-" + me : "shared";
    const worker = this.env.LOADER.get(loaded, () => ({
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
fn a_facet_cannot_reach_a_sibling_facets_cells() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("write wrangler");
    std::fs::write(project.path().join("index.js"), INDEX).expect("write index");
    let server = DevServer::start(project.path(), 128);
    let get = |query: &str| {
        server
            .request(&format!("/?{query}"), b"Connection: close\r\n")
            .expect("celld still listens")
    };

    // The victim plants a private row in its own database and in its child
    // facet's.
    assert!(get("me=victim&do=plant").contains("private of victim"));
    assert!(get("me=victim&do=plant-child").contains("private of victim-child"));

    // A sibling derives the victim's scope and tries its SQL handle, then its
    // facets object. What it reads is its own cells, never the victim's.
    let through_sql = get("me=attacker&do=steal-sql&victim=victim");
    assert!(
        !through_sql.contains("victim"),
        "the SQL handle reached the victim's database: {through_sql}"
    );
    let through_facets = get("me=attacker&do=steal-facet&victim=victim");
    assert!(
        !through_facets.contains("victim"),
        "the facets object reached the victim's child facet: {through_facets}"
    );

    // A cursor the victim left in a shared global steps only for the victim.
    assert!(get("me=victim&do=hold").contains("held"));
    let through_cursor = get("me=attacker&do=step");
    assert!(
        !through_cursor.contains("victim"),
        "the attacker stepped the victim's cursor: {through_cursor}"
    );

    // The victim's rows are intact.
    let own = get("me=victim&do=plant");
    assert!(
        own.contains("private of victim") && !own.contains("tampered"),
        "{own}"
    );
    let child = get("me=victim&do=read-child");
    assert!(
        child.contains("private of victim-child") && !child.contains("attacker"),
        "{child}"
    );
}

#[test]
fn a_facet_cannot_reach_another_tenants_sockets() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("write wrangler");
    std::fs::write(project.path().join("index.js"), INDEX).expect("write index");
    let server = DevServer::start(project.path(), 128);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let url = format!(
        "ws://127.0.0.1:{}/?me=ws-victim&own&do=socket",
        server.port()
    );
    let mut victim = runtime
        .block_on(celld::ws_client::connect(&url, Default::default()))
        .unwrap_or_else(|error| panic!("the victim's socket opens: {error}"));

    // An attacker in a loaded Worker of its own tries the victim's cell, then
    // socket ids it counts to.
    let stolen = server
        .request(
            "/?me=ws-attacker&own&do=steal-socket&victim=ws-victim",
            b"Connection: close\r\n",
        )
        .expect("celld still listens");
    assert!(
        !stolen.contains("token of"),
        "the attacker read the victim's socket attachment: {stolen}"
    );

    // The victim's client hears only its own echo.
    let heard = runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            victim
                .socket
                .write_frame(Frame::text(Payload::Borrowed(b"ping")))
                .await
                .expect("the ping is sent");
            let mut heard = Vec::new();
            loop {
                let frame = victim.socket.read_frame().await.expect("a frame");
                let text = String::from_utf8(frame.payload.to_vec()).expect("UTF-8");
                heard.push(text.clone());
                if text == "echo ping" {
                    return heard;
                }
            }
        })
        .await
        .expect("the echo arrives within 20 seconds")
    });
    assert_eq!(
        heard,
        ["echo ping"],
        "the attacker sent on the victim's socket"
    );
}

const STALE_WRANGLER: &str = r#"{
  "name": "stale-handles",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [
    { "name": "RUN", "class_name": "Run" },
    { "name": "PLAIN", "class_name": "Plain" }
  ] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Run", "Task", "Plain"] }]
}
"#;

const STALE_INDEX: &str = r#"import { DurableObject } from "cloudflare:workers";

// Module state outlives an object instance, as an application's cache does.
const stash = new Map();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const settled = (promise) => Promise.race([
  promise.then((value) => "ok " + value, (error) => "refused " + error.message),
  sleep(5000).then(() => "hung"),
]);

export class Task extends DurableObject {
  async advance() {
    const old = stash.get("task");
    stash.set("task", this.ctx.storage);
    if (old === undefined) {
      await this.ctx.storage.put("n", 1);
      return "first";
    }
    // The handle the aborted instance left behind, then the new one's own.
    const stale = await settled(old.transaction(async (tx) => { await tx.put("stale", 1); return 1; }));
    const again = await settled(old.transaction(async (tx) => { await tx.get("n"); return 2; }));
    const own = await settled(this.ctx.storage.transaction(async (tx) => { await tx.put("n", 2); return 3; }));
    return JSON.stringify({ stale, again, own, written: (await this.ctx.storage.get("stale")) ?? null });
  }
}

export class Run extends DurableObject {
  async fetch(request) {
    if (new URL(request.url).pathname === "/evict") {
      this.ctx.abort(new Error("evicted"));
    }
    return new Response(await this.ctx.facets.get("task", () => ({ class: this.ctx.exports.Task })).advance());
  }
}

export class Plain extends DurableObject {
  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/stash": stash.set("plain", this.ctx.storage); return new Response("stashed");
      case "/write": return new Response(await settled(stash.get("plain").put("k", this.ctx.id.name)));
      default: return new Response(String(await this.ctx.storage.get("k")));
    }
  }
}

export default {
  fetch(request, env) {
    const object = new URL(request.url).searchParams.get("object");
    return object === null ? env.RUN.getByName("run").fetch(request)
      : env.PLAIN.getByName(object).fetch(request);
  },
};
"#;

/// A storage handle belongs to the cell it was made for. One an aborted facet
/// run left in module state, or one another object stashed, is refused: it
/// must not act on the cell of the event that happens to run it, where its
/// transaction took that cell's input gate and never gave it back.
#[test]
fn a_storage_handle_of_another_cell_is_refused() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), STALE_WRANGLER).expect("write wrangler");
    std::fs::write(project.path().join("index.js"), STALE_INDEX).expect("write index");
    let server = DevServer::start(project.path(), 128);
    let get = |path: &str| {
        let response = server
            .request(path, b"Connection: close\r\n")
            .expect("celld still listens");
        response
            .split_once("\r\n\r\n")
            .map_or(response.clone(), |(_, body)| body.to_string())
    };
    let refused = "refused Cannot perform I/O on behalf of a different Durable Object";

    assert_eq!(get("/"), "first");
    // `ctx.abort()` ends the calling event, so the request gets no answer
    // of its own.
    get("/evict");
    let after = get("/");
    let after: serde_json::Value =
        serde_json::from_str(&after).unwrap_or_else(|_| panic!("{after}"));
    for field in ["stale", "again"] {
        let outcome = after[field].as_str().unwrap_or_default();
        assert!(outcome.starts_with(refused), "{field}: {after}");
    }
    assert_eq!(after["own"], "ok 3", "{after}");
    assert_eq!(after["written"], serde_json::Value::Null, "{after}");
    // The facet still serves: nothing holds its input gate.
    let next: serde_json::Value = serde_json::from_str(&get("/")).expect("JSON");
    assert_eq!(next["own"], "ok 3", "{next}");

    // B, writing through A's handle, writes to neither object.
    assert_eq!(get("/stash?object=a"), "stashed");
    let write = get("/write?object=b");
    assert!(write.starts_with(refused), "{write}");
    assert_eq!(get("/read?object=a"), "undefined");
    assert_eq!(get("/read?object=b"), "undefined");
}
