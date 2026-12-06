// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! Transactions one event starts while others are still open run one after
//! another and commit (denoland/celld#325). They used to deadlock until the
//! 30 s `blockConcurrencyWhile()` limit reset the object: a transaction that
//! took the gate while the one ahead of it was being woken held the gate
//! while it waited for that one, which waited for the gate.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test transaction_overlap
//! ```
//!
//! The ignored test deploys through S3 and starts two production servers.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases):
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test transaction_overlap \
//!   overlapping_transactions_on_s3 -- --ignored --nocapture
//! ```
//!
//! Repeat with `CELLD_TRANSACTION_TEST_DURABILITY=fleet` for peer-backed writes.
//! `CELLD_TRANSACTION_TEST_BINARY` can select an unfixed binary for a red control.

use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;
mod servers;
use servers::get as request;

const WRANGLER: &str = r#"{
  "name": "transaction-overlap",
  "main": "index.js",
  "compatibility_date": "2026-08-30",
  "durable_objects": { "bindings": [
    { "name": "CELL", "class_name": "Cell" },
    { "name": "INIT", "class_name": "InitCell" }
  ] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Cell", "InitCell"] }]
}
"#;

// The issue's call patterns, shared-key isolation and enclosing-block
// readiness. Each mode runs on its own object.
const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Cell extends DurableObject {
  tx(label, log) {
    return this.ctx.storage
      .transaction(async (t) => {
        await t.get(label);
        await t.put(label, 1);
      })
      .then(() => log.push(`${label} ok`), (e) => log.push(`${label} rejected: ${e.message}`));
  }

  async fetch(request) {
    const mode = new URL(request.url).searchParams.get("mode");
    const log = [];
    if (new URL(request.url).searchParams.has("read")) {
      // Inspect the same object through another production node, without writes.
    } else if (mode === "sequential") {
      await this.tx("a", log);
      await this.tx("b", log);
    } else if (mode === "overlap-pair") {
      await Promise.all([this.tx("a", log), this.tx("b", log)]);
    } else if (mode === "overlap-then-third") {
      const a = this.tx("a", log);
      const b = this.tx("b", log);
      await a;
      const c = this.tx("c", log);
      await Promise.all([b, c]);
    } else if (mode === "background-settle") {
      const job = (async () => {
        await this.tx("stage", log);
        await this.tx("settle", log);
      })();
      this.ctx.waitUntil(job);
      await this.tx("claim-next", log);
      await this.tx("rearm", log);
      await job;
    } else if (mode === "shared-counter" || mode === "sibling-rollback") {
      await this.ctx.blockConcurrencyWhile(async () => {
        const increment = (label) => this.ctx.storage.transaction(async (t) => {
          const n = (await t.get("n")) ?? 0;
          log.push(`${label} read ${n}`);
          await t.put("n", n + 1);
          await t.put(label, 1);
          if (mode === "sibling-rollback" && label === "b") throw new Error("rollback b");
        }).then(() => log.push(`${label} ok`), () => log.push(`${label} rolled back`));
        const a = increment("a");
        const b = increment("b");
        await a;
        const c = increment("c");
        await Promise.all([b, c]);
      });
    } else if (mode === "outer-drain") {
      await this.ctx.blockConcurrencyWhile(() => {
        this.tx("a", log);
        this.ctx.storage.transaction(async (t) => {
          await new Promise((resolve) => setTimeout(resolve, 100));
          await t.put("b", 1);
        });
      });
    } else if (mode === "after-callback") {
      const later = async () => {
        let resume, child;
        const ready = new Promise((resolve) => { resume = resolve; });
        await this.ctx.storage.transaction(async (t) => {
          await t.put("n", ((await t.get("n")) ?? 0) + 1);
          child = ready.then(() => this.ctx.storage.transaction(async (inner) => {
            await inner.put("n", (await inner.get("n")) + 2);
          }));
          this.ctx.waitUntil(child);
        });
        resume();
        await child;
      };
      await later();
      await this.ctx.storage.transaction(later);
    } else if (mode === "nested") {
      await this.ctx.storage.transaction(async (t) => {
        await t.put("n", 1);
        await Promise.resolve();
        await this.ctx.storage.transaction(async (inner) => {
          await inner.put("n", (await inner.get("n")) + 2);
        });
        try {
          await this.ctx.storage.transaction(async (inner) => {
            await inner.put("n", 99);
            throw new Error("inner rollback");
          });
        } catch {}
        this.ctx.storage.transactionSync(() => {
          this.ctx.storage.kv.put("n", this.ctx.storage.kv.get("n") + 8);
        });
        this.ctx.storage.transaction(async (inner) => {
          await new Promise((resolve) => setTimeout(resolve, 20));
          await inner.put("n", (await inner.get("n")) + 4);
        });
      });
    }
    const keys = [...(await this.ctx.storage.list()).keys()];
    const n = await this.ctx.storage.get("n");
    return new Response(`${log.sort().join(",")} keys=${keys.join(",")}${n === undefined ? "" : ` n=${n}`}`);
  }
}

export class InitCell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ready = false;
    ctx.blockConcurrencyWhile(() => {
      ctx.storage.transaction(async (t) => { await t.put("init-a", 1); });
      ctx.storage.transaction(async (t) => {
        await new Promise((resolve) => setTimeout(resolve, 100));
        await t.put("init-b", 1);
      });
    }).then(() => { this.ready = true; });
  }
  async fetch() {
    const keys = [...(await this.ctx.storage.list()).keys()];
    return new Response(` keys=${keys.join(",")} ready=${Number(this.ready)}`);
  }
}

export default {
  fetch(request, env) {
    const mode = new URL(request.url).searchParams.get("mode") ?? "probe";
    if (mode === "constructor") return env.INIT.get(env.INIT.idFromName(mode)).fetch(request);
    return env.CELL.get(env.CELL.idFromName(mode)).fetch(request);
  },
};
"#;

#[test]
fn overlapping_transactions_in_one_event_all_commit() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("wrangler.jsonc");
    std::fs::write(project.path().join("index.js"), WORKER).expect("index.js");
    let (_server, port) = servers::dev(project.path(), &[]);
    check_modes(&[port]);
}

fn check_modes(ports: &[u16]) {
    let mut failures = Vec::new();
    for (index, (mode, expected)) in [
        ("sequential", "a ok,b ok keys=a,b"),
        ("overlap-pair", "a ok,b ok keys=a,b"),
        ("overlap-then-third", "a ok,b ok,c ok keys=a,b,c"),
        (
            "background-settle",
            "claim-next ok,rearm ok,settle ok,stage ok keys=claim-next,rearm,settle,stage",
        ),
        (
            "shared-counter",
            "a ok,a read 0,b ok,b read 1,c ok,c read 2 keys=a,b,c,n n=3",
        ),
        (
            "sibling-rollback",
            "a ok,a read 0,b read 1,b rolled back,c ok,c read 1 keys=a,c,n n=2",
        ),
        ("outer-drain", "a ok keys=a,b"),
        ("after-callback", " keys=n n=6"),
        ("nested", " keys=n n=15"),
        ("constructor", " keys=init-a,init-b ready=1"),
    ]
    .into_iter()
    .enumerate()
    {
        let port = ports[index % ports.len()];
        let started = Instant::now();
        let response = request(port, &format!("/?mode={mode}")).expect("celld still listens");
        let elapsed = started.elapsed();
        eprintln!("{mode} answered after {elapsed:?}: {response:?}");
        // A deadlock ends only at the 30 s limit; a few seconds allow for a
        // slow debug build.
        if response.0 != 200 || response.1 != expected || elapsed >= Duration::from_secs(10) {
            failures.push(mode);
            continue;
        }
        let other = ports[(index + 1) % ports.len()];
        let read = request(other, &format!("/?mode={mode}&read=1")).expect("peer still listens");
        let keys = expected.split_once(" keys=").unwrap().1;
        assert!(
            read.0 == 200 && read.1 == format!(" keys={keys}"),
            "{mode} read through port {other}: {read:?}"
        );
    }
    assert!(failures.is_empty(), "failed modes: {failures:?}");
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn overlapping_transactions_on_s3() {
    let binary = std::env::var_os("CELLD_TRANSACTION_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_celld")));
    let durability =
        std::env::var("CELLD_TRANSACTION_TEST_DURABILITY").unwrap_or_else(|_| "bucket".to_string());
    assert!(matches!(durability.as_str(), "bucket" | "fleet"));
    let bucket = servers::Bucket::deploy("transaction-overlap", binary, WRANGLER, WORKER);
    let (_a, a) = bucket.node("transaction-test-a", &durability, &[]);
    let (_b, b) = bucket.node("transaction-test-b", &durability, &[]);
    eprintln!("two production nodes, durability={durability}");
    check_modes(&[a, b]);
}
