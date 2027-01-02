// The test starts the built binary on a generated Worker and talks to it
// over HTTP, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! Many cells writing at once get their writes confirmed, and together
//! faster than one fsync per write allows (denoland/celld#310).
//!
//! Every fsync of the node waits `FSYNC_DELAY_US`, as on a laptop or network
//! disk: a preloaded library adds the delay, built with the C compiler in
//! `CC`, or `cc`. A hundred cells each send writes one after another, and every
//! write's response waits for the output gate. A node that confirmed one
//! write per commit could not pass twice that commit rate. `celld dev`'s
//! store did worse: its connections raced for SQLite's write lock, a loser
//! slept in the busy handler instead of queueing, throughput fell below one
//! commit per write, and the slowest writes failed `DurabilityUnproven`.
//! Production nodes keep replicas on S3, not in that store; their tests hold
//! both durabilities to the same bar.
//!
//! The `celld dev` test needs esbuild, found on `PATH` or in
//! `CELLD_ESBUILD`. The production tests run two nodes on a local S3 server
//! and need `VERSITYGW` (`servers`), so plain `cargo test` skips them:
//!
//! ```sh
//! cargo test -p celld --test output_gate_throughput
//! VERSITYGW=/path/to/versitygw \
//!   cargo test -p celld --test output_gate_throughput -- --ignored
//! ```

use std::path::PathBuf;
use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS t (i INTEGER PRIMARY KEY, v TEXT)");
  }
  async fetch() {
    this.ctx.storage.sql.exec("INSERT INTO t (v) VALUES (?)", "x".repeat(100));
    return new Response("ok");
  }
}

export default {
  async fetch(request, env) {
    const cell = new URL(request.url).searchParams.get("cell");
    try {
      return await env.CELL.get(env.CELL.idFromName(cell)).fetch(request);
    } catch (error) {
      return new Response(String(error), { status: 500 });
    }
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "output-gate-throughput",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "CELL", "class_name": "Cell" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Cell"] }]
}"#;

/// Delays `fsync` and `fdatasync` by `FSYNC_DELAY_US` microseconds.
const SHIM: &str = r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdlib.h>
#include <unistd.h>

static void delay(void) {
    const char *us = getenv("FSYNC_DELAY_US");
    if (us) usleep(atoi(us));
}

int fsync(int fd) {
    static int (*real)(int);
    if (!real) real = dlsym(RTLD_NEXT, "fsync");
    delay();
    return real(fd);
}

int fdatasync(int fd) {
    static int (*real)(int);
    if (!real) real = dlsym(RTLD_NEXT, "fdatasync");
    delay();
    return real(fd);
}
"#;

/// Every fsync's delay, in microseconds.
const FSYNC_DELAY_US: u32 = 40_000;
const CELLS: usize = 100;
const WRITES_PER_CELL: usize = 10;

/// Write from every cell at once through the node on `port`, and check that
/// every write is confirmed, faster together than one commit per write.
fn confirms_concurrent_cells(port: u16) {
    let client = reqwest::Client::new();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // One write per cell first, so the rate leaves out activation.
    let warm = runtime.block_on(write_all(&client, port, 1));
    assert!(warm.is_empty(), "every first write is confirmed: {warm:?}");
    let started = Instant::now();
    let failures = runtime.block_on(write_all(&client, port, WRITES_PER_CELL));
    let elapsed = started.elapsed();
    assert!(
        failures.is_empty(),
        "every write is confirmed: {failures:?}"
    );
    let writes = (CELLS * WRITES_PER_CELL) as f64;
    let rate = writes / elapsed.as_secs_f64();
    let one_commit_per_write = 1e6 / f64::from(FSYNC_DELAY_US);
    eprintln!("{writes} writes from {CELLS} cells in {elapsed:?}: {rate:.0} writes/s");
    assert!(
        rate >= 2.0 * one_commit_per_write,
        "{rate:.0} writes/s; one commit per write allows {one_commit_per_write:.0}"
    );
}

/// `writes` sequential writes from each cell, all cells at once; the
/// failed responses.
async fn write_all(client: &reqwest::Client, port: u16, writes: usize) -> Vec<(u16, String)> {
    let cells = (0..CELLS).map(|cell| async move {
        let mut failures = Vec::new();
        for _ in 0..writes {
            let response = client
                .get(format!("http://127.0.0.1:{port}/?cell=c{cell}"))
                .timeout(Duration::from_secs(90))
                .send()
                .await
                .expect("the node answers");
            let status = response.status().as_u16();
            let body = response.text().await.expect("the response body");
            if status != 200 {
                failures.push((status, body));
            }
        }
        failures
    });
    futures_util::future::join_all(cells)
        .await
        .into_iter()
        .flatten()
        .collect()
}

#[test]
fn dev_confirms_concurrent_cells() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let (library, delay) = (
        servers::preload(scratch.path(), SHIM),
        FSYNC_DELAY_US.to_string(),
    );
    let env = [
        ("LD_PRELOAD", library.to_str().unwrap()),
        ("FSYNC_DELAY_US", delay.as_str()),
    ];
    let (_server, port) = servers::dev(project.path(), &env);
    confirms_concurrent_cells(port);
}

/// Two production nodes in `durability` on a local S3 server, each fsync
/// slowed; the writes go through the first.
fn production_confirms_concurrent_cells(name: &str, durability: &str) {
    let bucket = servers::Bucket::deploy(
        name,
        PathBuf::from(env!("CARGO_BIN_EXE_celld")),
        WRANGLER,
        WORKER,
    );
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let (library, delay) = (
        servers::preload(scratch.path(), SHIM),
        FSYNC_DELAY_US.to_string(),
    );
    let env = [
        ("LD_PRELOAD", library.to_str().unwrap()),
        ("FSYNC_DELAY_US", delay.as_str()),
    ];
    let (_first, port) = bucket.node_with("first", durability, &env);
    let (_second, _) = bucket.node_with("second", durability, &env);
    confirms_concurrent_cells(port);
}

#[test]
#[ignore = "needs VersityGW"]
fn bucket_nodes_confirm_concurrent_cells() {
    production_confirms_concurrent_cells("gate-bucket", "bucket");
}

#[test]
#[ignore = "needs VersityGW"]
fn fleet_nodes_confirm_concurrent_cells() {
    production_confirms_concurrent_cells("gate-fleet", "fleet");
}
