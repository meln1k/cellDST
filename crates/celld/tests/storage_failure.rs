// The test starts the built binary on a generated Worker and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A cell whose database fails an I/O call is reset before the activity
//! that saw the failure ends: the turn reports `StorageFailed` to the core
//! before the request's `ActivityFinished`, and an alarm's turn reports it
//! before the alarm's `AlarmFinished`. The core then discards the database
//! and restores the cell from what replication holds, and it serves again.
//!
//! The disk fault is real to celld: a preloaded library fails every write
//! to the cell's WAL with `EIO` while a trigger file exists. It is built
//! with the C compiler in `CC`, or `cc`. `celld dev` bundles with esbuild,
//! found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test storage_failure
//! ```

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS t (v TEXT)");
  }
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/alarm") {
      await this.ctx.storage.setAlarm(Date.now() + 1000);
      return new Response("armed");
    }
    this.ctx.storage.sql.exec("INSERT INTO t VALUES (?)", path);
    return new Response("ok");
  }
  async alarm() {
    this.ctx.storage.sql.exec("INSERT INTO t VALUES ('alarm')");
  }
}

export default {
  fetch(request, env) {
    return env.CELL.get(env.CELL.idFromName("one")).fetch(request);
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "storage-failure",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "CELL", "class_name": "Cell" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Cell"] }]
}"#;

/// Fails `write`, `pwrite` and `pwrite64` with `EIO` on any file whose path
/// contains `FAULT_MATCH` while the file `FAULT_TRIGGER` exists.
const SHIM: &str = r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>

static int faulted(int fd) {
    const char *trigger = getenv("FAULT_TRIGGER"), *match = getenv("FAULT_MATCH");
    if (!trigger || !match || access(trigger, F_OK) != 0) return 0;
    char link[64], path[4096];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1);
    if (n <= 0) return 0;
    path[n] = 0;
    return strstr(path, match) != NULL;
}

#define WRAP(name, sig, args)                              \
    ssize_t name sig {                                     \
        static ssize_t (*real) sig;                        \
        if (!real) real = dlsym(RTLD_NEXT, #name);         \
        if (faulted(fd)) { errno = EIO; return -1; }       \
        return real args;                                  \
    }

WRAP(write, (int fd, const void *b, size_t c), (fd, b, c))
WRAP(pwrite, (int fd, const void *b, size_t c, off_t o), (fd, b, c, o))
WRAP(pwrite64, (int fd, const void *b, size_t c, off_t o), (fd, b, c, o))
"#;

/// Build the fault library in `directory`.
fn shim(directory: &Path) -> PathBuf {
    let (source, library) = (directory.join("shim.c"), directory.join("shim.so"));
    std::fs::write(&source, SHIM).unwrap();
    let compiler = std::env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let built = std::process::Command::new(compiler)
        .args(["-shared", "-fPIC", "-o"])
        .arg(&library)
        .arg(&source)
        .arg("-ldl")
        .status()
        .expect("a C compiler");
    assert!(built.success(), "the fault library builds");
    library
}

/// The events the core applied so far, in order.
fn events(server: &servers::Server) -> Vec<String> {
    (server.logs().lines())
        .filter_map(|line| line.split("core_event event=\"").nth(1))
        .filter_map(|rest| rest.split('"').next())
        .map(str::to_string)
        .collect()
}

/// Wait until the core has applied `count` events named `name`.
fn wait_for(server: &servers::Server, name: &str, count: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let events = events(server);
        if events.iter().filter(|event| *event == name).count() >= count {
            return events;
        }
        assert!(Instant::now() < deadline, "no {name} #{count}: {events:?}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn position(events: &[String], name: &str, nth: usize) -> usize {
    (events.iter().enumerate())
        .filter(|(_, event)| *event == name)
        .nth(nth)
        .map(|(i, _)| i)
        .unwrap_or_else(|| panic!("no {name} #{}: {events:?}", nth + 1))
}

#[test]
fn a_failed_write_reaches_the_core_before_its_activity_ends() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let library = shim(scratch.path());
    let trigger = scratch.path().join("fault");
    let (server, port) = servers::dev(
        project.path(),
        &[
            ("LD_PRELOAD", library.to_str().unwrap()),
            ("FAULT_TRIGGER", trigger.to_str().unwrap()),
            ("FAULT_MATCH", "/db.sqlite-wal"),
            ("RUST_LOG", "info,celld::core_audit=info"),
        ],
    );
    let get = |path: &str| servers::get(port, path).expect("celld still listens");
    assert_eq!(get("/a"), (200, "ok".to_string()));

    // A request's write fails: the core hears of it before the request ends.
    std::fs::write(&trigger, "").unwrap();
    let (status, body) = get("/b");
    std::fs::remove_file(&trigger).unwrap();
    assert_ne!(status, 200, "a write on a failing disk answered {body}");
    let events = wait_for(&server, "StorageFailed", 1);
    let failed = position(&events, "StorageFailed", 0);
    let request = (events[..failed].iter())
        .rposition(|event| event == "RequestAt")
        .expect("the failing request");
    assert!(
        !events[request..failed].contains(&"ActivityFinished".to_string()),
        "the request ended before its failure reached the core: {events:?}"
    );
    // The reset cell restores and serves.
    assert_eq!(get("/c"), (200, "ok".to_string()));

    // An alarm's write fails: the core hears of it before the alarm ends.
    assert_eq!(get("/alarm"), (200, "armed".to_string()));
    std::fs::write(&trigger, "").unwrap();
    let events = wait_for(&server, "StorageFailed", 2);
    std::fs::remove_file(&trigger).unwrap();
    let failed = position(&events, "StorageFailed", 1);
    let events = wait_for(&server, "AlarmFinished", 1);
    assert!(
        failed < position(&events, "AlarmFinished", 0),
        "the alarm ended before its failure reached the core: {events:?}"
    );
    assert_eq!(get("/d"), (200, "ok".to_string()));
}
