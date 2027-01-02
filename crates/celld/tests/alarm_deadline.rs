// The test starts the built binary on a generated Worker.
#![allow(clippy::disallowed_methods)]

//! `storage.setAlarm()` refuses a deadline it cannot keep, with workerd's
//! TypeErrors (meln1k/cellDST#174). It used to store one: a negative deadline
//! stayed armed and never fired, `NaN` armed the epoch, and `Infinity`
//! saturated to the largest `i64`. A refused call leaves the alarm that was
//! armed before it. A deadline in the past still fires at once, and one past
//! workerd's year 2262 limit that a `Date` can hold is still kept.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test alarm_deadline
//! ```
//!
//! The ignored tests deploy through S3 and start two production nodes, in
//! bucket and in fleet durability. Supply a VersityGW v1.11.0 binary
//! (https://github.com/versity/versitygw/releases), and point
//! `CELLD_ALARM_TEST_BINARY` at another build to run them on that one:
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test alarm_deadline -- --ignored
//! ```

use std::time::{Duration, Instant};
mod servers;

const WORKER: &str = r#"
import { DurableObject } from "cloudflare:workers";

// The year 10000 alarm a refused call must leave armed.
const FAR = 253402300800000;

// What each case passes to `setAlarm()`.
const ARGS = {
  "minus-one": () => -1,
  "minus-5000": () => -5000,
  "zero": () => 0,
  "half": () => 0.5,
  "epoch-date": () => new Date(0),
  "nan": () => NaN,
  "infinity": () => Infinity,
  "minus-infinity": () => -Infinity,
  "invalid-date": () => new Date(NaN),
  "past-largest-date": () => 8640000000000001,
  "string": () => String(Date.now() + 1000),
  "undefined": () => undefined,
  "null": () => null,
  "fake-date": () => Object.create(Date.prototype),
  "past": () => 1000.5,
  "soon": () => new Date(Date.now() + 1000),
  "year-10000": () => FAR,
  "largest-date": () => 8640000000000000,
};

export class Clock extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const storage = this.ctx.storage;
    if (url.pathname === "/set") {
      if (url.searchParams.has("over-far")) await storage.setAlarm(FAR);
      // `stale` calls through a transaction that has ended: the deadline is
      // refused before the transaction is checked, as workerd orders them.
      let target = storage;
      if (url.searchParams.has("stale")) await storage.transaction(async (t) => { target = t; });
      let threw = null;
      try {
        await target.setAlarm(ARGS[url.searchParams.get("arg")]());
      } catch (error) {
        threw = `${error.name}: ${error.message}`;
      }
      return Response.json({ threw, armed: await storage.getAlarm() });
    }
    return Response.json({
      fired: (await storage.get("fired")) ?? null,
      armed: await storage.getAlarm(),
    });
  }

  async alarm() {
    await this.ctx.storage.put("fired", true);
  }
}

export default {
  fetch(request, env) {
    const name = new URL(request.url).searchParams.get("arg");
    return env.CLOCK.get(env.CLOCK.idFromName(name)).fetch(request);
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "alarm-deadline",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [{ "name": "CLOCK", "class_name": "Clock" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Clock"] }]
}"#;

const FAR: i64 = 253_402_300_800_000;
const AT_OR_BEFORE_EPOCH: &str = "TypeError: setAlarm() cannot be called with an alarm time <= 0";
const PAST_LARGEST_DATE: &str = "TypeError: This API doesn't support dates after 275760.";
const NOT_A_DATE: &str = "TypeError: The value cannot be converted because it is not a valid Date.";
const NOT_DATE_TYPE: &str = "TypeError: Failed to execute 'setAlarm' on 'DurableObjectStorage': \
                             parameter 1 is not of type 'date'.";

/// How a call to `setAlarm()` must end.
enum Outcome {
    /// It throws this, and the year 10000 alarm armed before it stays.
    Refused(&'static str),
    /// It arms this deadline, which fires within the test.
    Fires(Option<i64>),
    /// It arms this deadline, which does not come due.
    Kept(i64),
}

const CASES: [(&str, Outcome); 18] = [
    ("minus-one", Outcome::Refused(AT_OR_BEFORE_EPOCH)),
    ("minus-5000", Outcome::Refused(AT_OR_BEFORE_EPOCH)),
    ("zero", Outcome::Refused(AT_OR_BEFORE_EPOCH)),
    ("half", Outcome::Refused(AT_OR_BEFORE_EPOCH)),
    ("epoch-date", Outcome::Refused(AT_OR_BEFORE_EPOCH)),
    ("nan", Outcome::Refused(NOT_A_DATE)),
    ("infinity", Outcome::Refused(NOT_A_DATE)),
    ("minus-infinity", Outcome::Refused(NOT_A_DATE)),
    ("invalid-date", Outcome::Refused(NOT_A_DATE)),
    ("past-largest-date", Outcome::Refused(PAST_LARGEST_DATE)),
    ("string", Outcome::Refused(NOT_DATE_TYPE)),
    ("undefined", Outcome::Refused(NOT_DATE_TYPE)),
    ("null", Outcome::Refused(NOT_DATE_TYPE)),
    ("fake-date", Outcome::Refused(NOT_DATE_TYPE)),
    ("past", Outcome::Fires(Some(1000))),
    ("soon", Outcome::Fires(None)),
    ("year-10000", Outcome::Kept(FAR)),
    ("largest-date", Outcome::Kept(8_640_000_000_000_000)),
];

/// How long an alarm due now may take to fire.
const FIRES_WITHIN: Duration = Duration::from_secs(30);

fn json(port: u16, path: &str) -> serde_json::Value {
    let (status, body) = servers::get(port, path).unwrap_or_else(|| panic!("{path} answers"));
    assert_eq!(status, 200, "{path}: {body}");
    serde_json::from_str(&body).unwrap_or_else(|_| panic!("{path} answers JSON: {body}"))
}

/// Run every case, each on its own object, alternating between `ports`.
/// Returns what went wrong.
fn check(ports: &[u16]) -> Vec<String> {
    let mut failures = Vec::new();
    let mut firing = Vec::new();
    for (index, (arg, outcome)) in CASES.iter().enumerate() {
        let port = ports[index % ports.len()];
        let over_far = matches!(outcome, Outcome::Refused(_));
        let mut path = format!("/set?arg={arg}{}", if over_far { "&over-far" } else { "" });
        // One refused case goes through an ended transaction.
        if *arg == "minus-5000" {
            path.push_str("&stale");
        }
        let answer = json(port, &path);
        let (threw, armed) = (answer["threw"].as_str(), answer["armed"].as_i64());
        match *outcome {
            Outcome::Refused(error) => {
                if threw != Some(error) || armed != Some(FAR) {
                    failures.push(format!(
                        "{arg}: expected {error:?} with the year 10000 alarm still armed, \
                         got {answer}"
                    ));
                }
            }
            Outcome::Fires(at) => {
                if threw.is_some() || armed.is_none() || at.is_some_and(|at| armed != Some(at)) {
                    failures.push(format!("{arg}: expected an armed alarm, got {answer}"));
                }
                firing.push((arg, port));
            }
            Outcome::Kept(at) => {
                if threw.is_some() || armed != Some(at) {
                    failures.push(format!("{arg}: expected {at} armed, got {answer}"));
                }
            }
        }
    }
    let deadline = Instant::now() + FIRES_WITHIN;
    for (arg, port) in firing {
        let path = format!("/fired?arg={arg}");
        let state = loop {
            let state = json(port, &path);
            if state["fired"] == true || Instant::now() >= deadline {
                break state;
            }
            std::thread::sleep(Duration::from_millis(200));
        };
        if state["fired"] != true || !state["armed"].is_null() {
            failures.push(format!(
                "{arg}: expected alarm() to run within {FIRES_WITHIN:?}, got {state}"
            ));
        }
    }
    failures
}

fn assert_none(failures: Vec<String>) {
    assert!(
        failures.is_empty(),
        "setAlarm() did not treat its deadline as workerd does:\n{}",
        failures.join("\n")
    );
}

#[test]
fn set_alarm_refuses_deadlines_it_cannot_keep() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (_server, port) = servers::dev(project.path(), &[]);
    assert_none(check(&[port]));
}

fn on_s3(durability: &str) {
    let binary = std::env::var_os("CELLD_ALARM_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let bucket = servers::Bucket::deploy("alarm-deadline", binary, WRANGLER, WORKER);
    let running = ["alarm-a", "alarm-b"].map(|name| bucket.node(name, durability));
    let ports = running.each_ref().map(|(_, port)| *port);
    eprintln!("production nodes on {ports:?}, durability={durability}");
    assert_none(check(&ports));
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn set_alarm_refuses_deadlines_it_cannot_keep_on_bucket() {
    on_s3("bucket");
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn set_alarm_refuses_deadlines_it_cannot_keep_on_fleet() {
    on_s3("fleet");
}
