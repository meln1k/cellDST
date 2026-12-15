//! `examples/alarm`: an alarm fires once, no earlier than its time, and an
//! armed alarm still fires once after a crash.

use std::time::Duration;

use crate::{eventually, now_ms, App};
use serde_json::{json, Value};

e2e!("../../examples/alarm");

fn arm(app: &App, node: usize) -> u64 {
    let before = now_ms();
    let reply = app.get(node, "/arm");
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(reply.json()["armed"], true);
    let at = reply.json()["at"].as_u64().expect("the alarm time");
    assert!(
        (before + 2000..=now_ms() + 2000).contains(&at),
        "the alarm is two seconds after the request: {at}"
    );
    at
}

/// Wait until the alarm has fired `fires` times, never before `at`.
fn fired(app: &App, fires: u64, at: u64) {
    eventually(&format!("fire {fires}"), Duration::from_secs(90), || {
        let state = app.json(1, "/");
        if state["fires"] != fires {
            assert_eq!(state["fires"], fires - 1, "{state}");
            return None;
        }
        assert!(now_ms() >= at, "the alarm fired before {at}");
        assert_eq!(state["pendingAlarm"], Value::Null, "{state}");
        Some(())
    });
}

fn scenario(app: &mut App) {
    assert_eq!(
        app.json(0, "/"),
        json!({ "fires": 0, "pendingAlarm": null })
    );

    let at = arm(app, 0);
    // The alarm is two seconds away, far longer than this read takes.
    assert_eq!(app.json(1, "/"), json!({ "fires": 0, "pendingAlarm": at }));
    fired(app, 1, at);

    // The node holding the alarm can die before it fires.
    let at = arm(app, 1);
    app.crash();
    fired(app, 2, at);
    // It fires once, not once per node: a second firing would follow the
    // first within these seconds.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        app.json(0, "/"),
        json!({ "fires": 2, "pendingAlarm": null })
    );
}
