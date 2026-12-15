//! Alarms and Cron Triggers beyond `examples/alarm` and `examples/cron`:
//! an alarm set with a `Date` whose first run throws is retried with its
//! `retryCount`, even after its node crashes between the two runs, and a
//! cron handler reads `controller.cron` and finishes its work in
//! `ctx.waitUntil`.

use std::time::Duration;

use crate::{eventually, now_ms, App};
use serde_json::json;

e2e!("tests/fixtures/features/scheduling");

fn scenario(app: &mut App) {
    let started = now_ms();
    assert_eq!(app.json(0, "/arm"), json!(true));
    eventually("the failed alarm", Duration::from_secs(30), || {
        (!app.json(1, "/runs").as_array().unwrap().is_empty()).then_some(())
    });
    // celld retries a failed alarm 4 s later, long after the crash, and
    // the node that takes the object over runs the retry.
    let clock = app.json(0, "/id");
    app.crash_owner(&format!("Clock:{}", clock.as_str().unwrap()));
    let runs = eventually("the retried alarm", Duration::from_secs(90), || {
        let runs = app.json(1, "/runs");
        (runs.as_array().unwrap().len() >= 2).then_some(runs)
    });
    assert_eq!(
        runs,
        json!([
            { "retryCount": 0, "isRetry": false },
            { "retryCount": 1, "isRetry": true },
        ])
    );
    // A run that succeeds is the last: another retry would come within the
    // same few seconds of backoff.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(app.json(0, "/runs").as_array().unwrap().len(), 2);

    let tick = eventually("a cron tick", Duration::from_secs(150), || {
        Some(app.json(1, "/cron")).filter(|tick| !tick.is_null())
    });
    assert_eq!(tick["cron"], "* * * * *");
    let scheduled = tick["scheduledTime"].as_u64().unwrap();
    assert_eq!(scheduled % 60_000, 0, "{tick}");
    assert!(scheduled + 60_000 > started, "{tick}");
}
