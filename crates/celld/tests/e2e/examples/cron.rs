//! `examples/cron`: a `* * * * *` trigger runs once per minute across the
//! fleet, with the minute it was scheduled for.

use std::time::Duration;

use crate::{eventually, now_ms, App};

e2e!("../../examples/cron");

fn scenario(app: &mut App) {
    let started = now_ms();
    for node in 0..app.nodes() {
        let reply = app.get(node, "/");
        assert_eq!(
            (reply.status, reply.text()),
            (200, "The cron runs once a minute.\n".to_string())
        );
    }

    let ticks = || -> Vec<u64> {
        app.console()
            .iter()
            .filter_map(|line| line.strip_prefix("cron ")?.parse().ok())
            .collect()
    };
    let first = eventually("a cron tick", Duration::from_secs(150), || {
        ticks().first().copied()
    });
    assert_eq!(first % 60_000, 0, "a whole minute: {first}");
    assert!(
        first + 60_000 > started && first <= now_ms(),
        "the tick is the last minute before it ran: {first}"
    );
    // Another node does not run the same minute: every node's timer fires
    // at the start of the minute, so a second run would show up in these
    // seconds.
    std::thread::sleep(Duration::from_secs(5));
    let ticks = ticks();
    assert_eq!(
        ticks.iter().filter(|&&tick| tick == first).count(),
        1,
        "{ticks:?}"
    );
}
