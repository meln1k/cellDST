//! Cron Triggers on the calendar, on two production nodes whose clock
//! libfaketime sets to a chosen minute. `0 0 L-2W * *` in August 2026,
//! whose 29th is a Saturday, fires on Friday the 28th and not again on
//! Monday the 31st (meln1k/cellDST#148, denoland/celld#323). `0 0 29W * *`
//! does not fire in February 2025, which has no 29th though its 28th is a
//! Friday (meln1k/cellDST#177).
//!
//! The nodes run twice: up to the Friday fire, then again from the Sunday
//! night before the Monday, until the `0 0 31 8 *` control fires. It shares
//! its minute with the Monday `L-2W` would wrongly take, so a node that
//! armed that minute judged `L-2W` at it. February 2025 runs once more, in
//! a bucket of its own, until the `0 0 28 2 *` control fires at the minute
//! `29W` would wrongly take. In the first bucket its nodes would go back in
//! time, and a node that wakes after downtime runs one missed occurrence.
//!
//! Their requests reach the S3 server through `resign::Proxy`, because VersityGW
//! refuses a request signed months from its own clock. It still stamps
//! objects with the real time, which must come after the nodes' clock, so
//! every node record reads as recent; the runs in one bucket use the same
//! two node names, so no stale record is left to mislead them.
//!
//! libfaketime is found in `LIBFAKETIME`, which the Nix dev shell sets.

use std::time::Duration;

use crate::servers::{Bucket, Server};
use crate::{copy_project, eventually, now_ms, resign};

/// 2026-08-28T00:00Z, a Friday, the weekday nearest Saturday the 29th.
const FRIDAY: u64 = 1_787_875_200_000;
/// 2026-08-31T00:00Z, the Monday after it.
const MONDAY: u64 = FRIDAY + 3 * 86_400_000;
/// 2025-02-28T00:00Z, a Friday and the last day of February.
const FEBRUARY_28: u64 = 1_740_700_800_000;
/// How far before a fire the nodes' clock starts: enough for both to
/// become ready first, one after the other.
const LEAD_MS: u64 = 60_000;

#[test]
#[ignore = "requires VERSITYGW and libfaketime; starts a local S3 server and two production celld nodes"]
fn bucket() {
    scenario("bucket");
}

#[test]
#[ignore = "requires VERSITYGW and libfaketime; starts a local S3 server and two production celld nodes"]
fn fleet() {
    scenario("fleet");
}

fn scenario(durability: &str) {
    let (bucket, _proxy) = deployed("e2e-cron-calendar");
    let friday = run(&bucket, durability, FRIDAY - LEAD_MS, |ticks| {
        ticks.contains(&(FRIDAY, "0 0 L-2W * *".to_string()))
    });
    let monday = run(&bucket, durability, MONDAY - LEAD_MS, |ticks| {
        ticks.contains(&(MONDAY, "0 0 31 8 *".to_string()))
    });
    let last_offset_weekday: Vec<u64> = friday
        .iter()
        .chain(&monday)
        .filter(|(_, cron)| cron == "0 0 L-2W * *")
        .map(|(at, _)| *at)
        .collect();
    assert_eq!(
        last_offset_weekday,
        [FRIDAY],
        "L-2W fires once in August 2026, on Friday the 28th: {friday:?} {monday:?}"
    );

    let (bucket, _proxy) = deployed("e2e-cron-calendar-29w");
    let february = run(&bucket, durability, FEBRUARY_28 - LEAD_MS, |ticks| {
        ticks.contains(&(FEBRUARY_28, "0 0 28 2 *".to_string()))
    });
    assert!(
        !february.contains(&(FEBRUARY_28, "0 0 29W * *".to_string())),
        "29W does not fire in February 2025, which has no 29th: {february:?}"
    );
}

/// A bucket named `name` that the fixture is deployed to, reached through
/// the proxy that re-signs the nodes' requests.
fn deployed(name: &str) -> (Bucket, resign::Proxy) {
    let mut bucket = Bucket::start(name, env!("CARGO_BIN_EXE_celld").into());
    let proxy = resign::Proxy::start(&bucket);
    bucket.set_var("S3_ENDPOINT", proxy.endpoint.clone());
    let project = copy_project("tests/fixtures/features/cron-calendar");
    bucket.deploy_project(project.path());
    (bucket, proxy)
}

/// Start two nodes whose clock reads `at` and keep them until the cron
/// runs they logged satisfy `done`, and a few seconds more, in which a
/// second node running the same minute would show. Returns the runs as
/// (scheduled time, expression).
fn run(
    bucket: &Bucket,
    durability: &str,
    at: u64,
    done: impl Fn(&[(u64, String)]) -> bool,
) -> Vec<(u64, String)> {
    let library = std::env::var("LIBFAKETIME")
        .expect("LIBFAKETIME points to libfaketimeMT.so.1, as the Nix dev shell sets it");
    // A relative offset shifts every process that carries it alike.
    let offset = format!("{:+}", (at as i64 - now_ms() as i64) / 1000);
    let env = [
        ("LD_PRELOAD", library.as_str()),
        ("FAKETIME", offset.as_str()),
        // Timers and leases measure with the monotonic clock, which stays.
        ("FAKETIME_DONT_FAKE_MONOTONIC", "1"),
    ];
    let nodes: Vec<Server> = ["a", "b"]
        .iter()
        .map(|node| {
            bucket
                .node_with(&format!("cron-calendar-{node}"), durability, &env)
                .0
        })
        .collect();
    eventually("the cron runs", Duration::from_secs(180), || {
        done(&ticks(&nodes)).then_some(())
    });
    std::thread::sleep(Duration::from_secs(5));
    ticks(&nodes)
}

/// The `cron <scheduled time> <expression>` lines the nodes logged.
fn ticks(nodes: &[Server]) -> Vec<(u64, String)> {
    let mut ticks: Vec<(u64, String)> = nodes
        .iter()
        .flat_map(|node| {
            node.logs()
                .lines()
                .filter_map(|line| {
                    let (_, tick) = line.split_once(" cell_console: cron ")?;
                    let (at, cron) = tick.split_once(' ')?;
                    Some((at.parse().ok()?, cron.to_string()))
                })
                .collect::<Vec<_>>()
        })
        .collect();
    ticks.sort();
    ticks
}
