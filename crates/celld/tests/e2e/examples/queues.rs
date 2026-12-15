//! `examples/queues`: without a fault the consumer receives each job once,
//! a failing job retries `max_retries` times before it reaches the
//! dead-letter queue, and a job whose `send()` resolved before a crash is
//! still delivered, at least once.

use std::time::Duration;

use crate::{eventually, App};
use reqwest::Method;
use serde_json::Value;

e2e!("../../examples/queues");

fn enqueue(app: &App, node: usize, path: &str) {
    let reply = app.get(node, path);
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(reply.json()["queued"]["path"], path);
}

/// Each consumer log line as (what, job path, attempts), oldest first.
fn deliveries(app: &App) -> Vec<(String, String, Option<u64>)> {
    app.console()
        .iter()
        .filter_map(|line| {
            let (what, rest) = ["processing job ", "retrying job ", "dead job "]
                .into_iter()
                .find_map(|prefix| Some((prefix.split(' ').next()?, line.strip_prefix(prefix)?)))?;
            let mut stream = serde_json::Deserializer::from_str(rest).into_iter::<Value>();
            let job = match stream.next() {
                Some(Ok(job)) => job,
                _ => panic!("a consumer line without a JSON job: {line}"),
            };
            let attempts = rest[stream.byte_offset()..].trim();
            let attempts = (!attempts.is_empty()).then(|| {
                attempts
                    .parse()
                    .unwrap_or_else(|_| panic!("a consumer line with a bad count: {line}"))
            });
            let path = job["path"]
                .as_str()
                .unwrap_or_else(|| panic!("a consumer line without a job path: {line}"));
            Some((what.to_string(), path.to_string(), attempts))
        })
        .collect()
}

fn of(deliveries: &[(String, String, Option<u64>)], path: &str) -> Vec<(String, Option<u64>)> {
    deliveries
        .iter()
        .filter(|(_, job, _)| job == path)
        .map(|(what, _, attempts)| (what.clone(), *attempts))
        .collect()
}

fn scenario(app: &mut App) {
    enqueue(app, 0, "/ok");
    enqueue(app, 1, "/job/fail");
    let batch: Vec<String> = (0..12).map(|index| format!("/batch/{index}")).collect();
    for reply in app.send_all(
        batch
            .iter()
            .enumerate()
            .map(|(node, path)| app.request(Method::GET, node, path)),
    ) {
        assert_eq!(reply.status, 200, "{reply:?}");
    }

    let done = eventually("every job settles", Duration::from_secs(90), || {
        let deliveries = deliveries(app);
        let settled = deliveries
            .iter()
            .any(|(what, path, _)| what == "dead" && path == "/job/fail")
            && batch
                .iter()
                .chain(["/ok".to_string()].iter())
                .all(|path| !of(&deliveries, path).is_empty());
        settled.then_some(deliveries)
    });
    // Without a fault, each good job arrives once and is acknowledged.
    for path in batch.iter().chain(["/ok".to_string()].iter()) {
        assert_eq!(
            of(&done, path),
            [("processing".to_string(), None)],
            "{path}"
        );
    }
    // Three attempts (the first and `max_retries: 2`), then the dead-letter
    // queue.
    assert_eq!(
        of(&done, "/job/fail"),
        [
            ("retrying".to_string(), Some(1)),
            ("retrying".to_string(), Some(2)),
            ("retrying".to_string(), Some(3)),
            ("dead".to_string(), None),
        ]
    );

    // `send()` resolved, so the queue holds the job even if the node dies
    // before the batch window closes.
    enqueue(app, 0, "/durable");
    app.crash();
    eventually(
        "the job sent before the crash",
        Duration::from_secs(90),
        || {
            (of(&deliveries(app), "/durable").first()? == &("processing".to_string(), None))
                .then_some(())
        },
    );
}
