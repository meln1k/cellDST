//! `examples/async`: requests that wait on a timer interleave, but each
//! one's storage read and write still run without another between them, so
//! no increment is lost.

use crate::App;
use reqwest::Method;

e2e!("../../examples/async");

fn scenario(app: &mut App) {
    let replies = app.send_all((0..12).map(|node| app.request(Method::GET, node, "/")));
    let mut counts: Vec<u64> = replies
        .iter()
        .map(|reply| {
            assert_eq!(reply.status, 200, "{reply:?}");
            reply.json()["count"].as_u64().unwrap()
        })
        .collect();
    counts.sort_unstable();
    assert_eq!(counts, (1..=12).collect::<Vec<_>>());

    app.crash();
    assert_eq!(app.get(1, "/").json()["count"], 13);
}
