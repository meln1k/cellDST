//! `examples/facets`: a facet over a class the Worker Loader starts keeps
//! its own storage, calls back into the supervisor's Worker with props, runs
//! one request at a time, and keeps its count through a crash.

use crate::App;
use reqwest::Method;

e2e!("../../examples/facets");

/// The count a reply carries, after checking the greeting the facet got
/// through its RPC binding.
fn count(reply: &crate::Reply) -> u64 {
    assert_eq!(reply.status, 200, "{reply:?}");
    let text = reply.text();
    let (count, greeting) = text.split_once(':').expect("COUNT:GREETING");
    assert_eq!(greeting, "hello, facet");
    count.parse().expect("a count")
}

fn scenario(app: &mut App) {
    assert_eq!(count(&app.get(0, "/")), 0);
    assert_eq!(count(&app.get(1, "/")), 1);

    let replies = app.send_all((0..10).map(|node| app.request(Method::GET, node, "/")));
    let mut counts: Vec<u64> = replies.iter().map(count).collect();
    counts.sort_unstable();
    assert_eq!(counts, (2..=11).collect::<Vec<_>>());

    app.crash();
    assert_eq!(count(&app.get(0, "/")), 12);
}
