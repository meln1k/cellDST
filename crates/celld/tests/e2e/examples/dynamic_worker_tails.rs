//! `examples/dynamic-worker-tails`: a Worker the Worker Loader starts
//! answers, and its Tail Worker receives one event, with its log, per
//! invocation.

use std::time::Duration;

use crate::{eventually, App};

e2e!("../../examples/dynamic-worker-tails");

const TAIL: &str =
    r#"dynamic-worker-tail: hello from loaded code {"workerId":"hello-v1","level":"log"}"#;

fn scenario(app: &mut App) {
    for node in 0..6 {
        let reply = app.get(node, "/");
        assert_eq!(
            (reply.status, reply.text()),
            (200, "Hello from a Dynamic Worker!\n".to_string())
        );
    }
    let count = |line: &str| {
        app.console()
            .iter()
            .filter(|logged| *logged == line)
            .count()
    };
    eventually("six tail events", Duration::from_secs(30), || {
        (count(TAIL) >= 6).then_some(())
    });
    // A tail event follows its invocation within milliseconds, so a seventh
    // would show up in these seconds.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(count(TAIL), 6, "one tail event per invocation");
    assert_eq!(count("hello from loaded code"), 6);
}
