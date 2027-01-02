//! `mono-origin-invariant`: no outcome depends on where the monotonic clock
//! starts. A seed runs twice, once with every process's monotonic clock at
//! 1e9 ms or more, as the simulator draws it, and once just above the
//! longest suspend, as on a freshly booted host (`Extra::LowMono`). Wall
//! clocks are the same in both, and the low origin's draw comes from a
//! stream of its own, so every client must see the same answers and the
//! same checks must fire. A core that leaves a monotonic stamp at zero
//! ("long ago" in one run, "just now" in the other) shows up here.

mod common;

use std::collections::BTreeSet;

use celld_logic::Probe;
use celld_sim::{run, Extra, Outcome};
use common::{swarm_before, Added};

/// What a run's clients and checks saw, apart from clock readings.
fn seen(outcome: &Outcome) -> (Vec<(u64, &'static str)>, BTreeSet<&'static str>, bool) {
    let kinds = (outcome.violations.iter().chain(&outcome.watched))
        .map(|v| v.kind)
        .collect();
    (outcome.answers.clone(), kinds, outcome.panic.is_some())
}

#[test]
fn outcomes_do_not_depend_on_the_monotonic_origin() {
    let mut differ = Vec::new();
    let mut fenced = 0;
    for seed in 0..24 {
        let high = swarm_before(seed, Added::Extras);
        let low = high.clone().with_extras(seed, &[Extra::LowMono]);
        assert_eq!(high.run_ms(), low.run_ms(), "low-mono draws no time");
        let (a, b) = (run(seed, &high), run(seed, &low));
        // The one intended difference: an adopted lease whose expiry falls
        // within a TTL of the origin cannot be anchored, and fences.
        if b.probes[Probe::LeaseAnchorUnrepresentable as usize] > 0 {
            fenced += 1;
            continue;
        }
        assert!(!a.answers.is_empty(), "seed {seed} answered nothing");
        if seen(&a) != seen(&b) {
            let first = (a.answers.iter().zip(&b.answers)).find(|(x, y)| x != y);
            differ.push(format!(
                "seed {seed}: first differing answer {first:?}; kinds {:?} vs {:?}",
                seen(&a).1,
                seen(&b).1
            ));
        }
    }
    assert!(
        differ.is_empty(),
        "{} seeds' outcomes depend on the monotonic origin ({fenced} excused):\n{}",
        differ.len(),
        differ.join("\n")
    );
}
