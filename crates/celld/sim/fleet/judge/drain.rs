//! The checks over what the drain extra's graceful stops left behind and
//! cut, once the run is over. All watched. `shutdown::judge_stop` judges
//! each stop as its process exits.

use super::super::timeline::FaultKind;
use super::{Input, Judged, Op};

/// How long a cell a drained node left may go unserved: a lease and a
/// restart's slack.
const LEFT_BOUND_MS: i64 = 20_000;

/// **drain-left-unserved** (watched): a record a drained node left naming
/// itself (`judge_stop`) kept its cell unserved past [`LEFT_BOUND_MS`] from
/// the later of the exit and the heal of every fault on the node or on a
/// node that claimed the recovery of its log, though clients asked for the
/// cell in that window. `drain-left-record` judges that a record remains,
/// which is by design for a reset cell; this judges the outage it costs.
/// Counts each left record it judged (`left-record-judged`).
pub(super) fn left_unserved(input: &Input<'_>, judged: &mut Judged) {
    let (timeline, changes, ops) = (input.timeline, input.changes, input.ops);
    for left in &timeline.left {
        // The node and every node that claimed the recovery of its log.
        let key = format!("nodes/{}.json", left.node);
        let mut nodes: std::collections::BTreeSet<String> = (changes.iter())
            .filter(|(change, _)| change.path == key && change.at_ms >= left.exit_ms)
            .filter_map(|(_, body)| {
                let wire = serde_json::from_slice::<serde_json::Value>(body.as_ref()?).ok()?;
                Some(wire["log"]["claimant"].as_str()?.to_string())
            })
            .collect();
        nodes.insert(left.node.clone());
        let mut from = left.exit_ms;
        for _ in 0..8 {
            let healed = (timeline.faults.iter())
                .filter(|span| nodes.contains(&span.node) && span.end_ms.is_some())
                .filter(|span| span.overlaps(from, from + LEFT_BOUND_MS))
                .filter_map(|span| span.end_ms)
                .max()
                .unwrap_or(from);
            if healed <= from {
                break;
            }
            from = healed;
        }
        let until = from + LEFT_BOUND_MS;
        let on_cell = |op: &&Op| op.cell == left.cell;
        let served = (ops.iter().filter(on_cell))
            .any(|op| op.result.is_ok() && left.exit_ms <= op.end_ms && op.end_ms <= until);
        let asked =
            (ops.iter().filter(on_cell)).any(|op| from <= op.start_ms && op.end_ms <= until);
        if !asked {
            continue;
        }
        judged.count("left-record-judged");
        if served {
            continue;
        }
        judged.hit(
            "drain-left-unserved",
            format!(
                "{} left {} at epoch {} at {}, and no node served it by {until}",
                left.node, left.cell, left.epoch, left.exit_ms
            ),
        );
    }
}

/// **grace-work-cut** (watched): a drain cancelled a cell's activity
/// (`Effect::CancelCellActivity`) or stopped its runtime while `waitUntil`
/// work admitted before its SIGTERM still ran, before the grace ended:
/// work that would settle within the grace must settle, and longer work
/// may be cut only once the grace is over. The real
/// `ShutdownDrain::hand_off` computes the grace the core gets and the real
/// core cancels at its end. The scripted host does not cut work it is told
/// to cancel, so the cancel is judged, not only the stop. A work item is
/// cut by the first stop of the runtime it ran on, or a cancel of its cell
/// before that. Excused: a process that halted, and a runtime the core
/// reset (`StopRuntime` with `cause: Reset`: a refused ownership read, as a
/// lapsed lease gives, or a failed database), which ReleaseAll cannot hold.
/// Counts the drains that ended their grace with pre-SIGTERM work still
/// running (`grace-ended-with-work`), and the cuts of such work once the
/// grace was over (`grace-cut-long-work`, the core's cancel branch,
/// `end_drain_grace`).
pub(super) fn grace_work(input: &Input<'_>, judged: &mut Judged) {
    let (timeline, hosted, cores) = (input.timeline, input.hosted, input.cores);
    for term in timeline.sigterms.iter().filter(|term| term.grace_ms > 0) {
        let halted = (timeline.incarnations.iter())
            .any(|life| life.process == term.process && life.end.contains("halted"));
        let grace_end = term.at_ms + term.grace_ms as i64;
        for (_, host) in hosted
            .iter()
            .filter(|(process, _)| *process == term.process)
        {
            let lifecycle = host.lifecycle();
            let before: Vec<_> = (lifecycle.work.iter())
                .filter(|work| work.began_ms <= term.at_ms && work.settles_ms > term.at_ms)
                .collect();
            if before.iter().any(|work| work.settles_ms > grace_end) {
                judged.count("grace-ended-with-work");
            }
            let core = cores.iter().find(|core| core.process == term.process);
            let cancels = core.map_or_else(Vec::new, |core| core.cancels.lock().unwrap().clone());
            let resets = core.map_or_else(Vec::new, |core| core.resets.lock().unwrap().clone());
            for work in before {
                let (cell, epoch) = (&work.cell, work.epoch);
                let (began, settles) = (work.began_ms, work.settles_ms);
                // The first stop of the runtime the work ran on, and the
                // core's cancels of its cell before that stop.
                let stop = (lifecycle.stops.iter())
                    .filter(|stop| {
                        stop.cell == *cell && Some(stop.epoch) == epoch && stop.at_ms >= began
                    })
                    .map(|stop| stop.at_ms)
                    .min();
                let cancel = (cancels.iter())
                    .filter(|(of, at_ms)| of == cell && *at_ms >= began)
                    .map(|(_, at_ms)| *at_ms)
                    .filter(|at_ms| stop.is_none_or(|stop| *at_ms <= stop))
                    .min();
                let (what, cut) = match (cancel, stop) {
                    (Some(cancel), _) => ("cancelled", cancel),
                    (None, Some(stop)) => ("stopped", stop),
                    (None, None) => continue,
                };
                // A runtime the core reset (a refused ownership read, a
                // failed database) is not the drain's to hold.
                let reset = what == "stopped"
                    && (resets.iter()).any(|(of, at)| of == cell && Some(*at) == epoch);
                if cut >= settles || halted || reset {
                    continue;
                }
                if cut >= grace_end && what == "cancelled" {
                    judged.count("grace-cut-long-work");
                }
                if term.at_ms <= cut && cut < grace_end {
                    judged.hit(
                        "grace-work-cut",
                        format!(
                            "{} {what} {cell} e{} at {cut}, {} ms after SIGTERM with a {} ms \
                             grace, while work begun at {began} ran to {settles}",
                            term.process,
                            epoch.unwrap_or_default(),
                            cut - term.at_ms,
                            term.grace_ms
                        ),
                    );
                }
            }
        }
    }
}

/// moonpool's kills of a stopping process (`grace_period_expired`), counted
/// as cut before the stop's own deadline (`stop-cut-by-chaos-end`) or
/// killed after it (`stop-killed-past-deadline`). moonpool ends
/// every graceful reboot still in its grace when the chaos window closes
/// (`cut_pending_graces`), its only kill before a grace runs out: a stop
/// drawn late in the run is cut there unjudged, a harness artifact, which
/// the first count tracks. The grace a stop gets is celld's process
/// deadline with the run's drain grace, and a second (`Faults::stop`).
pub(super) fn grace_kills(input: &Input<'_>, judged: &mut Judged) {
    let (timeline, grace_ms) = (input.timeline, input.options.extras.drain_grace_ms);
    let total = crate::env_vars::shutdown_timing_with_grace_ms(grace_ms)
        .map_or(0, |timing| timing.total_ms as i64);
    for (node, _, at_ms) in
        (timeline.kills.iter()).filter(|(_, cause, _)| cause == "grace_period_expired")
    {
        let stop = (timeline.faults.iter().rev()).find(|span| {
            span.kind == FaultKind::Stop && span.node == *node && span.start_ms <= *at_ms
        });
        if stop.is_some_and(|stop| stop.start_ms + total + 1_000 > *at_ms + 1) {
            judged.count("stop-cut-by-chaos-end");
        } else {
            judged.count("stop-killed-past-deadline");
        }
    }
}
