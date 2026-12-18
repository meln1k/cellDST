//! The checks on what a fleet run's clients saw and what its processes
//! started, run once the run ends.

use super::*;

/// No two processes ever started a runtime for one cell at one epoch. The
/// repair of a lost record releases the cell far above the newest epoch
/// with LTX, so it never gives out an epoch twice either.
pub(super) fn one_writer_per_epoch(cores: &[CoreView]) -> Vec<String> {
    let mut writers: BTreeMap<(String, u64), BTreeSet<&str>> = BTreeMap::new();
    for core in cores {
        for started in core.started.lock().unwrap().iter() {
            writers
                .entry((started.cell.clone(), started.epoch))
                .or_default()
                .insert(&core.process);
        }
    }
    writers
        .into_iter()
        .filter(|(_, processes)| processes.len() > 1)
        .map(|((cell, epoch), processes)| {
            format!("one-writer: {processes:?} all ran {cell} at epoch {epoch}")
        })
        .collect()
}

/// The lost-write and fork checks over every operation. `declared` holds
/// each node whose log a recovery sealed without a complete witness, with
/// when it wrote the loss record (`log/<session>.e<epoch>.loss.json`): a
/// write that node acknowledged before then and that is gone is a
/// **declared-loss**, which the caller watches instead of failing. `unowned`
/// holds the index of each operation answered by a node the owner record
/// did not name then: a read among them that lacks an acknowledged write is
/// a **stale-read**, an old owner's answer, not a loss.
///
/// `marks` holds the `<value>!` an alarm handler appends for each write that
/// armed an alarm: a read may hold one, and may hold it twice, since an
/// alarm fires at least once.
pub(super) fn check(
    ops: &[Op],
    declared: &[(String, i64)],
    unowned: &BTreeSet<usize>,
    marks: &BTreeSet<String>,
) -> Vec<String> {
    let mut violations = Vec::new();
    let written: BTreeSet<&str> = (ops.iter().filter_map(|op| op.write.as_deref()))
        .chain(marks.iter().map(String::as_str))
        .collect();
    for cell in CELLS {
        let acked: Vec<(&str, i64, bool)> = ops
            .iter()
            .filter(|op| op.cell == cell && op.result.is_ok())
            .filter_map(|op| {
                let node = op.served.as_ref().map(|(node, _)| node.as_str());
                let declared = declared
                    .iter()
                    .any(|(leader, at_ms)| Some(leader.as_str()) == node && op.end_ms < *at_ms);
                Some((op.write.as_deref()?, op.end_ms, declared))
            })
            .collect();
        let reads: Vec<(&Vec<String>, i64, bool)> = ops
            .iter()
            .enumerate()
            .filter(|(_, op)| op.cell == cell)
            .filter_map(|(index, op)| match &op.result {
                Ok(Some(log)) => Some((log, op.start_ms, unowned.contains(&index))),
                _ => None,
            })
            .collect();
        for (log, start_ms, stale) in &reads {
            for (value, acked_ms, declared) in &acked {
                if acked_ms < start_ms && !log.iter().any(|seen| seen == value) {
                    let kind = if *stale {
                        "stale-read"
                    } else if *declared {
                        "declared-loss"
                    } else {
                        "lost-write"
                    };
                    violations.push(format!(
                        "{kind}: {cell} acknowledged {value} at {acked_ms}, \
                         a read from {start_ms} lacks it"
                    ));
                }
            }
            let writes: Vec<&String> = log.iter().filter(|value| !marks.contains(*value)).collect();
            let distinct: BTreeSet<&String> = writes.iter().copied().collect();
            if distinct.len() != writes.len() {
                violations.push(format!(
                    "fork: a read of {cell} holds a value twice: {log:?}"
                ));
            }
            if let Some(stranger) = log.iter().find(|value| !written.contains(value.as_str())) {
                violations.push(format!(
                    "fork: a read of {cell} holds {stranger}, never written"
                ));
            }
        }
        // A declared loss takes a tail that earlier reads already showed,
        // so the reads of that cell disagree from then on. The tail may hold
        // no client's write, only an alarm handler's that a read showed, so
        // any answer the declaring node gave before its record counts.
        let shown_by_declared = ops.iter().any(|op| {
            let node = op.served.as_ref().map(|(node, _)| node.as_str());
            op.cell == cell
                && op.result.is_ok()
                && (declared.iter())
                    .any(|(leader, at_ms)| Some(leader.as_str()) == node && op.end_ms < *at_ms)
        });
        let fork = if shown_by_declared {
            "declared-fork"
        } else {
            "fork"
        };
        for (i, (a, _, _)) in reads.iter().enumerate() {
            for (b, _, _) in &reads[i + 1..] {
                let shared = a.len().min(b.len());
                if a[..shared] != b[..shared] {
                    violations.push(format!(
                        "{fork}: two reads of {cell} disagree: {a:?} and {b:?}"
                    ));
                }
            }
        }
    }
    violations.sort();
    violations.dedup();
    violations
}

/// How long after its due time an alarm may still be waiting when the
/// final reads begin: a waker tick, a node lease and a restore, with room.
pub(super) const ALARM_SLACK_MS: i64 = 30_000;

/// The alarm checks, all watched:
///
/// - **alarm-lost**: the last alarm a cell's final read shows armed came
///   due well before that read, and the read holds no firing after it.
/// - **alarm-early**: a handler ran before its node's own wall clock had
///   ever shown its alarm's time. A step back between the core's firing
///   and the handler's start, which the CPU model leaves time for, is not
///   early: the core fired on a reading that had reached it.
/// - **alarm-refired**: a read holds one alarm's firing twice, which the
///   at-least-once contract allows.
/// - **alarm-unarmed**: a read holds a firing without the write that armed
///   it before it.
pub(super) fn alarm_checks(
    ops: &[Op],
    arms: &[(&'static str, String, i64)],
    fired: &[crate::sim::io::cell_host::Fired],
) -> Vec<String> {
    let mut findings = Vec::new();
    if arms.is_empty() {
        return findings;
    }
    let due: BTreeMap<&str, i64> = arms
        .iter()
        .map(|(_, value, at_ms)| (value.as_str(), *at_ms))
        .collect();
    // A node fires by its own wall clock, which a step moves; early by the
    // simulation's clock alone is that skew.
    for fire in fired {
        if fire.node_ms < fire.at_ms {
            findings.push(format!(
                "alarm-early: {} ran the alarm of {} at {}, {} ms before its time by its \
                 node's own clock",
                fire.cell,
                fire.token,
                fire.world_ms,
                fire.at_ms - fire.node_ms
            ));
        }
    }
    for cell in CELLS {
        let reads: Vec<(&Vec<String>, i64)> = ops
            .iter()
            .filter(|op| op.cell == cell)
            .filter_map(|op| match &op.result {
                Ok(Some(log)) => Some((log, op.start_ms)),
                _ => None,
            })
            .collect();
        for (log, _) in &reads {
            let mut seen = BTreeSet::new();
            for (index, value) in log.iter().enumerate() {
                let Some(armed) = value.strip_suffix('!') else {
                    continue;
                };
                if !seen.insert(value) {
                    findings.push(format!(
                        "alarm-refired: a read of {cell} holds {value} twice"
                    ));
                }
                if !log[..index].iter().any(|earlier| earlier == armed) {
                    findings.push(format!(
                        "alarm-unarmed: a read of {cell} holds {value} without {armed} before it"
                    ));
                }
            }
        }
        // The final read: the one that began last.
        let Some((log, read_ms)) = reads.iter().max_by_key(|(_, start_ms)| *start_ms) else {
            continue;
        };
        let last = log
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, value)| Some((index, value, *due.get(value.as_str())?)));
        if let Some((index, value, at_ms)) = last {
            let fired_after = log[index + 1..]
                .iter()
                .any(|later| *later == format!("{value}!"));
            if at_ms + ALARM_SLACK_MS <= *read_ms && !fired_after {
                findings.push(format!(
                    "alarm-lost: {cell}'s alarm armed by {value} was due at {at_ms}, and the \
                     read from {read_ms} holds no firing of it"
                ));
            }
        }
    }
    findings.sort();
    findings.dedup();
    findings
}
