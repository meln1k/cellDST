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
/// - **alarm-repeated**: a read holds one alarm's firing twice, though its
///   token was armed once. The scripted handler appends its marker and
///   consumes the alarm in one transaction, so a lost commit loses both,
///   and a second marker in one lineage is a second run on a database that
///   held the first's consumption (`docs/guarantees.md`: "one
///   installation's consumption is not repeated"), not at-least-once.
/// - **alarm-unarmed**: a read holds a firing without the write that armed
///   it before it.
pub(super) fn alarm_checks(input: &Input<'_>, judged: &mut Judged) {
    let (ops, arms, fired) = (input.ops, input.arms, input.fired);
    let mut findings: Vec<props::Finding> = Vec::new();
    if arms.is_empty() {
        return;
    }
    let due: BTreeMap<&str, i64> = arms
        .iter()
        .map(|(_, value, at_ms)| (value.as_str(), *at_ms))
        .collect();
    // A node fires by its own wall clock, which a step moves; early by the
    // simulation's clock alone is that skew.
    for fire in fired {
        if fire.node_ms < fire.at_ms {
            findings.push((
                "alarm-early",
                format!(
                    "{} ran the alarm of {} at {}, {} ms before its time by its node's own \
                     clock",
                    fire.cell,
                    fire.token,
                    fire.world_ms,
                    fire.at_ms - fire.node_ms
                ),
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
                let armed_once = arms.iter().filter(|(_, arm, _)| arm == armed).count() < 2;
                if !seen.insert(value) && armed_once {
                    findings.push((
                        "alarm-repeated",
                        format!("a read of {cell} holds {value} twice, armed once"),
                    ));
                }
                if !log[..index].iter().any(|earlier| earlier == armed) {
                    findings.push((
                        "alarm-unarmed",
                        format!("a read of {cell} holds {value} without {armed} before it"),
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
                findings.push((
                    "alarm-lost",
                    format!(
                        "{cell}'s alarm armed by {value} was due at {at_ms}, and the read from \
                         {read_ms} holds no firing of it"
                    ),
                ));
            }
        }
    }
    findings.sort();
    findings.dedup();
    judged.findings.extend(findings);
}

/// How long a client op may take: the operation deadline (30 s,
/// `operation_deadline_ms`), which bounds the durability wait too, and 5 s
/// of slack.
const OP_BOUND_MS: i64 = 35_000;

/// **op-unbounded** (watched): a client op that timed out on the harness
/// client's 10 s hop timeout, or took longer than [`OP_BOUND_MS`], or was
/// still outstanding when the run ended, though no fault explains it: no
/// node was paused, partitioned from the bucket, stopping, killed or
/// restarting, or stepped its clock forward (`Timeline::excuses`), and no
/// bucket request hung, during it. moonpool's gray failures and CPU
/// model, always on, and its network and storage faults, with their
/// extras, are not timed here, so an op that starts in the chaos window is
/// excused. Counts the ops of the healed phase it judged
/// (`op-judged-healed`).
pub(super) fn op_bounds(input: &Input<'_>, judged: &mut Judged) {
    let (ops, timeline, failed) = (input.ops, input.timeline, input.failed);
    let (chaos_end_ms, run_end_ms) = (input.healed_ms, input.end_ms);
    let explained = |from: i64, to: i64| {
        from < chaos_end_ms
            || (super::super::NODES.iter()).any(|node| timeline.excuses(node, from, to))
            || (failed.iter()).any(|failed| failed.fate.hung() && failed.overlaps(from, to))
    };
    for (index, op) in ops.iter().enumerate() {
        let timed_out = matches!(&op.result, Err(error) if error.contains("timed out"));
        let took = op.end_ms - op.start_ms;
        if op.start_ms >= chaos_end_ms {
            judged.count("op-judged-healed");
        }
        if !(timed_out || took > OP_BOUND_MS) || explained(op.start_ms, op.end_ms) {
            continue;
        }
        let asked = timeline.asked.get(index).map_or("?", String::as_str);
        judged.hit(
            "op-unbounded",
            format!(
                "{} via {asked} from {} took {took} ms: {:?}",
                op.cell, op.start_ms, op.result
            ),
        );
    }
    for (index, outstanding) in &timeline.outstanding {
        if !explained(outstanding.since_ms, run_end_ms) {
            judged.hit(
                "op-unbounded",
                format!(
                    "client {index}'s request to {} via {} from {} never ended",
                    outstanding.cell, outstanding.node, outstanding.since_ms
                ),
            );
        }
    }
}

/// **opened-without-ack** (watched): a runtime started for a cell at epoch
/// E on a database that lacks a write a client saw acknowledged, at an
/// epoch below E, before the start. Judged at every start, a reused local
/// snapshot's too, where `lost-write` judges only a later read. Excused as
/// `lost-write` is: a loss record the acknowledging node declared after the
/// ack, or an answer from a node the owner record did not name. Counts the
/// starts it judged against at least one ack (`start-judged-against-acks`).
pub(super) fn opened_without_ack(input: &Input<'_>, judged: &mut Judged) {
    let (ops, declared, unowned) = (input.ops, input.declared, input.unowned);
    for (process, host) in input.hosted {
        for start in host.lifecycle().starts {
            let (cell, epoch, started_ms) = (&start.cell, start.epoch, start.started_ms);
            let held: BTreeSet<&str> = start.log.iter().map(String::as_str).collect();
            let acked = (ops.iter().enumerate())
                .filter(|(index, op)| op.cell == cell.as_str() && !unowned.contains(index))
                .filter(|(_, op)| op.result.is_ok() && op.end_ms <= started_ms)
                .filter(|(_, op)| op.served.as_ref().is_some_and(|(_, at)| *at < epoch))
                .filter(|(_, op)| {
                    let node = op.served.as_ref().map(|(node, _)| node.as_str());
                    !(declared.iter())
                        .any(|(leader, at_ms)| Some(leader.as_str()) == node && op.end_ms < *at_ms)
                })
                .filter_map(|(_, op)| Some((op.write.as_deref()?, op.end_ms)));
            let mut any = false;
            for (value, acked_ms) in acked {
                any = true;
                if !held.contains(value) {
                    judged.hit(
                        "opened-without-ack",
                        format!(
                            "{process} started {cell} at epoch {epoch} at {started_ms} on a \
                             database without {value}, acknowledged at {acked_ms}"
                        ),
                    );
                }
            }
            judged.add("start-judged-against-acks", u64::from(any));
        }
    }
}
