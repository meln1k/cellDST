//! The judgment of one run: what its clients saw, what its processes
//! started and what the bucket went through, against every property.

mod checks;

use super::core_view::CoreView;
use super::coverage::{self, Coverage, SharedTally};
use super::options::{NodeOptions, Posture};
use super::{heal_ms, props, CELLS, NODES};
use crate::sim::io::store::{Mutation, SimStore};
use bytes::Bytes;
use checks::{alarm_checks, check, one_writer_per_epoch};
use std::collections::{BTreeMap, BTreeSet};

/// One operation as its client saw it, timed on the simulation's clock.
#[derive(Clone, Debug)]
pub(super) struct Op {
    pub(super) cell: &'static str,
    /// The value appended, for a write.
    pub(super) write: Option<String>,
    pub(super) start_ms: i64,
    pub(super) end_ms: i64,
    /// The answer: `Ok` with the log for a read, `Ok` with nothing for a
    /// write, the failure otherwise.
    pub(super) result: Result<Option<Vec<String>>, String>,
    /// The node and the epoch that answered.
    pub(super) served: Option<(String, u64)>,
}

impl Op {
    /// An operation from what a node answered over the wire: the answer,
    /// the node that served it and its epoch, or the failure. A read keeps
    /// the log it returned.
    pub(super) fn answered(
        cell: &'static str,
        write: Option<String>,
        start_ms: i64,
        end_ms: i64,
        answered: Result<(String, String, u64), String>,
    ) -> Self {
        let served = (answered.as_ref().ok()).map(|(_, node, epoch)| (node.clone(), *epoch));
        let result = answered.map(|(answer, _, _)| write.is_none().then(|| log_of(&answer)));
        Op {
            cell,
            write,
            start_ms,
            end_ms,
            result,
            served,
        }
    }
}

/// What one fleet run did and what the checks found.
pub(super) struct FleetRun {
    pub(super) violations: Vec<String>,
    /// Hits of the watched properties (`props.rs`), which fail nothing.
    pub(super) watched: Vec<String>,
    pub(super) acknowledged: usize,
    pub(super) reads: usize,
    pub(super) faults: Vec<String>,
    /// Every fault, operation and core event, for a replay.
    pub(super) trace: Vec<String>,
    /// What the run reached (`coverage.rs`).
    pub(super) coverage: Coverage,
    /// Every log epoch loss record written (`log/<session>.e<epoch>.loss.json`).
    pub(super) losses: Vec<serde_json::Value>,
    /// How many cases the checks of each machine's disk judged
    /// (`props/disk.rs`).
    pub(super) disks_judged: props::DisksJudged,
}

pub(super) fn log_of(answer: &str) -> Vec<String> {
    answer
        .split(',')
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect()
}

/// What one run recorded, for the checks to judge.
pub(super) struct Record {
    /// Violations found while the run went on (liveness).
    pub(super) violations: Vec<String>,
    pub(super) ops: Vec<Op>,
    /// The bucket, after the run.
    pub(super) store: SimStore,
    /// What every process's core did, in boot order.
    pub(super) cores: Vec<CoreView>,
    /// Every alarm the processes' hosts ran.
    pub(super) fired: Vec<crate::sim::io::cell_host::Fired>,
    /// Hits of watched properties found while the run went on.
    pub(super) watched: Vec<String>,
    pub(super) faults: Vec<String>,
    /// Every core event of every process.
    pub(super) history: Vec<String>,
    /// Each alarm a client asked for.
    pub(super) arms: Vec<(&'static str, String, i64)>,
    /// Each machine's files once the clients were done.
    pub(super) disks: Vec<super::run::Disk>,
}

/// Judge one run.
pub(super) fn judge(record: Record, options: NodeOptions) -> FleetRun {
    let Record {
        mut violations,
        ops,
        store,
        cores,
        fired,
        mut watched,
        faults,
        history,
        arms,
        disks,
    } = record;
    let changes = store.mutations_with_bodies();
    // `log/<node>/<generation>.e<epoch>.loss.json`: who declared each when,
    // by leader, and what each said.
    let loss_records: Vec<_> = (changes.iter())
        .filter(|(change, _)| change.path.ends_with(".loss.json"))
        .collect();
    let declared: Vec<(String, i64)> = (loss_records.iter())
        .filter_map(|(change, _)| {
            let leader = change.path.strip_prefix("log/")?.split('/').next()?;
            Some((leader.to_string(), change.at_ms))
        })
        .collect();
    let losses = (loss_records.iter())
        .filter_map(|(_, body)| serde_json::from_slice(body.as_ref()?).ok())
        .collect();
    // Each answer with the operation it belongs to.
    let (answered, answers): (Vec<usize>, Vec<props::Answer>) = ops
        .iter()
        .enumerate()
        .filter_map(|(index, op)| {
            let (node, epoch) = op.served.clone()?;
            Some((
                index,
                props::Answer {
                    cell: op.cell.to_string(),
                    node,
                    epoch,
                    write: op.write.is_some(),
                    start_ms: op.start_ms,
                    end_ms: op.end_ms,
                },
            ))
        })
        .unzip();
    let bucket_proofs = options.posture == Posture::Bucket;
    let judged = props::check(
        &changes,
        &cores,
        &answers,
        &disks,
        bucket_proofs,
        options.extras,
    );
    let unowned: BTreeSet<usize> = judged
        .unowned
        .iter()
        .map(|index| answered[*index])
        .collect();
    // A stale read is the core's known bug only where a wall clock was
    // stepped (docs/testing.md); with true clocks it fails the run.
    let stepped = faults.iter().any(|fault| fault.contains("wall clock"));
    for core in &cores {
        let (process, handoffs) = (&core.process, core.handoffs.lock().unwrap());
        // A draining node acquires nothing it does not hold already.
        for claim in &handoffs.claims_while_draining {
            watched.push(format!(
                "claim-while-draining: {process} claimed {claim} after its drain began"
            ));
        }
        for (kind, finding) in props::handoffs(&changes, process, &handoffs.adoptions) {
            watched.push(format!("{kind}: {finding}"));
        }
    }
    for (kind, finding) in props::drain_token(&changes) {
        watched.push(format!("{kind}: {finding}"));
    }
    let marks: BTreeSet<String> = arms
        .iter()
        .map(|(_, value, _)| format!("{value}!"))
        .collect();
    watched.extend(alarm_checks(&ops, &arms, &fired));
    for finding in check(&ops, &declared, &unowned, &marks) {
        if finding.starts_with("declared-") || (stepped && finding.starts_with("stale-read")) {
            watched.push(finding);
        } else {
            violations.push(finding);
        }
    }
    // Once the faults heal, a fleet node's log is open over an ensemble
    // again; one that is not acknowledges at the bucket's latency.
    if options.posture == Posture::Fleet {
        for name in NODES {
            let lease = store.object(&format!("nodes/{name}.json"));
            let log = lease
                .and_then(|lease| serde_json::from_slice::<serde_json::Value>(&lease).ok())
                .map(|lease| lease["log"].clone())
                .unwrap_or_default();
            let open = log["state"] == "open"
                && log["ensemble"]
                    .as_array()
                    .is_some_and(|members| !members.is_empty());
            if !open {
                watched.push(format!(
                    "log-degraded-at-end: {name}'s log is {log} {} ms after healing",
                    heal_ms()
                ));
            }
        }
    }
    // A panic in the actor is a bug wherever it is; the core's known ones
    // are `State::validate` invariants (docs/testing.md).
    for fault in &faults {
        if fault.contains(crate::node_boot::ACTOR_PANICKED) {
            watched.push(format!("actor-panic: {fault}"));
        }
    }
    violations.extend(one_writer_per_epoch(&cores));
    let disks_judged = judged.disks;
    for (kind, finding) in judged.findings {
        let line = format!("{kind}: {finding}");
        if props::ENFORCED.contains(&kind) {
            violations.push(line);
        } else {
            watched.push(line);
        }
    }
    let tallies: Vec<SharedTally> = cores.iter().map(|core| core.tally.clone()).collect();
    let coverage = coverage::of_run(
        &tallies,
        (changes.iter()).map(|(change, _)| (change.op, change.path.as_str())),
    );
    let mut trace = faults.clone();
    trace.extend(ops.iter().map(|op| format!("{op:?}")));
    trace.extend(history);
    trace.extend(bucket_trace(changes));
    FleetRun {
        violations,
        watched,
        acknowledged: ops
            .iter()
            .filter(|op| op.write.is_some() && op.result.is_ok())
            .count(),
        reads: ops
            .iter()
            .filter(|op| matches!(op.result, Ok(Some(_))))
            .count(),
        faults,
        trace,
        coverage,
        losses,
        disks_judged,
    }
}

/// Every change the bucket applied, as trace lines, with the records that
/// decide ownership and the node logs in full.
fn bucket_trace(changes: Vec<(Mutation, Option<Bytes>)>) -> impl Iterator<Item = String> {
    changes.into_iter().map(|(change, body)| {
        let record = change.path.ends_with("/own.json")
            || change.path.ends_with(".loss.json")
            || change.path.starts_with("nodes/");
        let body = match body {
            Some(body) if record => {
                let wire = serde_json::from_slice::<serde_json::Value>(&body).unwrap_or_default();
                let log = wire.get("log").map(|log| format!(" log {log}"));
                if log.is_some() || change.path.starts_with("nodes/") {
                    format!(
                        " expires_ms {} generation {:.8}{}",
                        wire["expires_ms"],
                        wire["ownership_index_generation"]
                            .as_str()
                            .unwrap_or_default(),
                        log.unwrap_or_default()
                    )
                } else {
                    format!(" {wire}")
                }
            }
            Some(body) => format!(" {} bytes", body.len()),
            None => String::new(),
        };
        format!(
            "bucket @{} {} {} {}{body}{}",
            change.at_ms - crate::sim::moonpool::clock::WALL_EPOCH_MS,
            change.domain,
            change.op,
            change.path,
            if change.answered {
                ""
            } else {
                " (response lost)"
            }
        )
    })
}

/// The kind of a finding: what stands before its first colon.
pub(super) fn kind_of(finding: &str) -> &str {
    finding.split(':').next().unwrap_or(finding)
}
