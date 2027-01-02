//! The judgment of one run: what its clients saw, what its processes
//! started and what the bucket went through, against every property.

mod checks;
mod restore;
mod shell;

use super::core_view::CoreView;
use super::coverage::{self, Coverage, SharedTally};
use super::options::{NodeOptions, Posture};
use super::timeline::Timeline;
use super::{heal_ms, props, shutdown, CELLS, NODES, RUN_MS};
use crate::sim::io::cell_host::HostView;
use crate::sim::io::store::{Failed, Mutation, SimStore};
use bytes::Bytes;
use checks::{alarm_checks, check, one_writer_per_epoch, op_bounds, opened_without_ack};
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
    /// When the faults and processes came and went.
    pub(super) timeline: Timeline,
    /// Every bucket request that met a fault.
    pub(super) failed: Vec<Failed>,
    /// Each fault kind's injections, as the run counted them.
    pub(super) fault_tally: BTreeMap<String, u64>,
    /// Every process's cell host, by process.
    pub(super) hosted: Vec<(String, HostView)>,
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
        timeline,
        failed,
        fault_tally,
        hosted,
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
    // The bucket alone, restored once the run is over (`restore.rs`).
    let restored = restore::audit(&store, &ops, &declared, &unowned, options);
    watched.extend(restored.findings);
    let (opened, starts_judged) = opened_without_ack(&ops, &hosted, &declared, &unowned);
    watched.extend(opened);
    // Once the faults heal, a fleet node's log is open over an ensemble
    // again; one that is not acknowledges at the bucket's latency.
    if options.posture == Posture::Fleet {
        let departed = |name: &str| (timeline.departures.iter()).any(|(node, _)| node == name);
        for name in NODES.into_iter().filter(|name| !departed(name)) {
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
    // The checks over the run's records of time (`timeline.rs`) and of
    // faulted requests, all watched.
    let mut situations: BTreeMap<&'static str, u64> = BTreeMap::new();
    let leases = props::lease::check(&changes, &cores, &timeline, &failed, &|node| {
        super::node::ttl_of(&options, node)
    });
    situations.insert("lease-delete", leases.deletes);
    situations.insert("renewal-judged", leases.renewals_judged);
    situations.insert("renewal-after-back-step", leases.after_back_step);
    situations.insert("lease-cas-ambiguous-applied", leases.ambiguous_applied);
    let recoveries = props::recovery::check(&changes);
    situations.insert("recovery-claim-taken-over", recoveries.taken_over);
    situations.insert("foreign-epoch-ltx-put", recoveries.foreign_puts);
    let (wake_findings, wake_deletes) = props::wake::check(&changes);
    situations.insert("wake-entry-delete", wake_deletes);
    let (chain_findings, l1_judged) = props::ltx_chain::check(&changes);
    situations.insert("l1-judged", l1_judged);
    for (kind, finding) in (leases.findings.into_iter())
        .chain(recoveries.findings)
        .chain(wake_findings)
        .chain(chain_findings)
    {
        watched.push(format!("{kind}: {finding}"));
    }
    situations.insert("alarm-fired", fired.len() as u64);
    let (dups, over_newer) = dup_landings(&changes, &failed);
    situations.insert("dup-landed", dups);
    situations.insert("dup-over-newer-write", over_newer);
    situations.insert("bucket-restore-judged", restored.judged);
    situations.insert("start-judged-against-acks", starts_judged);
    situations.insert("bucket-restore-after-gc", restored.after_gc);
    situations.insert(
        "paged-page-from-earlier-object",
        restored.paged_from_earlier,
    );
    let wall = |ms: u64| crate::sim::moonpool::clock::WALL_EPOCH_MS + ms as i64;
    let run_end_ms = (ops.iter().map(|op| op.end_ms))
        .max()
        .unwrap_or_default()
        .max(wall(RUN_MS + heal_ms()));
    let collected = props::wake::uncollected(
        &changes,
        super::node::WAKER_TICK_MS as i64,
        run_end_ms,
        &failed,
    );
    situations.insert("wake-obsolete-collected", collected.late_deletes);
    situations.insert("wake-entry-judged-at-end", collected.judged);
    watched.extend(
        (collected.findings.into_iter()).map(|(kind, finding)| format!("{kind}: {finding}")),
    );
    // What the shell decided outside its core, and what its listeners
    // answered (`shell.rs`).
    let shell = shell::check(&shell::Input {
        cores: &cores,
        timeline: &timeline,
        changes: &changes,
        failed: &failed,
        options,
        healed_ms: wall(RUN_MS),
        end_ms: run_end_ms,
    });
    for (kind, finding) in shell.findings {
        watched.push(format!("{kind}: {finding}"));
    }
    situations.extend(shell.situations);
    let (bounds, healed) = op_bounds(&ops, &timeline, &failed, wall(RUN_MS), run_end_ms);
    watched.extend(bounds);
    situations.insert("op-judged-healed", healed);
    let (unserved, left_judged) = shutdown::left_unserved(&timeline, &changes, &ops);
    watched.extend(unserved);
    situations.insert("left-record-judged", left_judged);
    let (cut, ran_over, cut_after_grace) = shutdown::grace_work(&timeline, &hosted, &cores);
    watched.extend(cut);
    situations.insert("grace-ended-with-work", ran_over);
    situations.insert("grace-cut-long-work", cut_after_grace);
    let (cut_at_end, past_deadline) =
        shutdown::grace_kills(&timeline, options.extras.drain_grace_ms);
    situations.insert("stop-cut-by-chaos-end", cut_at_end);
    situations.insert("stop-killed-past-deadline", past_deadline);
    // The mixed-ttl extra: a loss in a run whose nodes' TTLs differ is the
    // arithmetic of mixed TTLs (`mixed-ttl-fleet-safe`).
    let ttls: BTreeSet<u64> = NODES
        .iter()
        .map(|node| super::node::ttl_of(&options, node))
        .collect();
    if ttls.len() > 1 {
        situations.insert("mixed-ttl-run", 1);
        let unsafe_kinds = [
            "lost-write",
            "stale-read",
            "one-writer",
            "answer-after-repair",
            "bucket-unrestorable",
            "bucket-lost-ack",
        ];
        let mixed: Vec<String> = (violations.iter().chain(&watched))
            .filter(|finding| unsafe_kinds.contains(&kind_of(finding)))
            .map(|finding| format!("mixed-ttl-unsafe: ttls {ttls:?}: {finding}"))
            .collect();
        watched.extend(mixed);
    }
    let tallies: Vec<SharedTally> = cores.iter().map(|core| core.tally.clone()).collect();
    let mut coverage = coverage::of_run(
        &tallies,
        (changes.iter()).map(|(change, _)| (change.op, change.path.as_str())),
    );
    let mut faults_seen = fault_tally;
    for failed in &failed {
        let kind = match failed.fate {
            "partitioned" | "partitioned-response" => "store-partitioned",
            "hang-timeout" | "hang-late" => "store-hang",
            "slow" => "store-slow",
            "lost-response" => "store-lost-response",
            "duplicate" => "store-duplicate",
            "stall" => "store-stall",
            _ => "store-unavailable",
        };
        *faults_seen.entry(kind.to_string()).or_default() += 1;
    }
    for (name, times) in faults_seen.into_iter().filter(|(_, times)| *times > 0) {
        coverage.insert(("fault", name), times);
    }
    for name in coverage::enabled_faults(options) {
        coverage.insert(("fault-enabled", name.to_string()), 1);
    }
    for (name, times) in situations.into_iter().filter(|(_, times)| *times > 0) {
        coverage.insert(("situation", name.to_string()), times);
    }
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

/// The `dup` extra's late copies that landed, and how many of them landed
/// after another write of their key since the request they copy was sent.
fn dup_landings(changes: &[(Mutation, Option<Bytes>)], failed: &[Failed]) -> (u64, u64) {
    let dups: Vec<&Failed> = (failed.iter())
        .filter(|failed| failed.fate == "duplicate")
        .collect();
    let over_newer = (dups.iter())
        .filter(|dup| {
            (changes.iter()).any(|(change, _)| {
                change.path == dup.path
                    && change.at_ms > dup.sent_ms
                    && change.at_ms < dup.at_ms
                    && change.domain != dup.domain
            })
        })
        .count();
    (dups.len() as u64, over_newer as u64)
}

/// The kind of a finding: what stands before its first colon.
pub(super) fn kind_of(finding: &str) -> &str {
    finding.split(':').next().unwrap_or(finding)
}
