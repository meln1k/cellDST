//! The judgment of one run: what its clients saw, what its processes
//! started and what the bucket went through, against every property.

mod checks;
mod drain;
mod restore;
mod shell;

use super::core_view::CoreView;
use super::coverage::{self, Coverage, SharedTally};
use super::options::{NodeOptions, Posture};
use super::timeline::Timeline;
use super::{heal_ms, props, CELLS, NODES, RUN_MS};
use crate::sim::io::cell_host::HostView;
use crate::sim::io::store::{Failed, Fate, Mutation, SimStore};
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

/// What the watched checks found, and how often each judged situation
/// came (`situation` in `coverage.rs`).
#[derive(Default)]
pub(super) struct Judged {
    pub(super) findings: Vec<props::Finding>,
    pub(super) situations: BTreeMap<&'static str, u64>,
}

impl Judged {
    pub(super) fn hit(&mut self, kind: &'static str, finding: String) {
        self.findings.push((kind, finding));
    }

    pub(super) fn count(&mut self, situation: &'static str) {
        self.add(situation, 1);
    }

    pub(super) fn add(&mut self, situation: &'static str, times: u64) {
        *self.situations.entry(situation).or_default() += times;
    }
}

/// Everything the checks read of one run.
pub(super) struct Input<'a> {
    pub(super) options: NodeOptions,
    /// The bucket after the run, and every change it applied.
    pub(super) store: &'a SimStore,
    pub(super) changes: &'a [(Mutation, Option<Bytes>)],
    /// Every bucket request that met a fault.
    pub(super) failed: &'a [Failed],
    pub(super) cores: &'a [CoreView],
    pub(super) timeline: &'a Timeline,
    /// The fault notes, as the trace keeps them.
    pub(super) faults: &'a [String],
    pub(super) ops: &'a [Op],
    /// Each alarm a client asked for, and every alarm the hosts ran.
    pub(super) arms: &'a [(&'static str, String, i64)],
    pub(super) fired: &'a [crate::sim::io::cell_host::Fired],
    pub(super) hosted: &'a [(String, HostView)],
    /// Each node that declared a log epoch lost, with when (`check`).
    pub(super) declared: &'a [(String, i64)],
    /// The index of each op a node answered while the owner record did not
    /// name it (`check`).
    pub(super) unowned: &'a BTreeSet<usize>,
    /// When the faults healed, and when the run ended, on the world's wall
    /// clock.
    pub(super) healed_ms: i64,
    pub(super) end_ms: i64,
}

impl Input<'_> {
    /// The lease TTL of `node`'s latest process, or the default for a node
    /// that never booted.
    pub(super) fn ttl_of(&self, node: &str) -> u64 {
        (self.cores.iter().rev())
            .find(|core| core.node == node)
            .map_or(super::node::LEASE_TTL_MS, |core| core.ttl_ms)
    }
}

/// The kinds a run with mixed TTLs may lose to the arithmetic of mixed
/// TTLs (`mixed-ttl-unsafe`).
const MIXED_TTL_UNSAFE: [&str; 6] = [
    "lost-write",
    "stale-read",
    "one-writer",
    "answer-after-repair",
    "bucket-unrestorable",
    "bucket-lost-ack",
];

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
    let bucket = props::check(
        &changes,
        &cores,
        &answers,
        &disks,
        bucket_proofs,
        options.extras,
    );
    let unowned: BTreeSet<usize> = bucket
        .unowned
        .iter()
        .map(|index| answered[*index])
        .collect();
    let wall = |ms: u64| crate::sim::moonpool::clock::WALL_EPOCH_MS + ms as i64;
    let input = Input {
        options,
        store: &store,
        changes: &changes,
        failed: &failed,
        cores: &cores,
        timeline: &timeline,
        faults: &faults,
        ops: &ops,
        arms: &arms,
        fired: &fired,
        hosted: &hosted,
        declared: &declared,
        unowned: &unowned,
        healed_ms: wall(RUN_MS),
        end_ms: (ops.iter().map(|op| op.end_ms))
            .max()
            .unwrap_or_default()
            .max(wall(RUN_MS + heal_ms())),
    };
    // What the clients saw: a stale read is the core's known bug only where
    // a wall clock was stepped (docs/testing.md); with true clocks it fails
    // the run.
    let marks: BTreeSet<String> = arms
        .iter()
        .map(|(_, value, _)| format!("{value}!"))
        .collect();
    let stepped = faults.iter().any(|fault| fault.contains("wall clock"));
    for finding in check(&ops, &declared, &unowned, &marks) {
        if finding.starts_with("declared-") || (stepped && finding.starts_with("stale-read")) {
            watched.push(finding);
        } else {
            violations.push(finding);
        }
    }
    violations.extend(one_writer_per_epoch(&cores));
    let disks_judged = bucket.disks;
    for (kind, finding) in bucket.findings {
        let line = format!("{kind}: {finding}");
        if props::ENFORCED.contains(&kind) {
            violations.push(line);
        } else {
            watched.push(line);
        }
    }
    // The watched checks, each over the whole run.
    let mut judged = Judged::default();
    handoffs(&input, &mut judged);
    alarm_checks(&input, &mut judged);
    restore::audit(&input, &mut judged);
    opened_without_ack(&input, &mut judged);
    log_degraded(&input, &mut judged);
    actor_panics(&input, &mut judged);
    props::lease::check(&input, &mut judged);
    props::recovery::check(&input, &mut judged);
    props::wake::check(&input, &mut judged);
    props::ltx_chain::check(&input, &mut judged);
    props::wake::uncollected(&input, &mut judged);
    shell::check(&input, &mut judged);
    op_bounds(&input, &mut judged);
    drain::left_unserved(&input, &mut judged);
    drain::grace_work(&input, &mut judged);
    drain::grace_kills(&input, &mut judged);
    dup_landings(&input, &mut judged);
    judged.add("alarm-fired", fired.len() as u64);
    watched.extend((judged.findings.iter()).map(|(kind, finding)| format!("{kind}: {finding}")));
    // The mixed-ttl extra: a loss in a run whose nodes' TTLs differ is the
    // arithmetic of mixed TTLs (`mixed-ttl-fleet-safe`).
    let ttls: BTreeSet<u64> = cores.iter().map(|core| core.ttl_ms).collect();
    if ttls.len() > 1 {
        judged.count("mixed-ttl-run");
        let mixed: Vec<String> = (violations.iter().chain(&watched))
            .filter(|finding| MIXED_TTL_UNSAFE.contains(&kind_of(finding)))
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
        let kind = failed.fate.coverage_name();
        *faults_seen.entry(kind.to_string()).or_default() += 1;
    }
    for (name, times) in faults_seen.into_iter().filter(|(_, times)| *times > 0) {
        coverage.insert(("fault", name), times);
    }
    for name in coverage::enabled_faults(options) {
        coverage.insert(("fault-enabled", name.to_string()), 1);
    }
    for (name, times) in (judged.situations.into_iter()).filter(|(_, times)| *times > 0) {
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

/// claim-while-draining (a draining node acquires nothing it does not
/// hold already), and the handoff and drain-token checks over the bucket
/// (`props::handoffs`, `props::drain_token`).
fn handoffs(input: &Input<'_>, judged: &mut Judged) {
    for core in input.cores {
        let (process, handoffs) = (&core.process, core.handoffs.lock().unwrap());
        for claim in &handoffs.claims_while_draining {
            judged.hit(
                "claim-while-draining",
                format!("{process} claimed {claim} after its drain began"),
            );
        }
        props::handoffs(input.changes, process, &handoffs.adoptions, judged);
    }
    props::drain_token(input.changes, judged);
}

/// log-degraded-at-end: once the faults heal, a fleet node's log is open
/// over an ensemble again; one that is not acknowledges at the bucket's
/// latency.
fn log_degraded(input: &Input<'_>, judged: &mut Judged) {
    if input.options.posture != Posture::Fleet {
        return;
    }
    let departed = |name: &str| (input.timeline.departures.iter()).any(|(node, _)| node == name);
    for name in NODES.into_iter().filter(|name| !departed(name)) {
        let lease = input.store.object(&format!("nodes/{name}.json"));
        let log = lease
            .and_then(|lease| serde_json::from_slice::<serde_json::Value>(&lease).ok())
            .map(|lease| lease["log"].clone())
            .unwrap_or_default();
        let open = log["state"] == "open"
            && log["ensemble"]
                .as_array()
                .is_some_and(|members| !members.is_empty());
        if !open {
            judged.hit(
                "log-degraded-at-end",
                format!("{name}'s log is {log} {} ms after healing", heal_ms()),
            );
        }
    }
}

/// actor-panic: a panic in the actor is a bug wherever it is; the core's
/// known ones are `State::validate` invariants (docs/testing.md).
fn actor_panics(input: &Input<'_>, judged: &mut Judged) {
    for fault in input.faults {
        if fault.contains(crate::node_boot::ACTOR_PANICKED) {
            judged.hit("actor-panic", fault.clone());
        }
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

/// The `dup` extra's late copies that landed (`dup-landed`), and how many
/// of them landed after another write of their key since the request they
/// copy was sent (`dup-over-newer-write`).
fn dup_landings(input: &Input<'_>, judged: &mut Judged) {
    let dups: Vec<&Failed> = (input.failed.iter())
        .filter(|failed| failed.fate == Fate::Duplicate)
        .collect();
    let over_newer = (dups.iter())
        .filter(|dup| {
            (input.changes.iter()).any(|(change, _)| {
                change.path == dup.path
                    && change.at_ms > dup.sent_ms
                    && change.at_ms < dup.at_ms
                    && change.domain != dup.domain
            })
        })
        .count();
    judged.add("dup-landed", dups.len() as u64);
    judged.add("dup-over-newer-write", over_newer as u64);
}

/// The kind of a finding: what stands before its first colon.
pub(super) fn kind_of(finding: &str) -> &str {
    finding.split(':').next().unwrap_or(finding)
}
