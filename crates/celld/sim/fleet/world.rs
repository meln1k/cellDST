// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A fleet of storage nodes under faults, its clients, and the checks on
//! what the clients saw.
//!
//! Three nodes share one bucket, and each keeps its cells on its own disk.
//! Clients outside every node append to and read a few cells through
//! whichever node they pick, and follow a redirect to the owner. While they
//! run, the seed draws faults, most of them on a node that runs cells: a
//! process crash, a power loss, a machine that returns with an empty disk,
//! a pause long or short against the lease, a partition from the bucket, a
//! wall-clock step, and throughout, failed, lost and slow store requests.
//! A dead node comes back on its disk after a while, and a node that fences
//! itself exits and is restarted, as a supervisor would. Then every fault
//! heals, and every node must serve every cell.
//!
//! The checks:
//!
//! - **lost-write**: a read that began after a write was acknowledged
//!   holds that write.
//! - **fork**: any two reads of a cell agree, one a prefix of the other,
//!   and no read holds a value twice or one nobody wrote.
//! - **one-writer**: no two processes start a runtime for one cell at one
//!   epoch.
//! - **liveness**: once the faults heal, each node serves each cell.
//!
//! Each `Mutation` plants a bug that one of these must catch.
//!
//! An extra (`Extras`) adds to what a run generates. With `lost-record`,
//! someone outside the fleet deletes an owner record, and celld repairs it. With `drain`, an operator stops nodes gracefully, and each
//! hands its cells to its peers before it exits (`Roller`).

use super::coverage::{self, Coverage, SharedTally};
use super::node::{
    graceful_stop, serve, start_storage_node, Directory, Extras, Handoffs, NodeOptions, Posture,
    Runtimes, Served, StorageNode, STOPPED,
};
use super::props;
use super::History;
use crate::asyncrt::{self, sim::Simulation};
use crate::sim::io::{disk::SimDisk, store::SimStore, store::StoreFaults};
use rand::{Rng as _, SeedableRng as _};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod checks;
mod extras;
mod sweep;
#[cfg(test)]
mod tests;

use checks::{alarm_checks, check, one_writer_per_epoch};
use extras::{Operator, Roller};

const NODES: [&str; 3] = ["n0", "n1", "n2"];
const CELLS: [&str; 6] = ["do:c0", "do:c1", "do:c2", "do:c3", "do:c4", "do:c5"];
const CLIENTS: usize = 8;
/// Virtual time with clients and faults, then with neither.
const RUN_MS: u64 = 40_000;
/// Twice the shell's longest wait: a boot whose third recovery attempt
/// failed backs off three lease TTLs (30 s here), and a stale recovery
/// claim and the log's maintenance tick are 30 s too. With 30 s healed, 56
/// of 994,000 seeds failed liveness on a node still in that backoff.
const HEAL_MS: u64 = 60_000;

/// How long the fleet runs healed before the liveness check.
/// `CELLD_SIM_HEAL_MS` changes it, to tell a node that is slow to come back
/// from one that never does.
fn heal_ms() -> u64 {
    std::env::var("CELLD_SIM_HEAL_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(HEAL_MS)
}

/// A planted bug the checks must catch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mutation {
    /// The output gate releases an answer before its durability proof.
    EarlyAck,
    /// The bucket's compare-and-swap writes apply whatever the tag.
    BlindCas,
    /// A node reads each owner record as it last wrote it, so the output
    /// gate's ownership read confirms an epoch the node no longer holds.
    UnverifiedAck,
    /// The listing that tells a lost owner record from a cell never
    /// claimed finds no LTX.
    HideLtx,
    /// A peer acknowledges a handoff without acquiring the cell.
    EagerHandoffAck,
    /// An alarm handler consumes its alarm and writes nothing.
    SilentAlarm,
    /// The repair of a lost record releases the cell at the newest epoch
    /// with LTX, so a later claim can run an epoch that ran before.
    UngappedRepair,
}

/// One operation as its client saw it, timed on the simulation's clock.
#[derive(Clone, Debug)]
struct Op {
    cell: &'static str,
    /// The value appended, for a write.
    write: Option<String>,
    start_ms: i64,
    end_ms: i64,
    /// The answer: `Ok` with the log for a read, `Ok` with nothing for a
    /// write, the failure otherwise.
    result: Result<Option<Vec<String>>, String>,
    /// The node and the epoch that answered.
    served: Option<(String, u64)>,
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
}

struct Fleet {
    sim: Simulation,
    store: SimStore,
    history: History,
    directory: Directory,
    disks: BTreeMap<&'static str, SimDisk>,
    mutation: Option<Mutation>,
    options: NodeOptions,
    rng: rand::rngs::StdRng,
    /// The faults still to heal, by when, in the order they were drawn.
    agenda: BTreeMap<(u64, usize), Heal>,
    drawn: usize,
    /// Every process started, by node and incarnation, with the runtimes
    /// it started.
    processes: Vec<(String, Runtimes)>,
    /// What each process started reached.
    tallies: Vec<SharedTally>,
    faults: Vec<String>,
    /// The lost-record extra, when the run has it.
    operator: Option<Operator>,
    /// The drain extra, when the run has it.
    roller: Option<Roller>,
    /// What each process did to hand its cells off, beside `processes`.
    handoffs: Vec<Handoffs>,
    /// Each process's cell host, beside `processes`, for the alarms it ran.
    hosts: Vec<crate::sim::io::cell_host::SimCellHost>,
    /// Hits of watched properties found while the run went on.
    watched: Vec<String>,
}

/// How a node dies.
#[derive(Clone, Copy, Debug)]
enum Death {
    /// The process: its disk stays as it was.
    Crash,
    /// The machine: its disk keeps only what was synced.
    PowerLoss,
    /// The machine, which comes back with an empty disk, so only the
    /// bucket remembers its cells.
    Wipe,
}

/// A fault that ends later, and how.
#[derive(Clone, Copy, Debug)]
enum Heal {
    Restart(&'static str),
    Resume(&'static str),
    Reconnect(&'static str),
}

impl Fleet {
    fn note(&mut self, fault: String) {
        self.faults.push(format!("@{} {fault}", self.sim.now_ms()));
    }

    fn start(&mut self, name: &'static str) {
        let node = start_storage_node(
            &self.sim,
            name,
            &self.store,
            &self.disks[name],
            &self.history,
            &self.directory,
            self.options,
        );
        let incarnation = self
            .processes
            .iter()
            .filter(|(process, _)| process.split('#').next() == Some(name))
            .count();
        self.processes
            .push((format!("{name}#{incarnation}"), node.runtimes.clone()));
        self.tallies.push(node.coverage.clone());
        self.handoffs.push(node.handoffs.clone());
        self.hosts
            .push((node.app.scripted_activity_host.clone()).expect("a storage node has a host"));
        if self.mutation == Some(Mutation::EarlyAck) {
            node.app
                .scripted_activity_host
                .as_ref()
                .expect("a storage node has a host")
                .set_ack_before_proof(true);
        }
        self.directory
            .lock()
            .unwrap()
            .insert(name.to_string(), node);
    }

    /// Kill `name` by `death`. Returns whether it was alive.
    fn kill(&mut self, name: &'static str, death: Death) -> bool {
        let Some(node) = self.directory.lock().unwrap().remove(name) else {
            return false;
        };
        let disk = &self.disks[name];
        match death {
            Death::Crash => disk.crash(),
            Death::PowerLoss => disk.power_loss(),
            Death::Wipe => disk.wipe(),
        }
        node.domain.crash();
        true
    }

    fn node(&self, name: &str) -> Option<StorageNode> {
        self.directory.lock().unwrap().get(name).cloned()
    }

    fn schedule(&mut self, at: u64, heal: Heal) {
        self.drawn += 1;
        self.agenda.insert((at, self.drawn), heal);
    }

    /// Run until `until`, reaping each node that exits and healing each
    /// fault as it comes due. A supervisor starts a node that exited again
    /// on its own disk, as systemd would.
    fn advance_to(&mut self, until: u64) {
        while self.sim.now_ms() < until {
            let due = self.agenda.keys().next().map_or(u64::MAX, |(at, _)| *at);
            let next = (self.sim.now_ms() + 100).min(due).min(until);
            self.sim.run_for(next - self.sim.now_ms());
            let exited: Vec<(&'static str, String)> = NODES
                .into_iter()
                .filter_map(|name| Some((name, self.node(name)?.exited.lock().unwrap().clone()?)))
                .collect();
            for (name, reason) in exited {
                if let Some(node) = self.node(name).filter(|_| reason.starts_with(STOPPED)) {
                    self.judge_stop(name, &reason, &node);
                }
                self.kill(name, Death::Crash);
                // A stop is an extra's doing, so its restart draws from
                // the extra's stream.
                let stopped = reason.starts_with(STOPPED);
                let after = match &mut self.roller {
                    Some(roller) if stopped => roller.restart_delay(),
                    _ => self.rng.gen_range(500..3_000),
                };
                self.note(format!(
                    "{name} exited: {reason}; the supervisor restarts it in {after} ms"
                ));
                self.schedule(self.sim.now_ms() + after, Heal::Restart(name));
            }
            while let Some(entry) = self.agenda.first_entry() {
                if entry.key().0 > self.sim.now_ms() {
                    break;
                }
                let heal = entry.remove();
                self.heal(heal);
            }
            self.operate();
            self.roll();
        }
    }

    /// Heal every fault now.
    fn heal_all(&mut self) {
        for heal in std::mem::take(&mut self.agenda).into_values() {
            self.heal(heal);
        }
    }

    fn heal(&mut self, heal: Heal) {
        match heal {
            Heal::Restart(name) => {
                if self.node(name).is_none() {
                    self.start(name);
                    self.note(format!("restart {name}"));
                }
            }
            Heal::Resume(name) => {
                if let Some(node) = self.node(name) {
                    node.domain.set_paused(false);
                    self.note(format!("resume {name}"));
                }
            }
            Heal::Reconnect(name) => {
                self.store.set_partitioned(name, false);
                self.note(format!("reconnect {name}"));
            }
        }
    }

    /// Draw one fault, apply it, and schedule its healing.
    fn inject(&mut self) {
        if let Some((at, heal)) = self.draw() {
            self.schedule(at, heal);
        }
    }

    fn draw(&mut self) -> Option<(u64, Heal)> {
        // An adversary strikes where it hurts: most faults land on a node
        // that runs cells.
        let owners: Vec<&'static str> = NODES
            .into_iter()
            .filter(|name| {
                self.node(name).is_some_and(|node| {
                    let host = node.app.scripted_activity_host.as_ref();
                    !host
                        .expect("a storage node has a host")
                        .resident_cells()
                        .is_empty()
                })
            })
            .collect();
        let name = if !owners.is_empty() && self.rng.gen_bool(0.75) {
            owners[self.rng.gen_range(0..owners.len())]
        } else {
            NODES[self.rng.gen_range(0..NODES.len())]
        };
        // Shorter and longer than the 10 s lease, so some faults move
        // ownership and some do not.
        let lasts = self.rng.gen_range(1_000..15_000);
        let until = self.sim.now_ms() + lasts;
        match self.rng.gen_range(0..5) {
            0 | 1 => {
                let death = [Death::Crash, Death::PowerLoss, Death::Wipe][self.rng.gen_range(0..3)];
                if !self.kill(name, death) {
                    return None;
                }
                self.note(format!("{death:?} {name} for {lasts} ms"));
                Some((until, Heal::Restart(name)))
            }
            2 => {
                let node = self.node(name)?;
                node.domain.set_paused(true);
                self.note(format!("pause {name} for {lasts} ms"));
                Some((until, Heal::Resume(name)))
            }
            3 => {
                self.store.set_partitioned(name, true);
                self.note(format!("partition {name} for {lasts} ms"));
                Some((until, Heal::Reconnect(name)))
            }
            _ => {
                let node = self.node(name)?;
                let step = self.rng.gen_range(-2_000..2_000);
                node.domain.step_wall_clock(step);
                self.note(format!("step {name}'s wall clock by {step} ms"));
                None
            }
        }
    }
}

/// One request from a client: travel to `node`, have it served there, and
/// follow redirects to the owner. An answer comes with the node and the
/// epoch that gave it.
async fn request(
    directory: &Directory,
    mut node: String,
    cell: &str,
    method: &'static str,
    body: &str,
) -> Result<(String, String, u64), String> {
    let mut rng = asyncrt::rng("network");
    for hop in 0..3 {
        asyncrt::sleep(Duration::from_millis(rng.gen_range(1..5))).await;
        let Some(target) = directory.lock().unwrap().get(&node).cloned() else {
            return Err(format!("{node} is unreachable"));
        };
        let (app, cell, body) = (target.app.clone(), cell.to_string(), body.to_string());
        // The request runs on the node, so it dies with the node.
        let served = target.domain.spawn(async move {
            // The node the client picked takes the request on its public
            // listener, which a draining node has closed. A redirect stands
            // for that node's forward to the owner, a peer request, and a
            // draining node keeps serving its peers.
            let _admitted = match (hop, app.admit_public()) {
                (0, None) => return Served::Failed("draining".into()),
                (0, admitted) => admitted,
                (_, admitted) => {
                    drop(admitted);
                    None
                }
            };
            serve(&app, &cell, method, &body).await
        });
        let served = asyncrt::timeout(Duration::from_secs(10), served).await;
        asyncrt::sleep(Duration::from_millis(rng.gen_range(1..5))).await;
        match served {
            Ok(Ok(Served::Answer(answer, epoch))) => return Ok((answer, node, epoch)),
            Ok(Ok(Served::Elsewhere(owner))) => node = owner,
            Ok(Ok(Served::Failed(error))) => return Err(error),
            Ok(Err(_)) => return Err(format!("{node} died mid-request")),
            Err(_) => return Err(format!("{node} timed out")),
        }
    }
    Err("too many redirects".into())
}

fn log_of(answer: &str) -> Vec<String> {
    answer
        .split(',')
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect()
}

/// Each alarm a client asked for: the cell, the value of the write that
/// arms it, and when it is due, on the simulation's wall clock.
type Arms = Arc<Mutex<Vec<(&'static str, String, i64)>>>;

/// A client: think, pick a cell and a node, append or read, record it.
/// With `arms`, a fifth of its writes also arm the cell's alarm, for up to
/// eight seconds later; those draws come from a stream of their own. With
/// `far` too, a tenth of the arms are due past year 9999, from another.
async fn client(
    index: usize,
    directory: Directory,
    ops: Arc<Mutex<Vec<Op>>>,
    stop: Arc<AtomicBool>,
    arms: Option<Arms>,
    far: bool,
) {
    let mut rng = asyncrt::rng("client");
    let mut alarm_rng = arms.as_ref().map(|_| asyncrt::rng("client-alarm"));
    let mut far_rng = (arms.is_some() && far).then(|| asyncrt::rng("client-far-alarm"));
    let mut writes = 0;
    while !stop.load(Ordering::SeqCst) {
        asyncrt::sleep(Duration::from_millis(rng.gen_range(20..200))).await;
        let cell = CELLS[rng.gen_range(0..CELLS.len())];
        let node = NODES[rng.gen_range(0..NODES.len())].to_string();
        let write = rng.gen_bool(0.7).then(|| {
            writes += 1;
            format!("k{index}.{writes}")
        });
        let start_ms = asyncrt::sim::world_wall_ms();
        let mut arm_at = match (&write, &mut alarm_rng) {
            (Some(_), Some(alarm_rng)) => alarm_rng
                .gen_bool(0.2)
                .then(|| start_ms + alarm_rng.gen_range(500..8_000)),
            _ => None,
        };
        // The first minute of year 10000 and the largest JavaScript `Date`.
        if let (Some(at_ms), Some(far_rng)) = (&mut arm_at, &mut far_rng) {
            if far_rng.gen_bool(0.1) {
                *at_ms = [253_402_300_800_000, 8_640_000_000_000_000][far_rng.gen_range(0..2)];
            }
        }
        let (method, body) = match (&write, arm_at) {
            (Some(value), Some(at_ms)) => ("PUT", format!("{value}@{at_ms}")),
            (Some(value), None) => ("POST", value.clone()),
            (None, _) => ("GET", String::new()),
        };
        if let (Some(arms), Some(value), Some(at_ms)) = (&arms, &write, arm_at) {
            arms.lock().unwrap().push((cell, value.clone(), at_ms));
        }
        let answered = request(&directory, node, cell, method, &body).await;
        let served = answered
            .as_ref()
            .ok()
            .map(|(_, node, epoch)| (node.clone(), *epoch));
        let result = answered.map(|(answer, _, _)| write.is_none().then(|| log_of(&answer)));
        ops.lock().unwrap().push(Op {
            cell,
            write,
            start_ms,
            end_ms: asyncrt::sim::world_wall_ms(),
            result,
            served,
        });
    }
}

/// Run the fleet for `seed` on bucket proofs, with `mutation` planted, and
/// check it.
pub(super) fn run(seed: u64, mutation: Option<Mutation>) -> FleetRun {
    run_in(seed, mutation, Posture::Bucket.into())
}

/// Run the fleet for `seed` with nodes configured by `options`, with
/// `mutation` planted, and check it.
pub(super) fn run_in(seed: u64, mutation: Option<Mutation>, options: NodeOptions) -> FleetRun {
    let options = NodeOptions {
        planted: mutation,
        ..options
    };
    let sim = Simulation::new(seed);
    let store = SimStore::new(StoreFaults {
        latency_ms: 5..40,
        unavailable_per_mille: 5,
        lost_response_per_mille: 5,
        slow_per_mille: 20,
    });
    store.set_blind_writes(mutation == Some(Mutation::BlindCas));
    store.set_hide_ltx(mutation == Some(Mutation::HideLtx));
    store.set_stale_owner_reads(mutation == Some(Mutation::UnverifiedAck));
    let mut fleet = Fleet {
        operator: options.extras.lost_record.then(|| Operator::new(seed)),
        roller: options.extras.drain.then(|| Roller::new(seed)),
        handoffs: Vec::new(),
        hosts: Vec::new(),
        watched: Vec::new(),
        rng: rand::rngs::StdRng::seed_from_u64(seed ^ 0x5eed_f1ee7),
        agenda: BTreeMap::new(),
        drawn: 0,
        processes: Vec::new(),
        tallies: Vec::new(),
        sim: sim.clone(),
        store,
        history: History::default(),
        directory: Directory::default(),
        disks: NODES.iter().map(|name| (*name, SimDisk::new())).collect(),
        mutation,
        options,
        faults: Vec::new(),
    };
    for name in NODES {
        fleet.start(name);
    }

    let ops = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let arms = options.extras.alarms.then(Arms::default);
    for index in 0..CLIENTS {
        sim.domain(&format!("client{index}"))
            .spawn(client(
                index,
                fleet.directory.clone(),
                ops.clone(),
                stop.clone(),
                arms.clone(),
                options.extras.far_alarms,
            ))
            .detach();
    }

    while sim.now_ms() < RUN_MS {
        let next_fault = sim.now_ms() + fleet.rng.gen_range(2_000..6_000);
        fleet.advance_to(next_fault.min(RUN_MS));
        if sim.now_ms() < RUN_MS {
            fleet.inject();
        }
    }

    // Heal everything, let the clients stop, and let ownership settle.
    stop.store(true, Ordering::SeqCst);
    fleet.heal_all();
    fleet.store.set_faults(StoreFaults::default());
    fleet.note("every fault healed".into());
    fleet.advance_to(RUN_MS + heal_ms());

    // Liveness: every node serves every cell.
    let mut violations = Vec::new();
    let checker = sim.domain("checker");
    for name in NODES {
        for cell in CELLS {
            let directory = fleet.directory.clone();
            let start_ms = checker.enter(asyncrt::sim::world_wall_ms);
            let served = sim.block_on(&checker, async move {
                let deadline = asyncrt::mono_ms() + 20_000;
                loop {
                    let answer = request(&directory, name.to_string(), cell, "GET", "").await;
                    if answer.is_ok() || asyncrt::mono_ms() >= deadline {
                        return answer;
                    }
                    asyncrt::sleep(Duration::from_millis(500)).await;
                }
            });
            match &served {
                Ok(_) => {}
                Err(error) => violations.push(format!(
                    "liveness: {name} never served {cell} after healing: {error}"
                )),
            }
            ops.lock().unwrap().push(Op {
                cell,
                write: None,
                start_ms,
                end_ms: checker.enter(asyncrt::sim::world_wall_ms),
                served: served
                    .as_ref()
                    .ok()
                    .map(|(_, node, epoch)| (node.clone(), *epoch)),
                result: served.map(|(answer, _, _)| Some(log_of(&answer))),
            });
        }
    }

    let ops = ops.lock().unwrap().clone();
    let changes = fleet.store.mutations_with_bodies();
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
    let judged = props::check(&changes, &fleet.processes, &answers, bucket_proofs);
    let unowned: BTreeSet<usize> = judged
        .unowned
        .iter()
        .map(|index| answered[*index])
        .collect();
    // A stale read is the core's known bug only where a wall clock was
    // stepped (docs/testing.md); with true clocks it fails the run.
    let stepped = fleet
        .faults
        .iter()
        .any(|fault| fault.contains("wall clock"));
    let mut watched = std::mem::take(&mut fleet.watched);
    for ((process, _), handoffs) in fleet.processes.iter().zip(&fleet.handoffs) {
        let handoffs = handoffs.lock().unwrap();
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
    let arms = arms
        .map(|arms| arms.lock().unwrap().clone())
        .unwrap_or_default();
    let marks: BTreeSet<String> = arms
        .iter()
        .map(|(_, value, _)| format!("{value}!"))
        .collect();
    let fired: Vec<_> = fleet.hosts.iter().flat_map(|host| host.fired()).collect();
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
            let lease = fleet.store.object(&format!("nodes/{name}.json"));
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
    for fault in &fleet.faults {
        if fault.contains(super::node::ACTOR_PANICKED) {
            watched.push(format!("actor-panic: {fault}"));
        }
    }
    violations.extend(one_writer_per_epoch(&fleet.processes));
    for (kind, finding) in judged.findings {
        let line = format!("{kind}: {finding}");
        if props::ENFORCED.contains(&kind) {
            violations.push(line);
        } else {
            watched.push(line);
        }
    }
    let coverage = coverage::of_run(
        &fleet.tallies,
        (changes.iter()).map(|(change, _)| (change.op, change.path.as_str())),
    );
    let mut trace = fleet.faults.clone();
    trace.extend(ops.iter().map(|op| format!("{op:?}")));
    trace.extend(fleet.history.lock().unwrap().iter().cloned());
    // Every change the bucket applied, with the records that decide
    // ownership and the node logs in full.
    for (change, body) in changes {
        let record = change.path.ends_with("/own.json")
            || change.path.ends_with(".loss.json")
            || change.path.starts_with("nodes/");
        let body = match body {
            Some(body) if record => {
                let wire = serde_json::from_slice::<serde_json::Value>(&body).unwrap_or_default();
                match wire.get("log") {
                    Some(log) => format!(
                        " expires_ms {} generation {:.8} log {log}",
                        wire["expires_ms"],
                        wire["ownership_index_generation"]
                            .as_str()
                            .unwrap_or_default()
                    ),
                    None if change.path.starts_with("nodes/") => format!(
                        " expires_ms {} generation {:.8}",
                        wire["expires_ms"],
                        wire["ownership_index_generation"]
                            .as_str()
                            .unwrap_or_default()
                    ),
                    None => format!(" {wire}"),
                }
            }
            Some(body) => format!(" {} bytes", body.len()),
            None => String::new(),
        };
        trace.push(format!(
            "bucket @{} {} {} {}{body}{}",
            change.at_ms - asyncrt::sim::WALL_EPOCH_MS,
            change.domain,
            change.op,
            change.path,
            if change.answered {
                ""
            } else {
                " (response lost)"
            }
        ));
    }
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
        faults: fleet.faults,
        trace,
        coverage,
        losses,
    }
}

/// The kind of a finding: what stands before its first colon.
fn kind_of(finding: &str) -> &str {
    finding.split(':').next().unwrap_or(finding)
}
