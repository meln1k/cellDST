// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The extras that change a run's world as it goes: the operator who loses
//! an owner record (`lost-record`) and the one who stops nodes gracefully
//! (`drain`). Each draws from a stream of its own, seeded from the run's
//! seed, so a run without it draws the faults it drew before it existed.

use super::*;

/// How long an owner record must have stood before the lost-record extra
/// deletes it.
const LOST_RECORD_MIN_AGE_MS: i64 = 10_000;

/// The drain extra: an operator stops nodes gracefully, as a rolling
/// restart or a scale-down does with SIGTERM. Each stopped node drains,
/// hands its cells to its peers and exits (`node::graceful_stop`), and
/// its supervisor starts it again. Two stops can overlap, which the
/// fleet's drain token serializes. It draws from a stream of its own.
pub(super) struct Roller {
    rng: rand::rngs::StdRng,
    /// When each stop still to come begins, the last first.
    stops: Vec<u64>,
}

/// The lost-record extra: someone outside the fleet deletes a cell's owner
/// record, as a lifecycle rule or a cleanup can. celld repairs it itself
/// (`read_owner_for_claim`); nobody else writes the record again. It draws
/// from a stream of its own, so the run's faults are the ones the seed
/// draws without it.
pub(super) struct Operator {
    rng: rand::rngs::StdRng,
    /// When the record goes, until it has.
    lose_at: Option<u64>,
}

pub(super) fn record_key(cell: &str) -> String {
    format!("cells/{cell}/own.json")
}

impl Roller {
    /// The stops of `seed`'s run.
    pub(super) fn new(seed: u64) -> Self {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0xd4a1_4e11);
        // One to three stops while the clients run. Half the runs with
        // more than one put two of them a moment apart.
        let mut stops: Vec<u64> = (0..rng.gen_range(1..=3))
            .map(|_| rng.gen_range(4_000..RUN_MS - 6_000))
            .collect();
        if stops.len() > 1 && rng.gen_bool(0.5) {
            stops[1] = stops[0] + rng.gen_range(0..400);
        }
        stops.sort_by(|left, right| right.cmp(left));
        Roller { rng, stops }
    }

    /// How long a stopped node's supervisor waits to start it again.
    pub(super) fn restart_delay(&mut self) -> u64 {
        self.rng.gen_range(500..3_000)
    }
}

impl Operator {
    /// The loss of `seed`'s run.
    pub(super) fn new(seed: u64) -> Self {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0x0be7_a702);
        let lose_at = rng.gen_range(5_000..25_000);
        Operator {
            rng,
            lose_at: Some(lose_at),
        }
    }
}

impl Fleet {
    /// One step of the drain extra: begin each stop that is due.
    pub(super) fn roll(&mut self) {
        let Some(mut roller) = self.roller.take() else {
            return;
        };
        while roller
            .stops
            .last()
            .is_some_and(|at| *at <= self.sim.now_ms())
        {
            roller.stops.pop();
            // Mostly a node that runs cells, which has something to hand
            // off.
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
            let name = if !owners.is_empty() && roller.rng.gen_bool(0.75) {
                owners[roller.rng.gen_range(0..owners.len())]
            } else {
                NODES[roller.rng.gen_range(0..NODES.len())]
            };
            match self.node(name) {
                // `main` takes SIGTERM only once it has recovered its
                // predecessor's log and installed its lease; before that
                // the signal ends the process.
                Some(node) if !node.recovered.load(Ordering::SeqCst) => {
                    self.kill(name, Death::Crash);
                    let after = roller.rng.gen_range(500..3_000);
                    self.note(format!(
                        "operator: stops {name}, still starting; it exits at once and restarts \
                         in {after} ms"
                    ));
                    self.schedule(self.sim.now_ms() + after, Heal::Restart(name));
                }
                Some(node) if !node.app.is_draining() => {
                    // Now, not when the task first runs: a second stop
                    // drawn for this instant must find the first.
                    node.app.draining.store(true, Ordering::SeqCst);
                    node.domain
                        .spawn(graceful_stop(node.clone(), name.to_string()))
                        .detach();
                    self.note(format!("operator: stops {name} gracefully"));
                }
                Some(_) => self.note(format!("operator: {name} is already stopping")),
                None => self.note(format!("operator: {name} is down, nothing to stop")),
            }
        }
        self.roller = Some(roller);
    }

    /// What a graceful stop left behind, judged as the node exits.
    ///
    /// - **drain-stalled**: the stop ended before the core had handed every
    ///   cell off.
    /// - **drain-left-record**: the core reported itself drained while an
    ///   owner record still named the node, so that cell waits for the node
    ///   to come back or for its lease to run out. It is a
    ///   **drain-kept-record** when the core holds the cell dormant and
    ///   says it kept a record on purpose (`Probe::DormantKeptUnfolded`):
    ///   the node may hold a tail of that cell that no restore here folded,
    ///   which a peer adopting a released record would lose.
    /// - **stop-unsealed**: the drain finished and the node log did not
    ///   seal within the process deadline.
    pub(super) fn judge_stop(&mut self, name: &'static str, reason: &str, node: &StorageNode) {
        if !reason.contains("drained: true") {
            self.watched.push(format!("drain-stalled: {name} {reason}"));
            return;
        }
        if reason.contains("sealed: false") {
            self.watched.push(format!("stop-unsealed: {name} {reason}"));
        }
        let kept = {
            let tally = node.coverage.lock().unwrap();
            tally.probe(celld_logic::Probe::DormantKeptUnfolded) > 0
        };
        let handoffs = node.handoffs.lock().unwrap();
        for cell in CELLS {
            let record = (self.store.object(&record_key(cell)))
                .and_then(|record| serde_json::from_slice::<serde_json::Value>(&record).ok());
            let Some(record) = record.filter(|record| record["node"] == name) else {
                continue;
            };
            let phase = handoffs.phases.get(cell).map_or("Unknown", String::as_str);
            let kind = if kept && phase == "Dormant" {
                "drain-kept-record"
            } else {
                "drain-left-record"
            };
            self.watched.push(format!(
                "{kind}: {name} drained and exited at {} while {} was {record}; its core held \
                 the cell as {phase}",
                self.sim.now_ms(),
                record_key(cell)
            ));
        }
    }

    /// One step of the lost-record extra.
    pub(super) fn operate(&mut self) {
        let Some(operator) = self.operator.as_mut() else {
            return;
        };
        let now = self.sim.now_ms();
        let Some(lose_at) = operator.lose_at.filter(|lose_at| now >= *lose_at) else {
            return;
        };
        // Too late for the fleet to meet the loss under faults.
        if now + 5_000 >= RUN_MS {
            operator.lose_at = None;
            self.note("operator: no owner record to lose".into());
            return;
        }
        // Only a record beside LTX: celld tells a lost record from a cell
        // never claimed by the LTX under the cell's prefix, and a loss
        // before any LTX starts the cell empty, as documented. And only a
        // record unchanged for `LOST_RECORD_MIN_AGE_MS`: a lifecycle rule or
        // a cleanup deletes old objects, not one a claim wrote a moment ago
        // while a competing claim is still in flight.
        let wall_ms = asyncrt::sim::WALL_EPOCH_MS + now as i64;
        let mutations = self.store.mutations();
        let candidates: Vec<&'static str> = CELLS
            .into_iter()
            .filter(|cell| {
                let key = record_key(cell);
                let written_ms = mutations
                    .iter()
                    .rev()
                    .find(|mutation| mutation.path == key)
                    .map(|mutation| mutation.at_ms);
                self.store.object(&key).is_some()
                    && written_ms.is_some_and(|at| wall_ms - at >= LOST_RECORD_MIN_AGE_MS)
                    && !self.store.keys(&format!("cells/{cell}/ltx/")).is_empty()
            })
            .collect();
        if candidates.is_empty() {
            operator.lose_at = Some(lose_at + 1_000);
            return;
        }
        let cell = candidates[operator.rng.gen_range(0..candidates.len())];
        operator.lose_at = None;
        let key = record_key(cell);
        let record = self.store.object(&key).expect("a candidate has a record");
        self.store.outside_delete(&key, wall_ms);
        self.note(format!(
            "operator: {key} is lost; it was {}",
            String::from_utf8_lossy(&record)
        ));
    }
}
