//! A run's shared state: the bundle each process and workload gets, the
//! run's configuration, and what the processes, the clients and the fault
//! injector record for the checks.

use super::audit;
use super::core_view::{CoreView, Handoffs, Runtimes};
use super::coverage::SharedTally;
use super::judge::{Op, Record};
use super::options::{Mutation, NodeOptions};
use super::History;
use crate::asyncrt::ProcessGate;
use crate::sim::io::cell_host::{HostView, SimCellHost};
use crate::sim::io::store::{SimStore, StoreFaults};
use crate::sim::moonpool::clock::MachineClock;
use moonpool_sim::{ProviderEnv, SimProviders, StateHandle, TraceQuery, WeakSimWorld};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

/// The bundle every process and workload of a run gets: moonpool's
/// simulated providers, and the world, which a node's wall clock and the
/// bucket's link read.
#[derive(Clone)]
pub(super) struct Bundle {
    pub(super) providers: SimProviders,
    pub(super) world: WeakSimWorld,
}

impl Bundle {
    pub(super) fn from_env(env: &ProviderEnv) -> Self {
        Self {
            providers: SimProviders::from_env(env),
            world: env.world().clone(),
        }
    }
}

/// What a run is set up with, which its processes, workload and fault
/// injector each get: whichever asks first creates the run (`Run::shared`).
#[derive(Clone)]
pub(super) struct Config {
    pub(super) options: NodeOptions,
    /// How the run's bucket answers.
    pub(super) store: StoreFaults,
    /// Each process a machine starts after its first runs as a node of its
    /// own (`Run::name`), as celld without `CELLD_NODE` does.
    pub(super) fresh_names: bool,
}

impl Config {
    /// The fleet's run: its bucket is slow, sometimes unreachable and
    /// sometimes loses a response, and with the hang extra sometimes hangs.
    pub(super) fn fleet(options: NodeOptions) -> Self {
        Self {
            options,
            store: StoreFaults {
                latency_ms: 5..40,
                unavailable_per_mille: 5,
                lost_response_per_mille: 5,
                slow_per_mille: 20,
                hang_per_mille: if options.extras.hang { 2 } else { 0 },
            },
            fresh_names: false,
        }
    }
}

/// What outlives a process on its machine: its address, its wall clock,
/// every node it booted as, and the gate and the host of the process
/// running on it now.
#[derive(Default)]
struct Machine {
    addr: String,
    /// Each boot's node and simulated time, in boot order; the last runs
    /// now.
    boots: Vec<(String, u64)>,
    clock: Arc<MachineClock>,
    gate: Option<Arc<ProcessGate>>,
    host: Option<HostView>,
}

/// What a run shares: the bucket and everything the checks judge.
#[derive(Default)]
struct RunState {
    store: SimStore,
    history: History,
    /// By the index of the group's process that runs on it.
    machines: BTreeMap<usize, Machine>,
    /// Every process started, in boot order.
    cores: Vec<CoreView>,
    hosts: Vec<HostView>,
    faults: Vec<String>,
    watched: Vec<String>,
    violations: Vec<String>,
    ops: Vec<Op>,
    arms: Vec<(&'static str, String, i64)>,
    /// Cancelled when the clients are done: the shutdown every process
    /// sees next is the run's end, not a SIGTERM.
    over: CancellationToken,
    /// How far moonpool's kills have been read.
    kills: audit::Kills,
    /// Each machine's files once the clients were done.
    disks: Vec<Disk>,
}

/// The files under one machine's data directory, as the clients listed
/// them once they were done.
#[derive(Clone, Debug)]
pub(super) struct Disk {
    /// The node the machine's process ran as last.
    pub(super) node: String,
    /// When the listing began, on the simulation's wall clock.
    pub(super) at_ms: i64,
    /// Every file, by its path under the data directory.
    pub(super) files: Vec<String>,
}

impl Machine {
    /// The node its process runs as now, once one booted.
    fn node(&self) -> Option<&str> {
        self.boots.last().map(|(node, _)| node.as_str())
    }
}

impl RunState {
    fn machine_at(&self, ip: &str) -> Option<&Machine> {
        let prefix = format!("{ip}:");
        (self.machines.values()).find(|machine| machine.addr.starts_with(&prefix))
    }

    fn node_at(&self, ip: &str) -> Option<String> {
        Some(self.machine_at(ip)?.node()?.to_string())
    }

    /// The node whose process ran at `ip` at `at_ms`: the newest to boot
    /// there before then, not one that booted since under another name.
    fn node_at_ms(&self, ip: &str, at_ms: u64) -> Option<String> {
        (self.machine_at(ip)?.boots.iter().rev())
            .find(|(_, booted_ms)| *booted_ms < at_ms)
            .map(|(node, _)| node.clone())
    }

    /// The machine whose process runs as `node` now.
    fn machine(&self, node: &str) -> Option<&Machine> {
        (self.machines.values()).find(|machine| machine.node() == Some(node))
    }
}

/// The run's shared state, in moonpool's state handle.
#[derive(Clone, Default)]
pub(super) struct Run(Arc<Mutex<RunState>>);

const RUN_KEY: &str = "celld.run";

impl Run {
    /// The run's state, created by whoever asks first: processes boot
    /// before the workload's setup.
    pub(super) fn shared(state: &StateHandle, config: &Config) -> Self {
        if let Some(run) = state.get::<Self>(RUN_KEY) {
            return run;
        }
        let run = Self::default();
        {
            let options = config.options;
            let store = SimStore::new(config.store.clone());
            store.set_blind_writes(options.planted(Mutation::BlindCas));
            store.set_hide_ltx(options.planted(Mutation::HideLtx));
            store.set_stale_owner_reads(options.planted(Mutation::UnverifiedAck));
            run.0.lock().unwrap().store = store;
        }
        state.publish(RUN_KEY, run.clone());
        run
    }

    pub(super) fn store(&self) -> SimStore {
        self.0.lock().unwrap().store.clone()
    }

    /// Note moonpool's kills up to now, before a check judges them. The
    /// cores' facts need no catching up: each process's [`Watch`] applies
    /// them as its core emits them.
    ///
    /// [`Watch`]: super::node::Watch
    pub(super) fn catch_up(&self, trace: &dyn TraceQuery) {
        let mut state = self.0.lock().unwrap();
        for (ip, cause, at_ms) in state.kills.since(trace) {
            let node = state.node_at_ms(&ip, at_ms).unwrap_or(ip);
            // Read late, so the note says when the kill came, and names
            // the process it found, not the one that booted since.
            (state.faults).push(format!("moonpool kills {node} at {at_ms} ms: {cause}"));
        }
    }

    pub(super) fn note(&self, fault: String) {
        self.0.lock().unwrap().faults.push(fault);
    }

    pub(super) fn watch(&self, finding: String) {
        self.0.lock().unwrap().watched.push(finding);
    }

    /// The clients are done; see `RunState::over`.
    pub(super) fn end(&self) {
        self.0.lock().unwrap().over.cancel();
    }

    pub(super) fn over(&self) -> CancellationToken {
        self.0.lock().unwrap().over.clone()
    }

    pub(super) fn violation(&self, finding: String) {
        self.0.lock().unwrap().violations.push(finding);
    }

    pub(super) fn record_op(&self, op: Op) {
        self.0.lock().unwrap().ops.push(op);
    }

    pub(super) fn arm(&self, cell: &'static str, value: String, at_ms: i64) {
        self.0.lock().unwrap().arms.push((cell, value, at_ms));
    }

    /// The node machine `k`'s process runs as now, once one booted.
    pub(super) fn node_of(&self, k: usize) -> Option<String> {
        let state = self.0.lock().unwrap();
        Some(state.machines.get(&k)?.node()?.to_string())
    }

    /// Process `k` of the group boots at `ip`, at simulated time `at_ms`:
    /// the view of its core, whose node is `nk`, and the offset of its
    /// machine's wall clock. With fresh names only the machine's first boot
    /// runs as `nk`, and the boots after it as `nk.1`, `nk.2` and so on.
    pub(super) fn boot(
        &self,
        k: usize,
        fresh_names: bool,
        ip: &str,
        at_ms: u64,
        gate: &Arc<ProcessGate>,
    ) -> (CoreView, Arc<MachineClock>) {
        let mut state = self.0.lock().unwrap();
        let history = state.history.clone();
        let machine = state.machines.entry(k).or_default();
        let node = match machine.boots.len() {
            boots @ 1.. if fresh_names => format!("n{k}.{boots}"),
            _ => format!("n{k}"),
        };
        let incarnation = (machine.boots.iter())
            .filter(|(booted, _)| *booted == node)
            .count();
        machine.boots.push((node.clone(), at_ms));
        machine.addr = format!("{ip}:{}", crate::sim::moonpool::wire::PORT);
        machine.gate = Some(gate.clone());
        machine.host = None;
        let clock = machine.clock.clone();
        let core = CoreView {
            process: format!("{node}#{incarnation}"),
            node,
            tally: SharedTally::default(),
            handoffs: Handoffs::default(),
            started: Runtimes::default(),
            history,
        };
        state.cores.push(core.clone());
        (core, clock)
    }

    /// The node's cell host is up.
    pub(super) fn hosted(&self, node: &str, host: &SimCellHost) {
        let mut state = self.0.lock().unwrap();
        state.hosts.push(host.view());
        let machine = (state.machines.values_mut()).find(|machine| machine.node() == Some(node));
        if let Some(machine) = machine {
            machine.host = Some(host.view());
        }
    }

    /// Each machine whose process runs cells' host now, by its node and its
    /// IP. A machine that is down keeps what its next boot deletes.
    pub(super) fn machines(&self) -> Vec<(String, std::net::IpAddr)> {
        let state = self.0.lock().unwrap();
        (state.machines.values())
            .filter(|machine| machine.host.as_ref().is_some_and(HostView::alive))
            .filter_map(|machine| {
                let ip = machine.addr.rsplit_once(':')?.0.parse().ok()?;
                Some((machine.node()?.to_string(), ip))
            })
            .collect()
    }

    /// The clients listed a machine's data directory.
    pub(super) fn listed(&self, disk: Disk) {
        self.0.lock().unwrap().disks.push(disk);
    }

    /// Where `node` listens, once it has booted.
    pub(super) fn addr_of(&self, node: &str) -> Option<String> {
        let state = self.0.lock().unwrap();
        Some(state.machine(node)?.addr.clone())
    }

    /// The node at `ip`, once it has booted.
    pub(super) fn node_at(&self, ip: &str) -> Option<String> {
        self.0.lock().unwrap().node_at(ip)
    }

    /// The gate of the process on `node` now, if one booted.
    pub(super) fn gate(&self, node: &str) -> Option<Arc<ProcessGate>> {
        let state = self.0.lock().unwrap();
        state.machine(node)?.gate.clone()
    }

    /// The wall clock of the machine `node` runs on, once it booted.
    pub(super) fn clock(&self, node: &str) -> Arc<MachineClock> {
        let state = self.0.lock().unwrap();
        let machine = state.machine(node);
        (machine.expect("a booted node").clock).clone()
    }

    /// Whether the process on `node` runs cells now.
    pub(super) fn runs_cells(&self, node: &str) -> bool {
        let state = self.0.lock().unwrap();
        (state.machine(node))
            .and_then(|machine| machine.host.as_ref())
            .is_some_and(HostView::runs_cells)
    }

    /// What the checks judge.
    pub(super) fn record(&self) -> Record {
        let state = self.0.lock().unwrap();
        // The record is taken once, after the run ends; moving the core
        // history out avoids duplicating every event line just to judge it.
        let history = std::mem::take(&mut *state.history.lock().unwrap());
        Record {
            violations: state.violations.clone(),
            ops: state.ops.clone(),
            store: state.store.clone(),
            cores: state.cores.clone(),
            fired: state.hosts.iter().flat_map(HostView::fired).collect(),
            watched: state.watched.clone(),
            faults: state.faults.clone(),
            history,
            arms: state.arms.clone(),
            disks: state.disks.clone(),
        }
    }
}
