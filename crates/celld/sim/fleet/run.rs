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
    /// Read core facts and hint hits back from moonpool's timeline, through
    /// the `celld::core_audit` events the shipped code emits, instead of the
    /// direct hooks every other run installs.
    pub(super) timeline_audit: bool,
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
            timeline_audit: false,
        }
    }
}

/// What outlives a process on its machine: its address, its wall clock,
/// and the gate and the host of the process running on it now.
#[derive(Default)]
struct Machine {
    addr: String,
    clock: Arc<MachineClock>,
    gate: Option<Arc<ProcessGate>>,
    host: Option<HostView>,
}

/// What a run shares: the bucket and everything the checks judge.
#[derive(Default)]
struct RunState {
    store: SimStore,
    history: History,
    machines: BTreeMap<String, Machine>,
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
    /// What has been read of the cores' audit events.
    audit: audit::Audit,
}

impl RunState {
    fn node_at(&self, ip: &str) -> Option<String> {
        let prefix = format!("{ip}:");
        (self.machines.iter())
            .find(|(_, machine)| machine.addr.starts_with(&prefix))
            .map(|(node, _)| node.clone())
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
            let mut state = run.0.lock().unwrap();
            state.store = store;
            state.audit.direct = !config.timeline_audit;
        }
        state.publish(RUN_KEY, run.clone());
        run
    }

    pub(super) fn store(&self) -> SimStore {
        self.0.lock().unwrap().store.clone()
    }

    /// A process booted at `ip` whose core `view` follows from now on.
    pub(super) fn audit_boot(&self, trace: &dyn TraceQuery, ip: &str, view: CoreView) {
        self.0.lock().unwrap().audit.boot(trace, ip, view);
    }

    /// Read every core's audit up to now, and note moonpool's kills, before
    /// a check judges them.
    pub(super) fn catch_up(&self, trace: &dyn TraceQuery) {
        let mut state = self.0.lock().unwrap();
        state.audit.catch_up(trace);
        for (ip, cause, at_ms) in state.audit.kills(trace) {
            let node = state.node_at(&ip).unwrap_or(ip);
            // Read late, so the note says when the kill came.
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

    /// A process boots on `node` at `ip`: the view of its core, and the
    /// offset of its machine's wall clock.
    pub(super) fn boot(
        &self,
        node: &str,
        ip: &str,
        gate: &Arc<ProcessGate>,
    ) -> (CoreView, Arc<MachineClock>) {
        let mut state = self.0.lock().unwrap();
        let incarnation = (state.cores.iter())
            .filter(|core| core.node == node)
            .count();
        let core = CoreView {
            node: node.to_string(),
            process: format!("{node}#{incarnation}"),
            tally: SharedTally::default(),
            handoffs: Handoffs::default(),
            started: Runtimes::default(),
            history: state.history.clone(),
        };
        state.cores.push(core.clone());
        let machine = state.machines.entry(node.to_string()).or_default();
        machine.addr = format!("{ip}:{}", crate::sim::moonpool::wire::PORT);
        machine.gate = Some(gate.clone());
        machine.host = None;
        (core, machine.clock.clone())
    }

    /// The node's cell host is up.
    pub(super) fn hosted(&self, node: &str, host: &SimCellHost) {
        let mut state = self.0.lock().unwrap();
        state.hosts.push(host.view());
        if let Some(machine) = state.machines.get_mut(node) {
            machine.host = Some(host.view());
        }
    }

    /// Where `node` listens, once it has booted.
    pub(super) fn addr_of(&self, node: &str) -> Option<String> {
        let state = self.0.lock().unwrap();
        Some(state.machines.get(node)?.addr.clone())
    }

    /// The node at `ip`, once it has booted.
    pub(super) fn node_at(&self, ip: &str) -> Option<String> {
        self.0.lock().unwrap().node_at(ip)
    }

    /// The gate of the process on `node` now, if one booted.
    pub(super) fn gate(&self, node: &str) -> Option<Arc<ProcessGate>> {
        let state = self.0.lock().unwrap();
        state.machines.get(node)?.gate.clone()
    }

    pub(super) fn clock(&self, node: &str) -> Arc<MachineClock> {
        let mut state = self.0.lock().unwrap();
        state
            .machines
            .entry(node.to_string())
            .or_default()
            .clock
            .clone()
    }

    /// Whether the process on `node` runs cells now.
    pub(super) fn runs_cells(&self, node: &str) -> bool {
        let state = self.0.lock().unwrap();
        (state.machines.get(node))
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
        }
    }
}
