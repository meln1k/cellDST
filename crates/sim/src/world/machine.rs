//! A machine of the fleet, and the process that runs on it.

use std::collections::{BTreeMap, BTreeSet};

use celld_logic::{Config, Epoch, OpId, RequestId, State, Timer, WebSocketId};

use super::alarms::ProcAlarms;
use super::clients::Req;
use super::faults::Partition;
use super::gates::Gate;
use super::handoff::{Adoption, Offer};
use super::judges::Watch;
use super::node_log::Log;
use super::replicator::{Disk, Replica, Tail};
use super::shell::Slot;
use super::shutdown::Shutdown;
use super::sockets::Socket;
use super::waker::ProcWaker;
use super::{drain, extras, isolates, Time};

/// One machine of the fleet: what outlives its process. Its disk, its
/// wall clock's offset and its network belong to the machine, so a restart
/// keeps them; everything else lives in the process, and a crash drops it.
pub(super) struct Machine {
    pub(super) name: String,
    /// Which start of this machine's process is the latest one.
    pub(super) inc: u64,
    /// The supervisor will never start another process here.
    pub(super) retired: bool,
    /// For a machine that left for good mid-run (`Extra::ScaleIn`): from
    /// when the fleet takes its member fate as decided, production's grace
    /// past its lease. A machine the audit retired is decided at once.
    pub(super) gone_from: Option<Time>,
    /// How far this machine's wall clock is off: its fixed skew plus every
    /// step since.
    pub(super) wall_offset_ms: i64,
    pub(super) disk: Disk,
    /// The network partition the machine is in, while it lasts.
    pub(super) partition: Option<(u64, Partition)>,
    /// The clean-reload marker a preserved process left: its generation.
    pub(super) reload: Option<String>,
    /// A boot is waiting for its predecessor's log to be recovered. It
    /// serves its follower disk meanwhile, as `recover_with_follower_listener`
    /// does, so a fleet-wide restart cannot wait on itself.
    pub(super) booting: bool,
    /// The boot attempt under way: an answer for an earlier one, which a
    /// kill or a retry replaced, is dropped.
    pub(super) boot: u64,
    pub(super) proc: Option<Process>,
    /// Until when its follower disk is slow, and by up to how much.
    pub(super) gray: Option<(Time, u64)>,
    /// When this machine's follower disk finishes the last write it took:
    /// one disk, so it finishes them in order.
    pub(super) disk_free: Time,
}

impl Machine {
    pub(super) fn new(index: usize, wall_offset_ms: i64) -> Self {
        Self {
            name: format!("n{index}"),
            inc: 0,
            retired: false,
            gone_from: None,
            wall_offset_ms,
            disk: Disk::default(),
            partition: None,
            reload: None,
            booting: false,
            boot: 0,
            proc: None,
            gray: None,
            disk_free: 0,
        }
    }

    pub(super) fn up(&self) -> bool {
        self.proc.is_some()
    }

    /// Whether this machine answers a peer about its follower disk now: it
    /// is reachable, and its process runs, or a boot waits on its
    /// predecessor while it serves the disk.
    pub(super) fn serves_follower_disk(&self) -> bool {
        self.partition.is_none()
            && ((self.booting && !self.retired)
                || self.proc.as_ref().is_some_and(|p| p.paused_until.is_none()))
    }

    pub(super) fn proc(&self) -> &Process {
        self.proc.as_ref().expect("a process is running")
    }

    pub(super) fn proc_mut(&mut self) -> &mut Process {
        self.proc.as_mut().expect("a process is running")
    }
}

/// The process running on a machine: one incarnation, with a fresh core,
/// fresh clocks and no memory of the last one.
pub(super) struct Process {
    /// The core asked to halt; the process exits after this step.
    pub(super) halting: bool,
    /// While paused, the process runs nothing: its work waits until here.
    pub(super) paused_until: Option<Time>,
    /// When a VM suspend began: the monotonic clock stops with it.
    pub(super) suspended_at: Option<Time>,
    pub(super) state: State,
    /// Where this process's monotonic clock starts. Processes start at
    /// different moments, so their monotonic clocks disagree.
    pub(super) mono_base: u64,
    /// Armed timers: the arm's ordinal, the timer, and its monotonic due time.
    pub(super) timers: BTreeMap<Slot, (u64, Timer, u64)>,
    pub(super) next_ordinal: u64,
    pub(super) replicas: BTreeMap<(String, Epoch), Replica>,
    /// Cell epochs whose runtime a swap stopped, until it starts again.
    pub(super) swapped: BTreeSet<(String, Epoch)>,
    /// Epochs that ended without their final upload, with acknowledged
    /// writes outside the per-cell layout (`dirty_tails`). The cell's next
    /// activation here folds them into its prefix first.
    pub(super) tails: BTreeMap<(String, Epoch), Tail>,
    /// When the last upload on this process landed, on its monotonic clock:
    /// production's `node_proof_ms`.
    pub(super) node_proof_ms: u64,
    /// Successful reads retained only by `ReuseOwnershipProof`. A process
    /// restart drops the cache, just as it drops every other shell handle.
    pub(super) ownership_proofs: BTreeSet<(String, Epoch)>,
    /// The runtime registry: cells this process serves, at which epoch.
    pub(super) published: BTreeMap<String, Epoch>,
    /// What each request id this process minted stands for.
    pub(super) pending: BTreeMap<RequestId, Pending>,
    /// A graceful shutdown under way.
    pub(super) shutdown: Option<Shutdown>,
    /// The cells a clean reload keeps, read from the core once as its
    /// preserve drained (`prepared_epochs`).
    pub(super) prepared: Vec<(String, Epoch)>,
    /// Restores the shell is still running, whether or not the core still
    /// waits for them: a preserve retires its restores in the core only.
    pub(super) restoring: BTreeSet<OpId>,
    /// Released cells this process is finding a successor for.
    pub(super) adoptions: BTreeMap<OpId, Adoption>,
    /// The WebSockets this process holds open.
    pub(super) sockets: BTreeMap<WebSocketId, Socket>,
    /// The application generation this process runs new isolates on.
    pub(super) generation: u64,
    /// What this process knows of its cells' alarms.
    pub(super) alarms: ProcAlarms,
    pub(super) waker: ProcWaker,
    /// The heaps its cells' realms live in.
    pub(super) isolates: isolates::Pool,
    /// What the judges remember of this process.
    pub(super) watch: Watch,
    /// When the core of this process began its drain, on the core's clock,
    /// and the grace the operator set (`work-cut-early`).
    pub(super) drain_grace: Option<(u64, u64)>,
    /// When the core took the latest deploy, on its clock, and the deploy's
    /// maximum age (`work-cut-early`).
    pub(super) deploy_age: Option<(u64, u64)>,
    /// The log this process leads, in the fleet posture.
    pub(super) log: Option<Log>,
    /// The memory the last load sample measured.
    pub(super) memory: u64,
    /// Databases closed whose memory the samples still count
    /// (`Mutation::RetainedOnClose`).
    pub(super) retained: u64,
    /// Memory no cell holds, in bytes, and when it passes.
    pub(super) surge: Option<(u64, Time)>,
    /// Its readiness and its claim on the drain token.
    pub(super) drain: drain::ProcDrain,
    /// Streaming handlers whose answer is out, by request
    /// (`Extra::Streams`).
    pub(super) streams: BTreeMap<RequestId, extras::Stream>,
    /// Memory closed databases still hold in the samples, in bytes, and
    /// for how many more samples (`Extra::LaggedMemory`).
    pub(super) lagged: Vec<(u64, u32)>,
}

impl Process {
    pub(super) fn new(name: &str, mono_base: u64, config: Config) -> Self {
        Self {
            state: State::new(name.to_string(), config),
            halting: false,
            paused_until: None,
            suspended_at: None,
            mono_base,
            timers: BTreeMap::new(),
            next_ordinal: 0,
            replicas: BTreeMap::new(),
            swapped: BTreeSet::new(),
            tails: BTreeMap::new(),
            node_proof_ms: 0,
            ownership_proofs: BTreeSet::new(),
            published: BTreeMap::new(),
            pending: BTreeMap::new(),
            shutdown: None,
            prepared: Vec::new(),
            restoring: BTreeSet::new(),
            adoptions: BTreeMap::new(),
            sockets: BTreeMap::new(),
            generation: 0,
            alarms: ProcAlarms::default(),
            waker: ProcWaker::default(),
            isolates: isolates::Pool::default(),
            watch: Watch::default(),
            drain_grace: None,
            deploy_age: None,
            log: None,
            memory: 0,
            retained: 0,
            surge: None,
            drain: drain::ProcDrain::default(),
            streams: BTreeMap::new(),
            lagged: Vec::new(),
        }
    }
}

/// What a request id stands for. One counter mints every id a process
/// gives its core, so one map holds them, and a completion finds its kind by
/// one lookup.
pub(super) enum Pending {
    /// A client's request, or a forward of one.
    Client(Req),
    /// A handler's call to a third party, held at the output gate.
    Gate(Gate),
    /// A donor's offer the core is deciding on.
    Offer(Offer),
    /// An operator eviction the core has not answered yet, and its cell.
    Eviction(String),
    /// A Worker request waiting for the core to pick an isolate.
    Worker,
}

impl Process {
    pub(super) fn client(&self, request: RequestId) -> Option<&Req> {
        match self.pending.get(&request)? {
            Pending::Client(req) => Some(req),
            _ => None,
        }
    }

    pub(super) fn client_mut(&mut self, request: RequestId) -> Option<&mut Req> {
        match self.pending.get_mut(&request)? {
            Pending::Client(req) => Some(req),
            _ => None,
        }
    }

    pub(super) fn take_client(&mut self, request: RequestId) -> Option<Req> {
        self.client(request)?;
        match self.pending.remove(&request) {
            Some(Pending::Client(req)) => Some(req),
            _ => unreachable!(),
        }
    }

    pub(super) fn gate(&self, request: RequestId) -> Option<&Gate> {
        match self.pending.get(&request)? {
            Pending::Gate(gate) => Some(gate),
            _ => None,
        }
    }

    pub(super) fn take_gate(&mut self, request: RequestId) -> Option<Gate> {
        self.gate(request)?;
        match self.pending.remove(&request) {
            Some(Pending::Gate(gate)) => Some(gate),
            _ => unreachable!(),
        }
    }

    pub(super) fn offers(&self) -> impl Iterator<Item = (RequestId, &Offer)> {
        self.pending.iter().filter_map(|(request, p)| match p {
            Pending::Offer(offer) => Some((*request, offer)),
            _ => None,
        })
    }

    pub(super) fn take_offer(&mut self, request: RequestId) -> Option<Offer> {
        match self.pending.get(&request)? {
            Pending::Offer(_) => match self.pending.remove(&request) {
                Some(Pending::Offer(offer)) => Some(offer),
                _ => unreachable!(),
            },
            _ => None,
        }
    }

    pub(super) fn take_eviction(&mut self, request: RequestId) -> Option<String> {
        match self.pending.get(&request)? {
            Pending::Eviction(_) => match self.pending.remove(&request) {
                Some(Pending::Eviction(cell)) => Some(cell),
                _ => unreachable!(),
            },
            _ => None,
        }
    }

    pub(super) fn take_worker(&mut self, request: RequestId) -> bool {
        let worker = matches!(self.pending.get(&request), Some(Pending::Worker));
        if worker {
            self.pending.remove(&request);
        }
        worker
    }
}
