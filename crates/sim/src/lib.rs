//! Deterministic simulation of the celld coordination core.
//!
//! `celld-logic` makes every decision and performs none of them. Each input
//! is an [`celld_logic::Event`] and each output is an
//! [`celld_logic::Effect`]. This crate runs several of those cores in one
//! thread, on one simulated clock, against one simulated bucket. It carries
//! out their effects the way the production shell (`crates/celld/actor.rs`)
//! does and turns the results into later events.
//!
//! A seed fixes the whole run, so a failing seed replays exactly.
//!
//! V8 is not part of the simulation. A cell is a scripted handler that may
//! commit one write, runs for a while, and answers through the output gate.
//! The properties the run is checked against are in `checks.rs` and `checks/`.

mod checks;
pub mod coverage;
mod extra;
pub mod known;
mod mutation;
mod outcome;
pub mod reach;
mod rng;
mod store;
mod swarm;
mod world;

pub use checks::{Violation, Watched};
pub use extra::{
    CalmCrash, Extra, ExtraPlan, LaggedMemory, ManyCells, ScaleIn, ScaleOut, SlowMono, Streams,
};
pub use mutation::Mutation;
pub use outcome::{Answer, ExtraStats, Judged, Listings, Outcome, Stats};
pub use rng::Rng;

pub(crate) use extra::{departure_bound_ms, member_fate_ms, TAIL_STOP_MS};

/// One committed write. Every write in a run gets its own id, so whether a
/// write survived is a question of membership.
pub type WriteId = u64;

/// What one run varies.
#[derive(Clone, Debug)]
pub struct SimConfig {
    pub nodes: usize,
    pub cells: usize,
    /// Node lease lifetime. The core renews every third of it.
    pub ttl_ms: u64,
    /// Simulated time the run lasts.
    pub duration_ms: u64,
    /// Faults begin only before this instant. A clock step, like a node's
    /// skew, lasts: the clock it moved stays where it put it.
    pub chaos_ms: u64,
    pub faults: Faults,
    /// One-way latency to the bucket, drawn per request and per response.
    pub store_latency_ms: (u64, u64),
    /// Gap between client requests across the whole fleet.
    pub request_gap_ms: (u64, u64),
    /// Share of requests whose handler commits a write.
    pub write_probability: f64,
    /// Share of requests whose client gives up before it hears back.
    pub cancel_probability: f64,
    /// Share of requests whose handler upgrades them to a WebSocket.
    pub websocket_probability: f64,
    /// Share of handlers that call out to a third party mid-request.
    pub effect_probability: f64,
    /// Share of handlers that throw inside their turn, after any write they
    /// made. The error answer can quote what the handler read, so it
    /// reveals the cell's state as a success does (`FailedInTurn`).
    pub error_probability: f64,
    /// Share of writes that also set the cell's alarm, or clear it.
    pub alarm_probability: f64,
    /// Share of client sends that are top-level Worker requests, for no
    /// cell.
    pub worker_probability: f64,
    /// What the operator and the rest of each node do unprompted.
    pub operator: Operator,
    /// The core's residency cap: residents plus cells being activated.
    pub max_resident: usize,
    /// Cold activations one node runs at once.
    pub max_activations: usize,
    /// An evicted cell keeps its ownership record (`Sticky`) instead of
    /// being released to the fleet.
    pub sticky_eviction: bool,
    /// Give back a cell nobody has used for this long.
    pub idle_evict_ms: Option<u64>,
    /// A cell whose alarm is due within this window stays resident rather
    /// than being evicted behind a wake entry (`CELLD_ALARM_RESIDENT_MS`,
    /// an hour by default).
    pub alarm_resident_ms: u64,
    /// Share of the alarms a handler sets that fall due half an hour ahead,
    /// past the end of the run, as a reminder does.
    pub far_alarms: f64,
    /// How long a drain lets work already running on a cell it hands off
    /// finish before cancelling it (`CELLD_DRAIN_GRACE_S`). Zero cancels at
    /// nomination.
    pub drain_grace_ms: u64,
    /// Failed log recoveries in a row after which a cell's activation gives
    /// up (`CELLD_OWNER_LOG_RECOVERY_ATTEMPTS`, 240 by default: four minutes
    /// at one second apart, longer than a run).
    pub log_recovery_attempts: u32,
    /// Chance that a finished request leaves a background task behind
    /// that sets or clears its cell's alarm up to 3 s later, outside any
    /// activity.
    pub background_alarms: f64,
    /// The fleet posture (`CELLD_DURABILITY=fleet`): each process ships its
    /// writes to followers on other machines and acknowledges once they all
    /// hold them, and flushes to the bucket only every couple of seconds.
    pub fleet: bool,
    /// Cells one V8 heap may host (`MAX_CELLS_PER_ISOLATE` in
    /// `runtime.rs`, 32). A fleet this small fills more than one heap only
    /// with a lower limit.
    pub cells_per_heap: usize,
    /// The memory each process holds, and the machine it has. `None`
    /// reports no memory, so the core never sheds on pressure.
    pub memory: Option<Memory>,
    /// Epoch GC's grace (`CELLD_LTX_RETENTION_SECS`): owners delete the
    /// epoch prefixes below their restore chain's base once the newest
    /// upload into one is this old. `None` runs no epoch GC.
    pub epoch_gc_grace_ms: Option<u64>,
    /// The share of bucket restores that page their cell
    /// (`CELLD_LTX_PAGED`): the epoch continues the chain below it from the
    /// restored position instead of opening at the first one.
    pub paged: f64,
    /// How far a node's listing of the bucket's LTX lags uploads made from
    /// other nodes, as a multi-region bucket's LIST may (`docs/guarantees.md`):
    /// a listing at t sees each prefix as other nodes' uploads left it at
    /// t − lag, and its own node's at once. Only the shell's listings lag:
    /// a restore's chain, the lost-record read and the first-claim re-list,
    /// never epoch GC's nor the oracle's. Zero lags nothing. Opt-in
    /// (`--list-lag`), never drawn by `swarm`: it breaks enforced
    /// properties today.
    pub list_lag_ms: u64,
    /// Each node's own lease TTL (`CELLD_TTL_MS`), by node index, for a
    /// fleet whose nodes disagree; empty when every node uses `ttl_ms`.
    /// `swarm` mixes TTLs in a quarter of the seeds (`SimConfig::mixed_ttl`),
    /// `--mixed-ttl` in every seed.
    pub node_ttl_ms: Vec<u64>,
    /// The workload and clock additions this run makes, each with its
    /// settings (`ExtraPlan`): `swarm` draws them, and `--extras` forces
    /// some on (`SimConfig::with_extras`). The world draws what they need
    /// while it runs from streams of their own, so a run without them keeps
    /// its trace.
    pub extras: ExtraPlan,
    /// A bug planted in the simulated shell or bucket.
    pub mutation: Option<Mutation>,
    /// Keep a human-readable line for every event and effect.
    pub trace: bool,
}

/// What a process's memory costs, in bytes. Its in-use memory is `base`,
/// plus `heap` for every V8 heap its cells' realms live in, plus `cell` for
/// every database it holds open: a cell's realm and its pages. The machine has `total`, so the core's ceiling is 80% of it and its
/// absolute cap 95% (`PressureConfig::from_limits`). A process's RSS is its
/// in-use memory: no allocator slack, no cgroup and no containers.
#[derive(Clone, Copy, Debug)]
pub struct Memory {
    pub total: u64,
    pub base: u64,
    pub heap: u64,
    pub cell: u64,
}

impl Memory {
    const MB: u64 = 1 << 20;

    /// A machine whose ceiling a process crosses with somewhat more than
    /// `room` cells open in one heap, and whose shedding brings it back to
    /// `room`. Cells spread over more heaps fit fewer.
    pub fn with_room(room: u64) -> Self {
        let (base, heap, cell) = (256 * Self::MB, 64 * Self::MB, 128 * Self::MB);
        // The low watermark, 80% of the ceiling, sits half a cell above
        // `room` cells in one heap.
        let low = base + heap + cell * room + cell / 2;
        let ceiling = low * 5 / 4;
        Self {
            total: ceiling * 5 / 4,
            base,
            heap,
            cell,
        }
    }
}

/// What happens to a node besides its requests and its faults, and how
/// often. Rates are per simulated minute across the whole fleet; zero turns
/// one off.
#[derive(Clone, Debug, Default)]
pub struct Operator {
    /// An operator asks a node to evict a cell (`POST /evict/<cell>`).
    pub evictions: f64,
    /// The node's log tier asks its core to renew the lease now
    /// (`Message::NudgeNodeLease`).
    pub nudges: f64,
    /// An operator shuts a node down gracefully: it hands every cell to a
    /// peer, exits, and is restarted.
    pub drains: f64,
    /// An operator replaces a node's process in place: the replacement
    /// resumes its databases where they are.
    pub preserves: f64,
    /// The balancer asks a node to give a few idle cells to emptier peers.
    pub rebalances: f64,
    /// A node adopts a new application generation, and moves its resident
    /// cells onto it.
    pub deploys: f64,
}

/// What goes wrong, and how often. Rates are per simulated minute across
/// the whole fleet; zero turns a fault off.
#[derive(Clone, Debug, Default)]
pub struct Faults {
    pub crashes: f64,
    /// Chance that a crash also loses the node's disk.
    pub wipe_probability: f64,
    /// A process stops running for a while, then carries on.
    pub pauses: f64,
    /// Longest pause. Longer than a TTL lets a peer take cells over while
    /// the paused owner still believes it holds them.
    pub max_pause_ms: u64,
    /// Chance that a pause is a VM suspend, during which the process's
    /// monotonic clock stops too.
    pub suspend_probability: f64,
    /// A node loses the network: the bucket and its peers.
    pub partitions: f64,
    pub max_partition_ms: u64,
    /// A process's wall clock jumps, either way, by up to the maximum.
    pub clock_steps: f64,
    pub max_clock_step_ms: u64,
    /// Each node's wall clock is off by a fixed amount, up to this either
    /// way.
    pub max_skew_ms: u64,
    /// Monotonic time and timers run at quarter speed. This is a clock
    /// fault, not a broken shell contract: fresh ownership reads must keep
    /// output safe even while the local lease belief outlives a takeover.
    pub slow_mono_clock: bool,
    /// Chance per bucket call: it fails and did not apply; its request was
    /// lost; or it applied and its response was lost.
    pub store_definite: f64,
    pub store_lost_request: f64,
    pub store_lost_response: f64,
    /// Chance per hop of a latency spike of up to `store_spike_ms`.
    pub store_spike_probability: f64,
    pub store_spike_ms: u64,
    /// A machine's follower disk turns slow for a while, up to
    /// `max_gray_ms`: each append it writes, and each probe it answers,
    /// takes up to `gray_latency_ms` longer, as behind a dying disk's
    /// fsync, in the order the disk took them. An append is not on the disk,
    /// and not confirmed, until then.
    pub gray_followers: f64,
    pub max_gray_ms: u64,
    pub gray_latency_ms: u64,
    /// Per simulated minute, as every rate here: a process's memory grows
    /// by up to `max_surge_mb` for a few seconds, held by no cell (a large
    /// request body, an allocator spike), so shedding cells cannot give it
    /// back. Only with `SimConfig::memory`.
    pub surges: f64,
    pub max_surge_mb: u64,
    /// Chance that a runtime restarted on a new application generation,
    /// the second half of a swap, fails to start: the new code does not
    /// load. Only in the chaos window.
    pub start_failures: f64,
    /// Chance that any other runtime start fails, after a restore or a
    /// clean reload: the code does not load, or the database does not
    /// open. Production's `start_cell` then returns with the restored
    /// database still open, and so does the shell. Only in the chaos window.
    pub cold_start_failures: f64,
    /// Chance that a runtime start is slow: it succeeds or fails only after
    /// up to `max_slow_start_ms` more, as code that takes long to load.
    /// Past the core's operation deadline the start has timed out and still
    /// runs: the shell cannot cancel it. Only in the chaos window.
    pub slow_starts: f64,
    pub max_slow_start_ms: u64,
    /// Chance that publishing a started runtime fails, and publishes
    /// nothing. Production's publish fails when its registry holds no
    /// started runtime of that epoch (`publish_cell`); nothing simulated
    /// empties the registry, so the shell fails the publish outright. Only
    /// in the chaos window.
    pub publish_failures: f64,
    /// Chance that a restore which reuses a database left on this node's
    /// disk (an eviction snapshot, or a clean reload's resumed file) fails:
    /// production's `restore_cell` renames and opens that file, and either
    /// can fail. The file stays where it was. Only in the chaos window.
    pub reuse_failures: f64,
    /// Chance that a read of a cell's open database hits a bad sector, as
    /// a disk's latent sector error does: a request or alarm handler's, a
    /// background task's or a start's, or a capture's read of the WAL. The
    /// handler fails with `SQLITE_IOERR`, and every later read of that part
    /// fails too. The shell marks the database failed and reports
    /// `Event::StorageFailed`, and the core resets the cell; an eviction's
    /// proof or stop of a marked database fails on storage. The mark goes
    /// with the database when it closes. Only in the chaos window.
    pub storage_failures: f64,
    /// Someone outside the fleet deletes the owner record of a cell, as a
    /// lifecycle rule can, once the record's epoch has LTX in the bucket.
    /// A read then answers `Event::OwnerLost`, and the core routes to the
    /// newest LTX's live owner, which repairs it, or repairs it itself once
    /// that owner's lease is dead (`lost_record.rs` in `celld_logic`). Only in
    /// the chaos window.
    pub lost_records: f64,
    /// Per simulated minute: the shell condemns one of a process's cell
    /// heaps, as celld does when a heap stays over its V8 limit after a
    /// full collection. It takes no new cell and frees once its last cell
    /// has left. Only in the chaos window.
    pub condemns: f64,
    /// Chance per forward the peer admits: the connection back to the
    /// ingress breaks after the handler started, so the ingress hears an
    /// error it cannot place (`Attempt::Ambiguous`) while the handler runs
    /// on. Only in the chaos window.
    pub ambiguous_forwards: f64,
    /// Chance per release of an owner record the bucket applied: its
    /// response is lost, and the shell reports `Err(Definite)`, as
    /// production maps every release error (`ReleaseOwner` in `actor.rs`).
    /// Only in the chaos window. Drawn by `swarm` in a quarter of the
    /// seeds; `--misreported-releases` sets it in every seed.
    pub misreported_releases: f64,
}

impl SimConfig {
    /// The alarm residency of a seed that does not draw production's: one
    /// second lets most alarms be evicted behind a wake entry, so a scan
    /// must find them.
    pub const QUICK_ALARM_RESIDENT_MS: u64 = 1_000;

    pub fn calm() -> Self {
        Self {
            nodes: 3,
            cells: 6,
            ttl_ms: 3_000,
            duration_ms: 30_000,
            chaos_ms: 0,
            faults: Faults::default(),
            store_latency_ms: (2, 20),
            request_gap_ms: (5, 60),
            write_probability: 0.6,
            cancel_probability: 0.0,
            websocket_probability: 0.02,
            effect_probability: 0.1,
            error_probability: 0.0,
            worker_probability: 0.1,
            alarm_probability: 0.05,
            operator: Operator {
                evictions: 30.0,
                nudges: 6.0,
                // A drain fails the requests it cuts off; the calm fleet
                // answers every one.
                drains: 0.0,
                preserves: 0.0,
                rebalances: 6.0,
                // A forced swap cancels the requests it cuts off.
                deploys: 0.0,
            },
            max_resident: 4,
            max_activations: 4,
            sticky_eviction: false,
            idle_evict_ms: None,
            alarm_resident_ms: Self::QUICK_ALARM_RESIDENT_MS,
            far_alarms: 0.0,
            drain_grace_ms: 0,
            log_recovery_attempts: 240,
            background_alarms: 0.0,
            fleet: false,
            cells_per_heap: 32,
            memory: None,
            epoch_gc_grace_ms: None,
            paged: 0.0,
            list_lag_ms: 0,
            node_ttl_ms: Vec::new(),
            extras: ExtraPlan::default(),
            mutation: None,
            trace: false,
        }
    }

    /// Processes crash `per_minute` times a minute for the first 20 s, a
    /// third of them losing their disk. The run then goes on undisturbed
    /// long enough for every restart and takeover to finish.
    pub fn crashing(per_minute: f64) -> Self {
        Self {
            duration_ms: 45_000,
            chaos_ms: 20_000,
            faults: Faults {
                crashes: per_minute,
                wipe_probability: 0.3,
                ..Faults::default()
            },
            ..Self::calm()
        }
    }

    /// Every fault at once for the first 20 s.
    pub fn chaos() -> Self {
        let ttl_ms = Self::calm().ttl_ms;
        Self {
            faults: Faults {
                crashes: 3.0,
                wipe_probability: 0.3,
                pauses: 4.0,
                max_pause_ms: 2 * ttl_ms,
                suspend_probability: 0.3,
                partitions: 3.0,
                max_partition_ms: 2 * ttl_ms,
                clock_steps: 2.0,
                max_clock_step_ms: 1_000,
                max_skew_ms: 300,
                store_definite: 0.01,
                store_lost_request: 0.01,
                store_lost_response: 0.01,
                store_spike_probability: 0.02,
                store_spike_ms: 3_000,
                ..Faults::default()
            },
            cancel_probability: 0.05,
            error_probability: 0.05,
            // Rare: a reset of a cell holding a socket trips a known core
            // invariant, and ends the run.
            websocket_probability: 0.002,
            operator: Operator {
                drains: 2.0,
                preserves: 2.0,
                deploys: 2.0,
                ..Self::calm().operator
            },
            ..Self::crashing(3.0)
        }
    }
}

impl SimConfig {
    /// This configuration with `extras` on (`ExtraPlan::draw`).
    pub fn with_extras(self, seed: u64, extras: &[Extra]) -> Self {
        Self {
            extras: ExtraPlan::draw(seed, extras, self.nodes, self.chaos_ms),
            ..self
        }
    }

    /// How long the run lasts: `duration_ms`, or longer for an extra that
    /// needs the fleet calm for a while after it settles.
    pub fn run_ms(&self) -> u64 {
        let ttl = self.longest_ttl();
        let settled = world::latest_settle_ms(self.chaos_ms, ttl);
        self.extras.run_ms(self.duration_ms, settled, ttl)
    }

    /// The memory model the run simulates, if any: `memory`, or the one
    /// lagged memory turns on.
    pub fn memory_model(&self) -> Option<Memory> {
        self.extras.memory(self.memory)
    }

    /// The lease TTL node `node` runs with. A node that joins mid-run, past
    /// `node_ttl_ms`, runs with the longest.
    pub fn ttl_of(&self, node: usize) -> u64 {
        (self.node_ttl_ms.get(node).copied()).unwrap_or_else(|| self.longest_ttl())
    }

    /// The longest lease TTL of any node: judges' windows and restarts use
    /// it.
    pub fn longest_ttl(&self) -> u64 {
        self.node_ttl_ms
            .iter()
            .copied()
            .max()
            .unwrap_or(self.ttl_ms)
    }

    /// The shortest lease TTL of any node: clock excuses use it.
    pub fn shortest_ttl(&self) -> u64 {
        self.node_ttl_ms
            .iter()
            .copied()
            .min()
            .unwrap_or(self.ttl_ms)
    }

    /// Whether clocks may disagree by more than the ownership margin of the
    /// shortest lease: skewed by at least the margin between two machines,
    /// stepped, slowed, or suspended. A read the core released on its lease
    /// may then be stale (`docs/guarantees.md`). Each machine's fixed skew
    /// is within `max_skew_ms` either way, so two disagree by less than
    /// twice that; a suspend happens only to a paused process; one slow
    /// machine (`Extra::SlowMono`) slows its own leases.
    pub fn clocks_can_disagree(&self) -> bool {
        let faults = &self.faults;
        2 * faults.max_skew_ms >= self.shortest_ttl() / 3
            || faults.clock_steps > 0.0
            || (faults.suspend_probability > 0.0 && faults.pauses > 0.0)
            || faults.slow_mono_clock
            || self.extras.slow_mono.is_some()
    }
}

pub fn run(seed: u64, config: &SimConfig) -> Outcome {
    world::World::new(seed, config.clone()).run()
}
