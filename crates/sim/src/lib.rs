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
pub mod known;
pub mod reach;
mod rng;
mod store;
mod world;

pub use checks::Violation;
pub use rng::Rng;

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
    /// The workload and clock additions this run makes (`Extra`): `swarm`
    /// draws them, and `--extras` forces some on. Each sets the fields below
    /// from a stream of its own (`SimConfig::with_extras`), and the world
    /// draws what they need while it runs from streams of their own too,
    /// so a run without them keeps its trace.
    pub extras: Vec<Extra>,
    /// Share of handlers that stream (`Extra::Streams`): after their
    /// answer leaves, they write and send one to three more outputs, each
    /// its own gate request, or call `storage.sync()`.
    pub stream_probability: f64,
    /// A node leaves for good this long after the fleet settles
    /// (`Extra::ScaleIn`), and a node with a new name joins this long
    /// after the run starts (`Extra::ScaleOut`).
    pub departure_ms: Option<u64>,
    pub join_ms: Option<u64>,
    /// A process crashes this long after the fleet settles, and restarts
    /// as after any crash (`Extra::CalmCrash`).
    pub calm_crash_ms: Option<u64>,
    /// The machine whose processes' monotonic clocks run at a quarter speed
    /// (`Extra::SlowMono`), as `Faults::slow_mono_clock` runs every one's.
    pub slow_mono_node: Option<usize>,
    /// Every process's monotonic clock starts low, just above the longest
    /// suspend, as a freshly booted host's does (`Extra::LowMono`).
    pub low_mono_origin: bool,
    /// The memory of a database a process closes leaves its samples late,
    /// and part of it only at a later trim (`Extra::LaggedMemory`).
    pub lagged_memory: bool,
    /// Cells beyond the `cells` the workload keeps hot: this many more,
    /// named `t0..`, that this share of client requests read, by a
    /// Zipf-like weight (`Extra::ManyCells`).
    pub tail_cells: usize,
    pub tail_share: f64,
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

/// A known bug planted in the simulated shell or bucket, never in the core.
/// Each one breaks a promise the core relies on, so the check that guards
/// the matching property must fire. A check that stays quiet under its
/// mutation proves nothing when it stays quiet on real code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    /// The bucket applies every owner write whatever its guard, so two
    /// nodes can both win one epoch. Caught by `two-writers`.
    IgnoreCasGuard,
    /// An owner write answers `Applied` but never reaches the bucket. Caught
    /// by `unclaimed-runtime`.
    PhantomClaim,
    /// `Publish` answers success without registering the runtime. Caught by
    /// `local-without-runtime`.
    SkipPublish,
    /// `AwaitDurable` answers at once, before any upload. Caught by
    /// `ack-before-durable` and `read-before-durable`.
    AckBeforeUpload,
    /// A restore reads the prefix below the newest one, missing the last
    /// owner's writes. Caught by `lost-write`.
    StaleRestore,
    /// A read answers without telling the gate what it saw, so it can
    /// reveal writes that are not durable. Caught by `read-before-durable`.
    ReadsBypassGate,
    /// `VerifyOwnership` answers `Ok` without reading the owner record, so a
    /// node that lost the cell still acknowledges into its old epoch.
    /// Caught by `unverified-ack`, and by `late-ack` once a successor has
    /// opened.
    BlindVerify,
    /// The bucket rejects every owner write: nothing is unsafe, but no cell
    /// is ever served. Caught by `liveness`.
    RejectClaims,
    /// A restore loses the first write of its chain: a hole no database
    /// ever held. Caught by `torn-restore`.
    TornRestore,
    /// An owner write keeps the epoch the record already had. Caught by
    /// `epoch-reused`.
    StaleEpoch,
    /// The shell reuses a successful ownership read for later outputs in
    /// that cell epoch, even after a peer took over. Caught by `stale-read`.
    ReuseOwnershipProof,
    /// A WebSocket the core asks to close is reported closed but stays
    /// open. Caught by `evicted-pinned` when a drain then evicts its cell.
    PhantomSocketClose,
    /// The shell never tells the core about a cell's alarm: every report
    /// and every restore says there is none. Caught by `alarm-not-fired`.
    AlarmsUnreported,
    /// A follower confirms as many writes as it was sent, but fsyncs a
    /// different last write. Caught by `unverified-ack` and
    /// `fleet-proof-unbacked`, which compare what the fleet holds write for
    /// write, not only its length.
    FollowerCorrupts,
    /// A handler's error answer goes straight to its client, past the
    /// output gate, as it did before `FailedInTurn`. Caught by
    /// `read-before-durable`.
    ErrorsBypassGate,
    /// A wake entry write answers success but writes nothing. Caught by
    /// `uncovered-alarm` when the cell is then evicted, and by
    /// `crash-uncovered-alarm` when its process dies.
    LostWakeEntry,
    /// An eviction stops the runtime but leaves it in the registry. Caught
    /// by `evicted-but-serving`.
    StaleRegistry,
    /// `RecoverNodeLog` answers at once without recovering anything, so a
    /// takeover restores a bucket that lacks the dead owner's fleet-acked
    /// writes. Caught by `lost-write`.
    SkipLogRecovery,
    /// A follower accepts appends after recovery sealed it. Fresh output
    /// ownership checks can prevent a late ack, but the follower contract
    /// itself must still be checked. Caught by `append-after-seal`.
    FollowerIgnoresSeal,
    /// A peer answers a handoff offer that it accepted the moment the offer
    /// arrives, at the next epoch, without claiming the cell. Caught by
    /// `unclaimed-handoff`.
    AcceptUnclaimed,
    /// A retirement certificate is raised to the alarm the core settled on
    /// without its proof: durable in the bucket, and owned. Its entries
    /// below go while the bucket may still hold an older alarm. Caught by
    /// `alarm-undiscoverable`.
    RetireUnproven,
    /// A restore opens the newest eviction snapshot of any earlier epoch,
    /// even after a takeover, so it misses what other owners wrote since.
    /// Caught by `lost-write`.
    StaleSnapshot,
    /// Epoch GC plans as if the owner's own epoch were the restore chain's
    /// base, without the listing that proves it, so it can delete the base a
    /// restore still needs. Caught by `base-deleted`.
    GcUnlisted,
    /// The collector deletes every wake entry it lists, retired or not.
    /// Caught by `alarm-undiscoverable`.
    CollectUnretired,
    /// A bundle flush counts as durable without the re-read that proves
    /// the session's log was still open when it landed, so a fenced leader
    /// releases writes no recovery drains. Caught by `bundle-credit-unheld`
    /// at the credit. A read released on it later fails
    /// `read-before-durable`, but only on schedules too fragile to pin.
    CreditAfterSeal,
    /// A degraded shipper reopens its log before the bucket holds what it
    /// shipped, so the new epoch's recovery finds no witness to the old
    /// epoch's fleet acks and needs none. Caught by `lost-write`.
    ReopenUntiered,
    /// Recovery declares a bounded loss without waiting for the followers
    /// that might come back, forgiving writes their disks still hold.
    /// Caught by `unjustified-loss`.
    LossWithoutWaiting,
    /// A fleet proof credits the gate as soon as the followers confirm,
    /// without waiting for the lease write that marks the record as maybe
    /// having fleet acks. Caught by `credit-before-activation`.
    CreditBeforeActivation,
    /// Bundle GC deletes every bundle of its session, covered or not.
    /// Caught by `bundle-deleted-uncovered`.
    GcUncovered,
    /// A restore takes the newest epoch that opens at the first position
    /// for the whole chain, and drops the paged epochs that continue it.
    /// Caught by `lost-write`.
    NewestBase,
    /// Epoch GC plans as if the chain's newest epoch were its base, as it
    /// could when no epoch continued a chain, and deletes what a paged
    /// epoch continues. Caught by `unrestorable`.
    GcChainHead,
    /// A donor claims the drain token over another's live claim. Caught by
    /// `donors-overlap`.
    IgnoreDrainToken,
    /// The readiness gate reads another node's released claim as live.
    /// Caught by `ready-stuck`.
    GateReadsReleasedClaim,
    /// The readiness gate stops asking after one unsettled read. Caught by
    /// `ready-stuck`.
    GateStopsAsking,
    /// The shell drops the lease renewal timer the core arms while it holds
    /// no lease, so a process whose first lease write failed never asks
    /// again, and never halts. Caught by `zombie-process`.
    DropLeaseRetry,
    /// The shell stamps an alarm timer's firing a second late on the wall
    /// clock, so the core takes an alarm a second early for due. Caught by
    /// `alarm-not-due`.
    AlarmClockAhead,
    /// The shell drops the core's release of a handler's call to a third
    /// party, so the call waits forever. Caught by `unresolved`.
    LostFetchRelease,
    /// An alarm handler that does not re-arm commits without consuming its
    /// alarm, so the alarm fires again and its call goes out twice. Caught
    /// by `alarm-call-repeated`.
    KeepConsumedAlarm,
    /// The shell repairs a lost owner record past the gap at the first read
    /// that finds it gone and answers the read with it, so the core never
    /// checks the owner's lease, while the owner's ownership read still
    /// vouches for its outputs. Caught by `answer-after-repair`.
    RepairUnderLiveOwner,
    /// The shell condemns heaps but never tells the core, so their cells
    /// stay in them. Caught by `condemned-heap-kept`.
    CondemnedHeapsUnreported,
    /// The core gets no drain grace and a deploy maximum age of zero, so it
    /// cuts the work a drain or a deploy finds running, as celld did.
    /// Caught by `work-cut-early`.
    CutWorkEarly,
    /// A start fails on a database with a bad sector without saying it
    /// failed on storage (`RuntimeFailure::Failed`), as when a rollback's
    /// error hid the I/O error (celld a786d81). The core cleans the cell up instead of discarding
    /// it, and the cleanup's capture, which reads the WAL and not that
    /// page, keeps the database as a local base. Caught by
    /// `kept-unreadable-base`.
    StartFailureUnreported,
    /// A cleanup whose final capture cannot read its database retries
    /// forever instead of reporting `RuntimeStopFailed`, as celld did
    /// before its release named the storage error. The cell never leaves
    /// `Cleaning`. Caught by `liveness`.
    CleanupRetriesUnreadable,
    /// The bucket applies a release of an owner record and the shell
    /// reports it failed (`Failure::Definite`), as production maps every
    /// release error, an applied write with a lost response included. The
    /// core keeps the cell dormant over a record that no longer names it.
    /// Caught by `held-cell-unrecorded`.
    DropReleaseReply,
    /// An owner's write of its own lost record back answers success but
    /// never reaches the bucket, so peers hold the record for a lease and
    /// repair it past the gap. Caught by `lost-record-unrepaired`.
    OwnerRepairUnwritten,
    /// A stopped cell's memory stays in the process's samples, as SQLite's
    /// freed pages on the allocator's free lists did before the trim
    /// (`main.rs`), so a cut yields nothing and the latch holds with idle
    /// cells left. Caught by `walkdown-wedged`.
    RetainedOnClose,
    /// The shell nudges the core to renew its lease after every lease
    /// write that applies, so renewals follow one another as fast as the
    /// bucket answers. Caught by `bucket-ops-over-budget`.
    LeaseNudgeEcho,
    /// The lost-record read and the first-claim re-list find no LTX, as
    /// one LIST that missed every object would (the system DST's
    /// `HideLtx`): a missing record beside LTX reads as never owned, and a
    /// first claim lands at epoch 1 over it. Caught by `epoch-reused` and
    /// `two-writers`.
    HideLtx,
    /// The ingress takes a forward that failed after the peer admitted it
    /// for one that never connected, as a mis-classified error would
    /// (`classify_remote_attempt`), and sends it again. Caught by
    /// `handler-ran-twice`.
    RetryAmbiguousForward,
    /// A handoff's abort of a forwarded request whose handler already runs
    /// answers the ingress `409 stale route`, so it dispatches the request
    /// again. Caught by `handler-ran-twice`.
    AbortBouncesStale,
    /// A streaming handler's chunks after its head take no ticket of their
    /// own: they leave at once, on the head's release, as the bug S15's
    /// comment describes (`types.rs`). Caught by `chunk-before-durable` and
    /// `read-before-durable`, with `Extra::Streams`.
    StreamOneTicket,
    /// A streaming handler takes its next chunk's ticket on the previous
    /// chunk's gate request while that one is still held: two tickets on
    /// one `(request, channel)`. Production keeps the newer output under
    /// that key (`actor.rs`), so the older barrier's release lets the newer
    /// chunk out. With validation on, `State::validate` stops the run
    /// ("two outputs held"); with it off, `read-before-durable` catches it.
    /// With `Extra::Streams`.
    TwoTicketsOneKey,
}

impl Mutation {
    pub const ALL: [Mutation; 52] = [
        Mutation::IgnoreCasGuard,
        Mutation::PhantomClaim,
        Mutation::SkipPublish,
        Mutation::AckBeforeUpload,
        Mutation::StaleRestore,
        Mutation::ReadsBypassGate,
        Mutation::BlindVerify,
        Mutation::RejectClaims,
        Mutation::TornRestore,
        Mutation::StaleEpoch,
        Mutation::ReuseOwnershipProof,
        Mutation::StaleRegistry,
        Mutation::PhantomSocketClose,
        Mutation::LostWakeEntry,
        Mutation::AlarmsUnreported,
        Mutation::SkipLogRecovery,
        Mutation::FollowerIgnoresSeal,
        Mutation::ErrorsBypassGate,
        Mutation::FollowerCorrupts,
        Mutation::AcceptUnclaimed,
        Mutation::RetireUnproven,
        Mutation::StaleSnapshot,
        Mutation::GcUnlisted,
        Mutation::CollectUnretired,
        Mutation::CreditAfterSeal,
        Mutation::ReopenUntiered,
        Mutation::LossWithoutWaiting,
        Mutation::CreditBeforeActivation,
        Mutation::GcUncovered,
        Mutation::NewestBase,
        Mutation::GcChainHead,
        Mutation::IgnoreDrainToken,
        Mutation::GateReadsReleasedClaim,
        Mutation::GateStopsAsking,
        Mutation::DropLeaseRetry,
        Mutation::AlarmClockAhead,
        Mutation::LostFetchRelease,
        Mutation::KeepConsumedAlarm,
        Mutation::RepairUnderLiveOwner,
        Mutation::CondemnedHeapsUnreported,
        Mutation::CutWorkEarly,
        Mutation::StartFailureUnreported,
        Mutation::CleanupRetriesUnreadable,
        Mutation::DropReleaseReply,
        Mutation::OwnerRepairUnwritten,
        Mutation::RetainedOnClose,
        Mutation::LeaseNudgeEcho,
        Mutation::HideLtx,
        Mutation::RetryAmbiguousForward,
        Mutation::AbortBouncesStale,
        Mutation::StreamOneTicket,
        Mutation::TwoTicketsOneKey,
    ];
}

/// A workload or clock addition a run may make (`SimConfig::with_extras`).
/// `swarm` turns each on in its share of the seeds (`Extra::swarm_share`);
/// `--extras NAME[,NAME…|all]` forces the named ones on in every seed, to
/// bisect a failure. On, an extra takes its settings from a stream of its
/// own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Extra {
    /// Handlers that stream, write after their answer left, and call
    /// `storage.sync()` (`streamed-chunk-gated`).
    Streams,
    /// A node leaves for good in the calm window (`departed-member-released`).
    ScaleIn,
    /// A node with a new name joins mid-run.
    ScaleOut,
    /// A process crashes once the fleet has settled, with no other fault
    /// (`takeover-within-bound`).
    CalmCrash,
    /// One machine's monotonic time runs at a quarter speed
    /// (`clock-envelope-enforced`): its leases outlive their published
    /// expiry, so its leased releases are judged with the clock excuse.
    SlowMono,
    /// Monotonic clocks start low (`mono-origin-invariant`).
    LowMono,
    /// A minute of client traffic after the fleet settles
    /// (`no-false-failure-when-quiet`).
    Quiet,
    /// Freed memory leaves the samples late, and partly only at a trim
    /// (`memory-walkdown-terminates`). Turns the memory model on.
    LaggedMemory,
    /// A long tail of cells clients read once in a while
    /// (`core-state-bounded-by-live-work`).
    ManyCells,
}

impl Extra {
    pub const ALL: [Extra; 9] = [
        Extra::Streams,
        Extra::ScaleIn,
        Extra::ScaleOut,
        Extra::CalmCrash,
        Extra::SlowMono,
        Extra::LowMono,
        Extra::Quiet,
        Extra::LaggedMemory,
        Extra::ManyCells,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Extra::Streams => "streams",
            Extra::ScaleIn => "scale-in",
            Extra::ScaleOut => "scale-out",
            Extra::CalmCrash => "calm-crash",
            Extra::SlowMono => "slow-mono",
            Extra::LowMono => "low-mono",
            Extra::Quiet => "quiet",
            Extra::LaggedMemory => "lagged-memory",
            Extra::ManyCells => "many-cells",
        }
    }

    /// A comma-separated list of names, or `all`.
    pub fn parse(list: &str) -> Result<Vec<Extra>, String> {
        if list == "all" {
            return Ok(Extra::ALL.to_vec());
        }
        let mut extras = Vec::new();
        for name in list.split(',') {
            let extra = (Extra::ALL.iter())
                .find(|extra| extra.name() == name)
                .ok_or_else(|| format!("no extra {name}: {:?}", Extra::ALL.map(Extra::name)))?;
            if !extras.contains(extra) {
                extras.push(*extra);
            }
        }
        extras.sort();
        Ok(extras)
    }

    /// The share of seeds `swarm` turns this extra on in. The ones that
    /// cost most, or mostly raise the rate of a known core bug, less often:
    /// many cells make runs slower and multiply `exceeds release ceiling`
    /// fivefold, a departure triples it.
    fn swarm_share(self) -> f64 {
        match self {
            Extra::ManyCells => 0.1,
            Extra::ScaleIn => 0.2,
            _ => 0.25,
        }
    }

    /// The salt of this extra's streams: its settings', and, xor-ed with
    /// one more bit, the run's, and, xor-ed with another, `swarm`'s choice
    /// of it.
    fn salt(self) -> u64 {
        0x4558_5452_4100_0000 + ((self as u64) << 8)
    }

    /// The stream the world draws this extra's choices from while it runs.
    pub(crate) fn stream(self, seed: u64) -> Rng {
        Rng::new(seed ^ self.salt() ^ 0x80)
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
            extras: Vec::new(),
            stream_probability: 0.0,
            departure_ms: None,
            join_ms: None,
            calm_crash_ms: None,
            slow_mono_node: None,
            low_mono_origin: false,
            lagged_memory: false,
            tail_cells: 0,
            tail_share: 0.0,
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

    /// One configuration drawn from the seed (swarm testing). Each seed
    /// turns on a different subset of faults at different strengths, and
    /// sizes the fleet and the core differently, so a sweep reaches
    /// combinations that one fixed mix would rarely produce: a run with
    /// only partitions finds what a run full of crashes hides.
    ///
    /// The draw uses its own stream, so the run itself replays exactly as
    /// it would with the same config passed by hand.
    pub fn swarm(seed: u64) -> Self {
        Self::swarm_forcing(seed, &[])
    }

    /// `swarm`'s configuration of `seed` with `forced` on as well as the
    /// extras it drew (`--swarm --extras`), to bisect a failure.
    pub fn swarm_forcing(seed: u64, forced: &[Extra]) -> Self {
        Self::swarm_without_extras(seed).with_swarm_extras(seed, forced)
    }

    /// `swarm`'s draw before it turns on extras (`Extra`), mixed TTLs and
    /// misreported releases: how a seed the suite pins from before they
    /// joined the swarm runs.
    pub fn swarm_without_extras(seed: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0x5357_4152_4d00_0000);
        let r = &mut rng;
        let ttl_ms = *r.pick(&[2_000, 3_000, 5_000, 10_000]).unwrap();
        let mut faults = Faults::draw(r, ttl_ms);
        // Each of these is drawn from a stream of its own (`drawn`), so that
        // every other draw of a seed stays what it was before it was added.
        // Slow followers:
        if let Some(mut gray) = drawn(seed, 0x4752_4159_0000_0000) {
            faults.gray_followers = gray.range(1, 6) as f64;
            faults.max_gray_ms = gray.range(2_000, 15_000);
            faults.gray_latency_ms = gray.range(30, 3_000);
        }
        // Memory surges.
        if let Some(mut surging) = drawn(seed, 0x5355_5247_0000_0000) {
            faults.surges = *surging.pick(&[3.0, 10.0]).unwrap();
            faults.max_surge_mb = *surging.pick(&[100, 400]).unwrap();
        }
        // Failed swap restarts.
        if let Some(mut starting) = drawn(seed, 0x5354_4152_5400_0000) {
            faults.start_failures = *starting.pick(&[0.1, 0.5]).unwrap();
        }
        // Failed starts of any other kind.
        if let Some(mut cold) = drawn(seed, 0x434f_4c44_5354_0000) {
            faults.cold_start_failures = *cold.pick(&[0.05, 0.2]).unwrap();
        }
        // Slow starts.
        if let Some(mut slow) = drawn(seed, 0x534c_4f57_0000_0000) {
            faults.slow_starts = *slow.pick(&[0.02, 0.1]).unwrap();
            faults.max_slow_start_ms = *slow.pick(&[20_000, 30_000]).unwrap();
        }
        // Failed publishes.
        if let Some(mut publishing) = drawn(seed, 0x5055_424c_0000_0000) {
            faults.publish_failures = *publishing.pick(&[0.02, 0.1]).unwrap();
        }
        // Failed reuses of a local database.
        if let Some(mut reusing) = drawn(seed, 0x5245_5553_4500_0000) {
            faults.reuse_failures = *reusing.pick(&[0.1, 0.5]).unwrap();
        }
        // Unreadable local databases.
        if let Some(mut failing) = drawn(seed, 0x4549_4f00_0000_0000) {
            faults.storage_failures = *failing.pick(&[0.002, 0.02]).unwrap();
        }
        // Lost owner records.
        if let Some(mut losing) = drawn(seed, 0x4c4f_5354_0000_0000) {
            faults.lost_records = *losing.pick(&[2.0, 6.0]).unwrap();
        }
        // Condemned heaps.
        if let Some(mut condemning) = drawn(seed, 0x4845_4150_0000_0000) {
            faults.condemns = *condemning.pick(&[2.0, 6.0]).unwrap();
        }
        // Forwards that fail after the peer admitted them.
        if let Some(mut breaking) = drawn(seed, 0x414d_4249_4700_0000) {
            faults.ambiguous_forwards = *breaking.pick(&[0.02, 0.1]).unwrap();
        }
        // A drain grace: an operator's setting.
        let drain_grace_ms = drawn(seed, 0x4752_4143_4500_0000)
            .map_or(0, |mut grace| *grace.pick(&[2_000, 10_000]).unwrap());
        // A low log recovery limit: an operator's setting.
        let log_recovery_attempts = drawn(seed, 0x5245_434f_5600_0000)
            .map_or(240, |mut recovering| *recovering.pick(&[1, 3]).unwrap());
        // Background alarm writes.
        let background_alarms = drawn(seed, 0x4241_434b_0000_0000).map_or(0.0, |mut background| {
            *background.pick(&[0.05, 0.2]).unwrap()
        });
        // Production's alarm residency, with alarms set far ahead: a cell
        // armed for later in the window stays resident, and idle eviction
        // must pass over it to the cells that are not.
        let (alarm_resident_ms, far_alarms) = drawn(seed, 0x414c_4152_4d00_0000).map_or(
            (Self::QUICK_ALARM_RESIDENT_MS, 0.0),
            |mut window| {
                (
                    *window.pick(&[60_000, 3_600_000]).unwrap(),
                    *window.pick(&[0.2, 0.5]).unwrap(),
                )
            },
        );
        // Paging.
        let paged = drawn(seed, 0x5041_4745_0000_0000)
            .map_or(0.0, |mut paging| *paging.pick(&[0.3, 1.0]).unwrap());
        Self {
            nodes: r.range(2, 5) as usize,
            cells: r.range(2, 10) as usize,
            ttl_ms,
            faults,
            store_latency_ms: (1, *r.pick(&[10, 40, 120]).unwrap()),
            request_gap_ms: (2, r.range(20, 120)),
            max_resident: r.range(2, 8) as usize,
            max_activations: r.range(1, 4) as usize,
            sticky_eviction: r.chance(0.5),
            idle_evict_ms: r.chance(0.3).then(|| r.range(500, 5_000)),
            alarm_resident_ms,
            far_alarms,
            drain_grace_ms,
            log_recovery_attempts,
            background_alarms,
            // Drawn last, so the draws above keep the shapes they had.
            cancel_probability: *r.pick(&[0.0, 0.02, 0.1]).unwrap(),
            // A quarter of the seeds: see `chaos`.
            websocket_probability: *r.pick(&[0.0, 0.0, 0.0, 0.005]).unwrap(),
            effect_probability: *r.pick(&[0.0, 0.1, 0.5]).unwrap(),
            worker_probability: *r.pick(&[0.0, 0.1, 0.3]).unwrap(),
            alarm_probability: *r.pick(&[0.0, 0.05, 0.2]).unwrap(),
            operator: Operator::draw(r),
            fleet: r.chance(0.5),
            memory: r.chance(0.5).then(|| Memory::with_room(r.range(1, 4))),
            error_probability: *r.pick(&[0.0, 0.05, 0.2]).unwrap(),
            epoch_gc_grace_ms: r.chance(0.5).then(|| *r.pick(&[0, 2_000, 10_000]).unwrap()),
            cells_per_heap: *r.pick(&[1, 2, 3, 32]).unwrap(),
            paged,
            // The same 20 s of faults and 25 s of calm as `crashing`.
            ..Self::crashing(0.0)
        }
    }
}

impl SimConfig {
    /// This configuration with what `swarm` draws last, each from a stream
    /// of its own, so a seed that draws none of them runs as
    /// `swarm_without_extras`: mixed TTLs and misreported releases in a
    /// quarter of the seeds each, and each extra in its share, or `forced`.
    fn with_swarm_extras(self, seed: u64, forced: &[Extra]) -> Self {
        let extras: Vec<Extra> = (Extra::ALL.into_iter())
            .filter(|extra| {
                let drawn = Rng::new(seed ^ extra.salt() ^ 0x40).chance(extra.swarm_share());
                drawn || forced.contains(extra)
            })
            .collect();
        let mut config = match Rng::new(seed ^ 0x4d49_5854_5357_0000).chance(0.25) {
            true => self.mixed_ttl(seed),
            false => self,
        };
        let mut misreporting = Rng::new(seed ^ 0x4d49_5352_4550_0000);
        if misreporting.chance(0.25) {
            config.faults.misreported_releases = *misreporting.pick(&[0.1, 0.5]).unwrap();
        }
        config.with_extras(seed, &extras)
    }

    /// This configuration with a TTL of its own for each node: node 0 a
    /// long one, node 1 a short one, and every other node either, drawn
    /// from `seed`'s own stream, so the draw moves nothing else. A finder
    /// with the short TTL holds a lost record for less than half the long
    /// one's vouching (`mixed-ttl-fleet-safe`). Judges' windows and
    /// restarts use the longest TTL, clock excuses the shortest.
    pub fn mixed_ttl(self, seed: u64) -> Self {
        let mut r = Rng::new(seed ^ 0x4d49_5854_544c_0000);
        let long = *r.pick(&[5_000, 10_000]).unwrap();
        let short = *r.pick(&[2_000, 3_000]).unwrap();
        let node_ttl_ms = (0..self.nodes)
            .map(|node| match node {
                0 => long,
                1 => short,
                _ => *r.pick(&[long, short]).unwrap(),
            })
            .collect();
        Self {
            ttl_ms: long,
            node_ttl_ms,
            ..self
        }
    }

    /// This configuration with `extras` on (`Extra`), each one's settings
    /// drawn from `seed`'s stream of its own, so one extra moves no draw of
    /// another, and none of the configuration's. A run that needs the
    /// fleet calm for a while after it settles lasts long enough for it.
    pub fn with_extras(mut self, seed: u64, extras: &[Extra]) -> Self {
        // When the fleet settles at the latest, as `World::settled_from`
        // reckons it: a lost bucket call's timeout after the chaos, or a
        // restart the chaos caused, up to three leases after it.
        let ttl = self.ttl_ms;
        let settled = self.chaos_ms + (15_000_u64).max(3 * ttl);
        let mut duration = self.duration_ms;
        for &extra in extras {
            let mut r = Rng::new(seed ^ extra.salt());
            match extra {
                Extra::Streams => {
                    self.stream_probability = *r.pick(&[0.1, 0.3]).unwrap();
                }
                Extra::ScaleIn => {
                    let after = r.range(0, 5_000);
                    self.departure_ms = Some(after);
                    duration = duration.max(settled + after + departure_bound_ms(ttl) + 4_000);
                }
                Extra::ScaleOut => {
                    self.join_ms = Some(r.range(1_000, self.chaos_ms + 10_000));
                }
                Extra::CalmCrash => {
                    let after = r.range(0, 2_000);
                    self.calm_crash_ms = Some(after);
                    // Its lease runs out, a request finds it, and the
                    // takeover's bound passes, while clients still send.
                    duration = duration.max(settled + after + 2 * ttl + 12_000);
                }
                Extra::SlowMono => {
                    self.slow_mono_node = Some(r.below(self.nodes as u64) as usize);
                }
                Extra::LowMono => self.low_mono_origin = true,
                Extra::Quiet => duration = duration.max(settled + 60_000),
                Extra::LaggedMemory => {
                    self.lagged_memory = true;
                    if self.memory.is_none() {
                        self.memory = Some(Memory::with_room(r.range(1, 4)));
                    }
                }
                Extra::ManyCells => {
                    self.tail_cells = 1_000;
                    duration = duration.max(self.duration_ms + TAIL_STOP_MS);
                    self.tail_share = *r.pick(&[0.2, 0.5]).unwrap();
                }
            }
        }
        Self {
            extras: extras.to_vec(),
            duration_ms: duration,
            ..self
        }
    }

    /// The lease TTL node `node` runs with.
    pub fn ttl_of(&self, node: usize) -> u64 {
        self.node_ttl_ms.get(node).copied().unwrap_or(self.ttl_ms)
    }
}

/// The many-cells tail reads nothing this long before the run ends, so the
/// tail's last reads settle before the judges look.
pub(crate) const TAIL_STOP_MS: u64 = 45_000;

/// How long after a node leaves for good its cells must be served
/// elsewhere and no live ensemble may name it (`departed-member-held`):
/// production's member-fate grace, `max(3·ttl, 20 s)` past the departed
/// lease's expiry (`node_log.rs`), one maintenance tick, and ten seconds.
pub(crate) fn departure_bound_ms(ttl_ms: u64) -> u64 {
    ttl_ms + (3 * ttl_ms).max(20_000) + 30_000 + 10_000
}

/// A draw of `SimConfig::swarm` added after the rest: from a stream of its
/// own, keyed by `salt`, so adding it moves no other draw of a seed. Half
/// the seeds turn it on, and draw its settings from the stream returned.
fn drawn(seed: u64, salt: u64) -> Option<Rng> {
    let mut rng = Rng::new(seed ^ salt);
    rng.chance(0.5).then_some(rng)
}

impl Faults {
    /// Whether these faults let clocks disagree by more than the ownership
    /// margin of a lease of `ttl_ms`: skewed by at least the margin between
    /// two machines, stepped, slowed, or suspended. A read the core released
    /// on its lease may then be stale (`docs/guarantees.md`). Each machine's
    /// fixed skew is within `max_skew_ms` either way, so two disagree by
    /// less than twice that; a suspend happens only to a paused process.
    pub fn clocks_can_disagree(&self, ttl_ms: u64) -> bool {
        2 * self.max_skew_ms >= ttl_ms / 3
            || self.clock_steps > 0.0
            || (self.suspend_probability > 0.0 && self.pauses > 0.0)
            || self.slow_mono_clock
    }

    /// A fault mix for one swarm seed: each fault on in about half the
    /// seeds, at a drawn strength. Pauses and partitions last up to three
    /// lease lifetimes, long enough for a peer to take cells over.
    fn draw(r: &mut Rng, ttl_ms: u64) -> Self {
        let maybe = |r: &mut Rng, lo: u64, hi: u64| {
            let rate = r.range(lo, hi) as f64;
            if r.chance(0.5) {
                rate
            } else {
                0.0
            }
        };
        let either = |r: &mut Rng, p: f64| if r.chance(0.5) { p } else { 0.0 };
        Self {
            crashes: maybe(r, 1, 6),
            wipe_probability: either(r, 0.3),
            pauses: maybe(r, 1, 8),
            max_pause_ms: ttl_ms * r.range(1, 3),
            suspend_probability: either(r, 0.5),
            partitions: maybe(r, 1, 6),
            max_partition_ms: ttl_ms * r.range(1, 3),
            clock_steps: maybe(r, 1, 4),
            max_clock_step_ms: r.range(100, 3_000),
            max_skew_ms: *r.pick(&[0, 50, 300]).unwrap(),
            // Keep the existing swarm configurations and random draws.
            slow_mono_clock: false,
            store_definite: either(r, 0.02),
            store_lost_request: either(r, 0.02),
            store_lost_response: either(r, 0.03),
            store_spike_probability: either(r, 0.02),
            store_spike_ms: r.range(500, 4_000),
            gray_followers: 0.0,
            max_gray_ms: 0,
            gray_latency_ms: 0,
            surges: 0.0,
            max_surge_mb: 0,
            start_failures: 0.0,
            cold_start_failures: 0.0,
            slow_starts: 0.0,
            max_slow_start_ms: 0,
            publish_failures: 0.0,
            reuse_failures: 0.0,
            storage_failures: 0.0,
            lost_records: 0.0,
            condemns: 0.0,
            ambiguous_forwards: 0.0,
            misreported_releases: 0.0,
        }
    }
}

impl Operator {
    /// An operator for one swarm seed: each act on in about half the
    /// seeds, at a drawn rate.
    fn draw(r: &mut Rng) -> Self {
        let mut maybe = |lo: u64, hi: u64| {
            let rate = r.range(lo, hi) as f64;
            if r.chance(0.5) {
                rate
            } else {
                0.0
            }
        };
        Self {
            evictions: maybe(1, 30),
            nudges: maybe(1, 30),
            drains: maybe(1, 4),
            rebalances: maybe(1, 30),
            preserves: maybe(1, 4),
            deploys: maybe(1, 6),
        }
    }
}

/// Counts of what a run did. A check that never had anything to look at
/// proves nothing, so the tests read these too.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub events: u64,
    pub requests: u64,
    /// Requests whose response was released to the client.
    pub answered: u64,
    /// Requests the core refused, or whose response it refused to release.
    pub failed: u64,
    /// Requests whose client gave up first.
    pub cancelled: u64,
    /// Writes a client was told succeeded.
    pub acked_writes: u64,
    /// Requests an ingress forwarded to another node.
    pub forwarded: u64,
    /// Forwards that came back without running: stale, full, unreachable.
    pub bounced: u64,
    pub crashes: u64,
    pub pauses: u64,
    pub partitions: u64,
    /// Bucket calls that failed, timed out or lost their answer.
    pub store_failures: u64,
    /// Databases restored from the bucket: each one is checked for lost
    /// writes.
    pub restored: u64,
    /// Of those, the ones that paged their cell.
    pub paged: u64,
    /// Epochs holding objects that restores' chain walks passed over,
    /// because a paged epoch's marker named an older source.
    pub passed_by_source: u64,
    /// Clean stop attempts that failed and tried again, and evictions a
    /// request took back before they published.
    pub stop_retries: u64,
    pub stops_abandoned: u64,
    /// Memory surges a process took.
    pub surges: u64,
    /// Owner records lost, and lost records a shell repaired.
    pub lost_records: u64,
    pub repaired_records: u64,
    /// Drains that claimed the drain token, drains that gave up waiting
    /// for it, and processes whose readiness opened.
    pub drain_claims: u64,
    pub drain_bypasses: u64,
    pub ready: u64,
    /// Databases opened from an eviction snapshot instead of the bucket.
    pub reused: u64,
    /// Evictions an operator asked for, and those that evicted.
    pub evictions: u64,
    pub evicted: u64,
    /// Graceful shutdowns, and cells a peer acquired from their donor.
    pub drains: u64,
    pub handed_off: u64,
    /// Planned replacements, and databases a replacement resumed in place.
    pub preserves: u64,
    pub resumed: u64,
    /// Alarm writes background tasks made.
    pub background_alarms: u64,
    /// WebSockets handlers opened.
    pub sockets: u64,
    /// New application generations nodes adopted.
    pub deploys: u64,
    /// Handlers' calls to third parties the gate let out.
    pub effects: u64,
    /// Worker requests, and those that ran in a resident cell's isolate.
    pub workers: u64,
    pub workers_resident: u64,
    /// Alarms handlers set, alarms that fired and were consumed, handler
    /// commits the gate proved, and the wake hints scans sent.
    pub alarms_set: u64,
    pub alarms_fired: u64,
    pub alarms_proven: u64,
    pub wake_hints: u64,
    /// Durability proofs the fleet gave, logs recovered after their leader
    /// died, and acknowledged writes lost to a declared bounded loss: every
    /// follower of a session gone with its disk.
    pub fleet_proofs: u64,
    pub log_recoveries: u64,
    pub fleet_losses: u64,
    /// Recoveries that waited behind another node's live claim, and claims
    /// taken over once their heartbeat went stale.
    pub recovery_waits: u64,
    pub recovery_takeovers: u64,
    /// Epoch prefixes epoch GC deleted.
    pub epochs_deleted: u64,
    /// Compaction rounds that folded bundle rows into a prefix, and
    /// bundles bundle GC deleted.
    pub compactions: u64,
    pub bundles_deleted: u64,
    /// Handlers' error answers that reached their clients.
    pub errors: u64,
    /// Load samples after which a node was shedding on memory pressure.
    pub shedding_samples: u64,
    /// Lost records whose live, vouching owner's repair was judged
    /// (`owner-repairs-lost-record`), and of those the ones repaired after
    /// more than half their bound: near misses.
    pub lost_repairs_judged: u64,
    pub lost_repairs_slow: u64,
    /// Takeovers of a dead owner's cell judged without excuse
    /// (`takeover-slow`).
    pub takeovers_judged: u64,
    /// Deploys whose moves were judged once their faults were over
    /// (`deploy-stuck`).
    pub deploys_judged: u64,
    /// Quiet windows of at least three leases whose bucket calls were
    /// judged, one per process (`bucket-ops-over-budget`).
    pub quiet_windows_judged: u64,
    /// Latched walk-downs judged after settle (`walkdown-wedged`).
    pub walkdowns_judged: u64,
    /// The shell's listings of LTX while the list lag is on
    /// (`SimConfig::list_lag_ms`), and of those (`restore-under-list-lag`):
    /// restores over a released record, and takeover restores, whose
    /// chain was shorter than the bucket held; and lost-record reads or
    /// first-claim re-lists that saw no LTX while the bucket held some, or
    /// an older newest epoch than it held.
    pub lagged_listings: u64,
    pub short_restores: u64,
    pub short_takeover_restores: u64,
    pub ltx_unlisted: u64,
    pub ltx_listed_stale: u64,
    /// Admissions of forwarded requests whose connection back to the
    /// ingress then broke (`Faults::ambiguous_forwards`), and applied
    /// releases reported as failed (`Faults::misreported_releases`).
    pub ambiguous_forwards: u64,
    pub misreported_releases: u64,
    /// Outputs streaming handlers sent after their answer
    /// (`Extra::Streams`): chunks and syncs the gate released, and the
    /// requests with at least two released outputs on one channel and a
    /// write between them.
    pub chunks: u64,
    pub syncs: u64,
    pub streams_written: u64,
    /// Nodes that left for good, and those whose departure was judged
    /// (`departed-member-held`); nodes that joined with a new name.
    pub departures: u64,
    pub departures_judged: u64,
    pub joins: u64,
    /// Crashes in the calm window (`Extra::CalmCrash`).
    pub calm_crashes: u64,
    /// Client answers in the quiet window, which `quiet-failure` judges.
    pub quiet_answers: u64,
    /// Latches whose walk-down took at least two cuts and then cleared, and
    /// latches that cleared only after more than five seconds.
    pub walkdowns_cleared: u64,
    pub walkdowns_slow: u64,
    /// The most distinct cells one ingress forwarded and never owned.
    pub forwarded_cells: u64,
}

/// What a run produced.
#[derive(Debug)]
pub struct Outcome {
    pub seed: u64,
    /// A hash of every event and effect, in order, with its time. Two runs
    /// of one seed must produce the same hash.
    pub trace_hash: u64,
    pub trace: Vec<String>,
    /// Processes that halted (self-fenced), as `node#incarnation`. A calm
    /// run has none.
    pub halts: Vec<String>,
    /// Nodes that held a live node lease when the run ended.
    pub authoritative: Vec<String>,
    /// A panic anywhere in the run, in a core or in the simulated shell,
    /// with its seed and time. A failed `State::validate` is one.
    pub panic: Option<String>,
    pub violations: Vec<Violation>,
    /// Hits on properties that are watched, not enforced: they never fail
    /// a run. See `checks.rs`.
    pub watched: Vec<Violation>,
    pub stats: Stats,
    /// The phase transitions the cores took (`coverage.rs`).
    pub coverage: coverage::Coverage,
    /// How many times the cores took each code probe, in `Probe::ALL`
    /// order (`celld_logic::Probe`).
    pub probes: [u64; celld_logic::Probe::COUNT],
    /// The extras the run made (`SimConfig::extras`).
    pub extras: Vec<Extra>,
    /// Every client request, by its number, and how it ended: `ok`, an
    /// error kind, `failed` or `cancelled`. Liveness goals' requests are
    /// not listed.
    pub answers: Vec<(u64, &'static str)>,
}

impl Outcome {
    pub fn passed(&self) -> bool {
        self.panic.is_none() && self.violations.is_empty()
    }
}

pub fn run(seed: u64, config: &SimConfig) -> Outcome {
    world::World::new(seed, config.clone()).run()
}
