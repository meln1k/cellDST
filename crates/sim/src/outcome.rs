//! What a run produced (`Outcome`), and what it did (`Stats`).

use celld_logic::RequestError;

use crate::{coverage, Extra, Violation};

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
    /// Admissions of forwarded requests whose connection back to the
    /// ingress then broke (`Faults::ambiguous_forwards`), and applied
    /// releases reported as failed (`Faults::misreported_releases`).
    pub ambiguous_forwards: u64,
    pub misreported_releases: u64,
    /// What the watched judges that need a situation looked at.
    pub judged: Judged,
    /// The shell's listings under the list lag.
    pub listings: Listings,
    /// What the extras did.
    pub extras: ExtraStats,
}

/// What the watched judges that need a situation looked at (`Stats`).
#[derive(Clone, Debug, Default)]
pub struct Judged {
    /// Lost records whose live, vouching owner's repair was judged
    /// (`lost-record-unrepaired`), and of those the ones repaired after
    /// more than half their bound: near misses.
    pub lost_repairs: u64,
    pub lost_repairs_slow: u64,
    /// Takeovers of a dead owner's cell judged without excuse
    /// (`takeover-slow`).
    pub takeovers: u64,
    /// Deploys whose moves were judged once their faults were over
    /// (`deploy-stuck`).
    pub deploys: u64,
    /// Quiet windows of at least three leases whose bucket calls were
    /// judged, one per process (`bucket-ops-over-budget`).
    pub quiet_windows: u64,
    /// Latched walk-downs judged after settle (`walkdown-wedged`); latches
    /// whose walk-down took at least two cuts and then cleared, and latches
    /// that cleared only after more than five seconds.
    pub walkdowns: u64,
    pub walkdowns_cleared: u64,
    pub walkdowns_slow: u64,
    /// Departures judged (`departed-member-held`).
    pub departures: u64,
}

/// The shell's listings of LTX while the list lag is on
/// (`SimConfig::list_lag_ms`), and of those: restores over a released
/// record, and takeover restores, whose chain was shorter than the bucket
/// held (`restore-listing-behind`); and lost-record reads or first-claim
/// re-lists that saw no LTX while the bucket held some, or an older newest
/// epoch than it held (`epoch-reused`).
#[derive(Clone, Debug, Default)]
pub struct Listings {
    pub lagged: u64,
    pub short_restores: u64,
    pub short_takeover_restores: u64,
    pub ltx_unlisted: u64,
    pub ltx_listed_stale: u64,
}

/// What the extras did (`Stats`).
#[derive(Clone, Debug, Default)]
pub struct ExtraStats {
    /// Outputs streaming handlers sent after their answer
    /// (`Extra::Streams`): chunks and syncs the gate released, and the
    /// requests with at least two released outputs on one channel and a
    /// write between them.
    pub chunks: u64,
    pub syncs: u64,
    pub streams_written: u64,
    /// Nodes that left for good, and nodes that joined with a new name.
    pub departures: u64,
    pub joins: u64,
    /// Crashes in the calm window (`Extra::CalmCrash`).
    pub calm_crashes: u64,
    /// Client answers in the quiet window, which `quiet-failure` judges.
    pub quiet_answers: u64,
    /// The most distinct cells one ingress forwarded and never owned.
    pub forwarded_cells: u64,
}

/// How a client request ended (`Outcome::answers`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Ok,
    /// The core refused it, with this error.
    Refused(RequestError),
    /// Its answer was refused, or its ingress or handler failed.
    Failed,
    /// Its client gave up first.
    Cancelled,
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
    /// Every client request, by its number, and how it ended. Liveness
    /// goals' requests are not listed.
    pub answers: Vec<(u64, Answer)>,
}

impl Outcome {
    pub fn passed(&self) -> bool {
        self.panic.is_none() && self.violations.is_empty()
    }
}
