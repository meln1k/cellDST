//! How a run's nodes are configured: the durability posture, epoch GC,
//! the extras and the planted bug, and how a sweep reads them from the
//! environment.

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
    /// Bundle GC downloads every bundle that left its node's row index
    /// again on each pass, as it did before it kept what they carry.
    RereadEvictedBundles,
    /// L0 GC deletes nothing.
    KeepCoveredL0,
    /// L0 GC deletes L0 objects no L1 object covers.
    DeleteUncoveredL0,
    /// L0 GC deletes an epoch's newest L0 object.
    DeleteNewestL0,
    /// Dead-node GC deletes a lease without its tombstone landing first
    /// (planted in the store: the tombstone answers as applied and changes
    /// nothing).
    GcSkipsTombstone,
    /// A conditional lease write that applied and then lost its response
    /// or answered late is reported to the core as rejected (planted in the
    /// store).
    LostLeaseAsRejected,
    /// Eager wake cleanup deletes the entry of the identity its retirement
    /// record keeps (`plant::Plant::InclusiveWakeRetire`).
    InclusiveWakeRetire,
    /// An alarm handler appends its marker and leaves the alarm
    /// unconsumed, so it runs again.
    UnconsumedAlarm,
    /// No durability proof of `do:c0` ever settles, so its writes hang.
    StuckProof,
    /// A graceful stop never releases the drain token.
    KeepDrainToken,
    /// A drain's grace ends where its handoff begins, so the core cancels
    /// running work at once.
    GraceFromHandOff,
    /// `OwnLog::write` waits for a later publication than its own
    /// (`Plant::OwnLogLaterSeq`), so every own-log write times out.
    OwnLogLaterSeq,
    /// Recovery's member-fate test never reads a lapsed member as long
    /// dead (`Plant::MemberNeverLongDead`).
    MemberNeverLongDead,
    /// A fleet acknowledgement credits once any ensemble member confirmed
    /// (`Plant::CreditAnyMember`).
    CreditAnyMember,
    /// The boot's fence recheck reads the node's own predecessor session as
    /// live (`Plant::OwnPredecessorLive`), so every attempt fails.
    OwnPredecessorLive,
    /// Recovery resumes its claim without a beat, declares loss without
    /// confirming the claim, and keeps it after refusing to seal
    /// (`Plant::StaleRecoveryClaim`).
    StaleRecoveryClaim,
    /// `is_io_failure` has no `LostFrames` arm
    /// (`plant::Plant::IgnoreLostFrames`).
    IgnoreLostFrames,
    /// Peer authentication's clock window is 1 s
    /// (`Plant::NarrowClockWindow`).
    NarrowClockWindow,
    /// The recovery listener refuses seal and tail too (a harness plant:
    /// `Serving::no_recovery_seal_tail`).
    NoRecoverySealTail,
    /// Compaction writes an L1 object without its last page (planted in
    /// the store).
    CompactionDropsLast,
    /// The wake collector deletes only an entry of the exact identity its
    /// cell's retirement record names (`plant::Plant::CollectorExactOnly`), so
    /// an entry an epoch change orphaned is never collected.
    CollectorExactOnly,
    /// The paged reader drops the newest commit's top page from its page
    /// map (`p < header.commit` in `celld_ltx::paged::build_page_map`;
    /// planted in the judge's paged reader, which stands in for it).
    PagedDropsTop,
    /// A node refuses a peer request signed for another node without
    /// marking the route stale, so a recovery takes the refusal for an
    /// answer from the member whose address it reused.
    UnmarkedStaleOwner,
    /// A node's discard of the live databases of cells that moved on
    /// (`Effect::DiscardLocal`) deletes nothing.
    KeepMovedFiles,
}

impl Mutation {
    /// The bug `crate::plant` plants in the shell for this mutation, if it
    /// is one of those.
    pub(super) fn shell_plant(self) -> Option<crate::plant::Plant> {
        use crate::plant::Plant;
        Some(match self {
            Mutation::OwnLogLaterSeq => Plant::OwnLogLaterSeq,
            Mutation::MemberNeverLongDead => Plant::MemberNeverLongDead,
            Mutation::CreditAnyMember => Plant::CreditAnyMember,
            Mutation::OwnPredecessorLive => Plant::OwnPredecessorLive,
            Mutation::StaleRecoveryClaim => Plant::StaleRecoveryClaim,
            Mutation::IgnoreLostFrames => Plant::IgnoreLostFrames,
            Mutation::NarrowClockWindow => Plant::NarrowClockWindow,
            Mutation::CollectorExactOnly => Plant::CollectorExactOnly,
            Mutation::InclusiveWakeRetire => Plant::InclusiveWakeRetire,
            _ => return None,
        })
    }

    /// The bug this plants in L0 GC, if it is one: how it rewrites a pass's
    /// plan (`crate::ltx_repl::PlantedL0Gc`).
    pub(super) fn l0_gc(self) -> Option<crate::ltx_repl::PlantedL0Gc> {
        use celld_logic::l0_gc::{covers, is_marker, newest, spans, ListedL1, Plan};
        fn add(mut plan: Plan, l0: &[(u64, u64)], keep: impl Fn(usize) -> bool) -> Plan {
            plan.delete
                .extend((0..l0.len()).filter(|&index| keep(index)));
            plan.delete.sort_unstable_by_key(|&index| l0[index]);
            plan.delete.dedup();
            plan
        }
        fn keep_covered(mut plan: Plan, _: &[(u64, u64)], _: &[ListedL1], _: u64) -> Plan {
            plan.delete.clear();
            plan
        }
        // Every L0 object but the newest and the marker, covered or not.
        fn delete_uncovered(plan: Plan, l0: &[(u64, u64)], _: &[ListedL1], base: u64) -> Plan {
            let newest = newest(l0);
            add(plan, l0, |index| {
                Some(index) != newest && !is_marker(base, l0[index])
            })
        }
        // The newest L0 object too, once an L1 covers it.
        fn delete_newest(plan: Plan, l0: &[(u64, u64)], l1: &[ListedL1], _: u64) -> Plan {
            let spans = spans(l1.iter().map(|f| (f.min, f.max)).collect());
            let newest = newest(l0);
            add(plan, l0, |index| {
                Some(index) == newest && covers(&spans, l0[index])
            })
        }
        match self {
            Mutation::KeepCoveredL0 => Some(keep_covered),
            Mutation::DeleteUncoveredL0 => Some(delete_uncovered),
            Mutation::DeleteNewestL0 => Some(delete_newest),
            _ => None,
        }
    }
}

/// How a node proves a write durable before it acknowledges it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Posture {
    /// `CELLD_DURABILITY=bucket`: every acknowledgement takes a bucket
    /// proof.
    Bucket,
    /// `CELLD_DURABILITY=fleet`, the default: a follower's fsync is enough
    /// while the node has an ensemble.
    Fleet,
}

/// How a node is configured.
#[derive(Clone, Copy, Debug)]
pub(super) struct NodeOptions {
    pub(super) posture: Posture,
    /// Epoch GC (`CELLD_LTX_RETENTION_SECS`), with no grace.
    pub(super) epoch_gc: bool,
    pub(super) extras: Extras,
    /// The bug planted in the nodes, if any.
    pub(super) planted: Option<Mutation>,
}

impl NodeOptions {
    /// Whether `mutation` is planted.
    pub(super) fn planted(&self, mutation: Mutation) -> bool {
        self.planted == Some(mutation)
    }
}

impl From<Posture> for NodeOptions {
    fn from(posture: Posture) -> Self {
        Self {
            posture,
            epoch_gc: false,
            extras: Extras::default(),
            planted: None,
        }
    }
}

/// What a fleet run generates beyond its base faults and clients; some of
/// it configures the nodes. Each is off unless asked for. Which are on,
/// and the grace, come from streams seeded by the seed before the run; an
/// extra draws from the run's one stream only while it is on, so a run it
/// is off in stays the run it was before the extra existed: its trace hash
/// does not move.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Extras {
    /// Someone outside the fleet deletes a cell's owner record, and celld
    /// repairs it itself (`docs/guarantees.md`).
    pub(super) lost_record: bool,
    /// An operator stops nodes gracefully, as a rolling restart does: each
    /// drains and hands its cells to its peers before it exits.
    pub(super) drain: bool,
    /// Clients arm cells' alarms, and every node runs celld's wake-entry
    /// gate and waker.
    pub(super) alarms: bool,
    /// The `grace` extra: a drain lets running work finish for a grace of
    /// 2 or 10 s (`CELLD_DRAIN_GRACE_S`) before it cancels it. Without it
    /// the grace is 0, and a drain cancels at once.
    pub(super) drain_grace_ms: u64,
    /// Moonpool's network faults on the peer network, swarm-sampled per
    /// seed (`Chaos::Network`).
    pub(super) network: bool,
    /// Moonpool's storage faults on every node's disk, swarm-sampled per
    /// seed (`Chaos::Storage`).
    pub(super) storage: bool,
    /// Some bucket requests hang until production's client would give up
    /// (`StoreFaults::hang_per_mille`).
    pub(super) hang: bool,
    /// Every node runs the bundle loop (`CELLD_LOG_FLUSH_MS`), so a write
    /// is tiered into its session's bundles and bundle GC has work.
    pub(super) bundles: bool,
    /// Every node runs additive L1 compaction, and with it L0 GC.
    pub(super) compaction: bool,
    /// An unconditional PUT or DELETE whose response is lost lands again
    /// 0 to 30 s later (`StoreFaults::duplicate_late`).
    pub(super) dup: bool,
    /// The `stall` extra: once, one bucket request of one node is held for
    /// 70 s, past the 60 s maintenance watchdog, as a call without its
    /// timeout would be; and once, one node pauses for 31 to 40 s, past the
    /// 30 s recovery-claim TTL.
    pub(super) stall: bool,
    /// The `preserve` extra: an operator preserves nodes (`main.rs`'s
    /// `ShutdownMode::Preserve`), and each replacement boots from the
    /// clean-reload marker its predecessor wrote.
    pub(super) preserve: bool,
    /// The `scale` extra: one node leaves for good mid-run (moonpool
    /// retires it), and later a node of a new name joins.
    pub(super) scale: bool,
    /// The `mixed-ttl` extra: the seed of the stream each machine's lease
    /// TTL (`CELLD_TTL_MS`) is drawn from ([`Extras::ttl_ms`]).
    pub(super) mixed_ttl: Option<u64>,
    /// The `long-wait` extra: with `grace`, one append in four leaves
    /// `waitUntil` work of a drawn length up to 15 s, longer than the
    /// longest grace (`HostOptions::long_wait`).
    pub(super) long_wait: bool,
    /// The `far-alarms` extra, which turns on `alarms` too: a tenth of the
    /// arms are due past year 9999, as a `setAlarm` of a far JavaScript
    /// `Date` is.
    pub(super) far_alarms: bool,
}

impl Extras {
    const NAMES: [&'static str; 10] = [
        "lost-record",
        "drain",
        "alarms",
        "grace",
        "network",
        "storage",
        "hang",
        "bundles",
        "compaction",
        "far-alarms",
    ];

    /// The extras added after `NAMES`. `swarm` draws them from a stream of
    /// their own, after `NAMES`' draws, so a seed that draws none of them
    /// keeps the subset and the trace it had before they joined the swarm.
    /// Each is on in a quarter of the seeds: a stall or a scale-in makes a
    /// run slower to judge and noisier, and most seeds should run without.
    /// A new one is appended, so each earlier one keeps its draw.
    const LATER_NAMES: [&'static str; 6] = [
        "dup",
        "stall",
        "preserve",
        "scale",
        "mixed-ttl",
        "long-wait",
    ];

    fn set(&mut self, name: &str, seed: u64) {
        match name {
            "lost-record" => self.lost_record = true,
            "drain" => self.drain = true,
            "alarms" => self.alarms = true,
            "network" => self.network = true,
            "storage" => self.storage = true,
            "hang" => self.hang = true,
            "bundles" => self.bundles = true,
            "compaction" => self.compaction = true,
            "dup" => self.dup = true,
            "stall" => self.stall = true,
            "preserve" => self.preserve = true,
            "scale" => self.scale = true,
            "mixed-ttl" => self.mixed_ttl = Some(seed),
            "long-wait" => self.long_wait = true,
            // Far alarms are alarms: without them there is nothing to move.
            "far-alarms" => (self.alarms, self.far_alarms) = (true, true),
            // From a stream of its own.
            "grace" => {
                use rand::{Rng as _, SeedableRng as _};
                let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0x6ace_d4a1);
                self.drain_grace_ms = if rng.gen_bool(0.5) { 2_000 } else { 10_000 };
            }
            other => panic!(
                "no extra {other}; there are {:?} and {:?}",
                Self::NAMES,
                Self::LATER_NAMES
            ),
        }
    }

    /// The lease TTL of machine `rank`'s node: with the mixed-ttl extra,
    /// the `rank`th draw of a stream of its own, of TTLs from 2 to 30 s, so
    /// some finders hold for less than a third of an owner's TTL; else
    /// `LEASE_TTL_MS`.
    pub(super) fn ttl_ms(&self, rank: usize) -> u64 {
        use rand::{Rng as _, SeedableRng as _};
        let Some(seed) = self.mixed_ttl else {
            return super::node::LEASE_TTL_MS;
        };
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0x7711_5eed);
        let mut draw = || [2_000, 5_000, 10_000, 30_000][rng.gen_range(0..4)];
        (0..rank).for_each(|_| {
            draw();
        });
        draw()
    }

    /// The ranks of the machines a run of these extras may boot: the
    /// fleet's, and with the scale extra the one that joins.
    pub(super) fn ranks(&self) -> std::ops::Range<usize> {
        0..super::NODES.len() + usize::from(self.scale)
    }

    /// The extras `spec` asks for in the run of `seed`: a comma-separated
    /// list of names, `all`, or `swarm`, which gives each seed its own
    /// subset: each of `NAMES` with even odds, each of `LATER_NAMES` in a
    /// quarter of the seeds.
    pub(super) fn parse(spec: &str, seed: u64) -> Self {
        use rand::{Rng as _, SeedableRng as _};
        let mut extras = Self::default();
        match spec {
            "" => {}
            "all" => (Self::NAMES.iter())
                .chain(&Self::LATER_NAMES)
                .for_each(|name| extras.set(name, seed)),
            "swarm" => {
                let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0x5a17_e87a);
                for name in Self::NAMES {
                    if rng.gen_bool(0.5) {
                        extras.set(name, seed);
                    }
                }
                let mut later = rand::rngs::StdRng::seed_from_u64(seed ^ 0x1a7e_5a17);
                for name in Self::LATER_NAMES {
                    if later.gen_bool(0.25) {
                        extras.set(name, seed);
                    }
                }
            }
            names => names
                .split(',')
                .for_each(|name| extras.set(name.trim(), seed)),
        }
        extras
    }
}

/// What a sweep runs, from `CELLD_SIM_MUTATION`, `CELLD_SIM_POSTURE`,
/// `CELLD_SIM_EPOCH_GC` and `CELLD_SIM_EXTRAS`: each seed's node options.
pub(super) fn from_environment() -> impl Fn(u64) -> NodeOptions {
    let mutation = std::env::var("CELLD_SIM_MUTATION")
        .ok()
        .map(|name| match name.as_str() {
            "early-ack" => Mutation::EarlyAck,
            "blind-cas" => Mutation::BlindCas,
            "unverified-ack" => Mutation::UnverifiedAck,
            "hide-ltx" => Mutation::HideLtx,
            "eager-handoff-ack" => Mutation::EagerHandoffAck,
            "silent-alarm" => Mutation::SilentAlarm,
            "ungapped-repair" => Mutation::UngappedRepair,
            "reread-evicted-bundles" => Mutation::RereadEvictedBundles,
            "keep-covered-l0" => Mutation::KeepCoveredL0,
            "delete-uncovered-l0" => Mutation::DeleteUncoveredL0,
            "delete-newest-l0" => Mutation::DeleteNewestL0,
            "gc-skips-tombstone" => Mutation::GcSkipsTombstone,
            "lost-lease-as-rejected" => Mutation::LostLeaseAsRejected,
            "inclusive-wake-retire" => Mutation::InclusiveWakeRetire,
            "unconsumed-alarm" => Mutation::UnconsumedAlarm,
            "stuck-proof" => Mutation::StuckProof,
            "keep-drain-token" => Mutation::KeepDrainToken,
            "grace-from-hand-off" => Mutation::GraceFromHandOff,
            "compaction-drops-last" => Mutation::CompactionDropsLast,
            "collector-exact-only" => Mutation::CollectorExactOnly,
            "paged-drops-top" => Mutation::PagedDropsTop,
            "own-log-later-seq" => Mutation::OwnLogLaterSeq,
            "member-never-long-dead" => Mutation::MemberNeverLongDead,
            "credit-any-member" => Mutation::CreditAnyMember,
            "own-predecessor-live" => Mutation::OwnPredecessorLive,
            "stale-recovery-claim" => Mutation::StaleRecoveryClaim,
            "ignore-lost-frames" => Mutation::IgnoreLostFrames,
            "narrow-clock-window" => Mutation::NarrowClockWindow,
            "no-recovery-seal-tail" => Mutation::NoRecoverySealTail,
            "unmarked-stale-owner" => Mutation::UnmarkedStaleOwner,
            "keep-moved-files" => Mutation::KeepMovedFiles,
            other => panic!("no mutation {other}"),
        });
    let posture = match std::env::var("CELLD_SIM_POSTURE").as_deref() {
        Ok("fleet") => Posture::Fleet,
        Ok("bucket") | Err(_) => Posture::Bucket,
        Ok(other) => panic!("no posture {other}"),
    };
    let epoch_gc = std::env::var_os("CELLD_SIM_EPOCH_GC").is_some();
    let extras = std::env::var("CELLD_SIM_EXTRAS").unwrap_or_default();
    move |seed: u64| NodeOptions {
        posture,
        epoch_gc,
        extras: Extras::parse(&extras, seed),
        planted: mutation,
    }
}
