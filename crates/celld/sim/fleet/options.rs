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
}

impl Extras {
    const NAMES: [&'static str; 8] = [
        "lost-record",
        "drain",
        "alarms",
        "grace",
        "network",
        "storage",
        "hang",
        "bundles",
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
            // From a stream of its own.
            "grace" => {
                use rand::{Rng as _, SeedableRng as _};
                let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0x6ace_d4a1);
                self.drain_grace_ms = if rng.gen_bool(0.5) { 2_000 } else { 10_000 };
            }
            other => panic!("no extra {other}; there are {:?}", Self::NAMES),
        }
    }

    /// The extras `spec` asks for in the run of `seed`: a comma-separated
    /// list of names, `all`, or `swarm`, which gives each seed its own
    /// subset, each extra with even odds.
    pub(super) fn parse(spec: &str, seed: u64) -> Self {
        use rand::{Rng as _, SeedableRng as _};
        let mut extras = Self::default();
        match spec {
            "" => {}
            "all" => Self::NAMES.iter().for_each(|name| extras.set(name, seed)),
            "swarm" => {
                let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0x5a17_e87a);
                for name in Self::NAMES {
                    if rng.gen_bool(0.5) {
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
