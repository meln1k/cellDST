//! What a run may add besides its faults and its workload (`Extra`), and
//! the settings each addition a run makes was drawn with (`ExtraPlan`).

use crate::{Memory, Rng};

/// A workload or clock addition a run may make (`SimConfig::with_extras`).
/// `swarm` turns each on in its share of the seeds (`Extra::swarm_share`);
/// `--extras NAME[,NAME…|all]` forces the named ones on in every seed, to
/// bisect a failure. On, an extra takes its settings from a stream of its
/// own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Extra {
    /// Handlers that stream, write after their answer left, and call
    /// `storage.sync()` (`chunk-before-durable`).
    Streams,
    /// A node leaves for good in the calm window (`departed-member-held`).
    ScaleIn,
    /// A node with a new name joins mid-run.
    ScaleOut,
    /// A process crashes once the fleet has settled, with no other fault
    /// (`takeover-slow`).
    CalmCrash,
    /// One machine's monotonic time runs at a quarter speed: its leases
    /// outlive their published expiry, so its leased releases are judged
    /// with the clock excuse (`leased-stale-read` and the other leased
    /// kinds).
    SlowMono,
    /// Monotonic clocks start low (`mono-origin-invariant`).
    LowMono,
    /// A minute of client traffic after the fleet settles
    /// (`quiet-failure`).
    Quiet,
    /// Freed memory leaves the samples late, and partly only at a trim
    /// (`walkdown-wedged`). Turns the memory model on.
    LaggedMemory,
    /// A long tail of cells clients read once in a while
    /// (`idle-entries-unbounded`).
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

    /// Whether `swarm` turns this extra on in `seed`.
    pub(crate) fn drawn_by_swarm(self, seed: u64) -> bool {
        Rng::new(seed ^ self.salt() ^ 0x40).chance(self.swarm_share())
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

/// The extras a run makes, each with the settings it was drawn with
/// (`ExtraPlan::draw`); the default makes none. Each setting lives here
/// alone: the world asks the plan whether an extra is on.
#[derive(Clone, Debug, Default)]
pub struct ExtraPlan {
    pub streams: Option<Streams>,
    pub scale_in: Option<ScaleIn>,
    pub scale_out: Option<ScaleOut>,
    pub calm_crash: Option<CalmCrash>,
    pub slow_mono: Option<SlowMono>,
    pub low_mono: bool,
    pub quiet: bool,
    pub lagged_memory: Option<LaggedMemory>,
    pub many_cells: Option<ManyCells>,
}

/// `Extra::Streams`: a client's handler streams with this chance.
#[derive(Clone, Copy, Debug)]
pub struct Streams {
    pub probability: f64,
}

/// `Extra::ScaleIn`: a node leaves for good this long after the fleet
/// settles.
#[derive(Clone, Copy, Debug)]
pub struct ScaleIn {
    pub after_ms: u64,
}

/// `Extra::ScaleOut`: a node with a new name joins at this time.
#[derive(Clone, Copy, Debug)]
pub struct ScaleOut {
    pub at_ms: u64,
}

/// `Extra::CalmCrash`: a process crashes this long after the fleet
/// settles.
#[derive(Clone, Copy, Debug)]
pub struct CalmCrash {
    pub after_ms: u64,
}

/// `Extra::SlowMono`: this machine's monotonic time runs at a quarter
/// speed.
#[derive(Clone, Copy, Debug)]
pub struct SlowMono {
    pub node: usize,
}

/// `Extra::LaggedMemory`: freed memory leaves the samples late. A run
/// without the memory model takes one with this much room.
#[derive(Clone, Copy, Debug)]
pub struct LaggedMemory {
    pub room: u64,
}

/// `Extra::ManyCells`: this many tail cells, and the share of client
/// requests that read one.
#[derive(Clone, Copy, Debug)]
pub struct ManyCells {
    pub cells: usize,
    pub share: f64,
}

impl ExtraPlan {
    /// `extras`, each one's settings drawn from `seed`'s stream of its
    /// own, so one extra moves no draw of another, and none of the
    /// configuration's. `nodes` and `chaos_ms` are the run's.
    pub fn draw(seed: u64, extras: &[Extra], nodes: usize, chaos_ms: u64) -> Self {
        let mut plan = Self::default();
        for &extra in extras {
            let mut r = Rng::new(seed ^ extra.salt());
            match extra {
                Extra::Streams => {
                    let probability = *r.pick(&[0.1, 0.3]).unwrap();
                    plan.streams = Some(Streams { probability });
                }
                Extra::ScaleIn => {
                    plan.scale_in = Some(ScaleIn {
                        after_ms: r.range(0, 5_000),
                    })
                }
                Extra::ScaleOut => {
                    let at_ms = r.range(1_000, chaos_ms + 10_000);
                    plan.scale_out = Some(ScaleOut { at_ms });
                }
                Extra::CalmCrash => {
                    plan.calm_crash = Some(CalmCrash {
                        after_ms: r.range(0, 2_000),
                    });
                }
                Extra::SlowMono => {
                    plan.slow_mono = Some(SlowMono {
                        node: r.below(nodes as u64) as usize,
                    });
                }
                Extra::LowMono => plan.low_mono = true,
                Extra::Quiet => plan.quiet = true,
                Extra::LaggedMemory => {
                    plan.lagged_memory = Some(LaggedMemory {
                        room: r.range(1, 4),
                    });
                }
                Extra::ManyCells => {
                    let share = *r.pick(&[0.2, 0.5]).unwrap();
                    plan.many_cells = Some(ManyCells {
                        cells: 1_000,
                        share,
                    });
                }
            }
        }
        plan
    }

    /// The extras this plan makes, in `Extra::ALL` order.
    pub fn extras(&self) -> Vec<Extra> {
        let on = [
            self.streams.is_some(),
            self.scale_in.is_some(),
            self.scale_out.is_some(),
            self.calm_crash.is_some(),
            self.slow_mono.is_some(),
            self.low_mono,
            self.quiet,
            self.lagged_memory.is_some(),
            self.many_cells.is_some(),
        ];
        (Extra::ALL.into_iter().zip(on))
            .filter_map(|(extra, on)| on.then_some(extra))
            .collect()
    }

    /// How long a run of `duration_ms` lasts with these extras: one that
    /// needs the fleet calm for a while after it settles, at `settled_ms`
    /// at the latest, lasts long enough for it. `ttl_ms` is the longest
    /// lease TTL.
    pub(crate) fn run_ms(&self, duration_ms: u64, settled_ms: u64, ttl_ms: u64) -> u64 {
        let scale_in = (self.scale_in)
            .map(|s| settled_ms + s.after_ms + crate::departure_bound_ms(ttl_ms) + 4_000);
        // Its lease runs out, a request finds it, and the takeover's bound
        // passes, while clients still send.
        let calm_crash = (self.calm_crash).map(|c| settled_ms + c.after_ms + 2 * ttl_ms + 12_000);
        let quiet = self.quiet.then_some(settled_ms + 60_000);
        let many_cells = self.many_cells.map(|_| duration_ms + crate::TAIL_STOP_MS);
        [scale_in, calm_crash, quiet, many_cells]
            .into_iter()
            .flatten()
            .fold(duration_ms, u64::max)
    }

    /// The memory model of a run whose configuration has `memory`: lagged
    /// memory turns it on.
    pub(crate) fn memory(&self, memory: Option<Memory>) -> Option<Memory> {
        memory.or(self
            .lagged_memory
            .map(|lagged| Memory::with_room(lagged.room)))
    }
}

/// The many-cells tail reads nothing this long before the run ends, so the
/// tail's last reads settle before the judges look.
pub(crate) const TAIL_STOP_MS: u64 = 45_000;

/// How long after a node with a lease of `ttl_ms` leaves for good the
/// fleet takes its member fate as decided: production's member-fate grace,
/// `max(3·ttl, 20 s)` past the departed lease's expiry (`node_log.rs`).
pub(crate) fn member_fate_ms(ttl_ms: u64) -> u64 {
    ttl_ms + (3 * ttl_ms).max(20_000)
}

/// How long after a node leaves for good its cells must be served
/// elsewhere and no live ensemble may name it (`departed-member-held`):
/// its member fate (`member_fate_ms`), one maintenance tick, and ten
/// seconds.
pub(crate) fn departure_bound_ms(ttl_ms: u64) -> u64 {
    member_fate_ms(ttl_ms) + 30_000 + 10_000
}
