//! Swarm testing: one configuration drawn from each seed
//! (`SimConfig::swarm`).

use crate::{Extra, Faults, Memory, Operator, Rng, SimConfig};

impl SimConfig {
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
        Self::swarm_base(seed).with_swarm_extras(seed, forced)
    }

    /// `swarm`'s draw before it turns on extras (`Extra`), mixed TTLs and
    /// misreported releases (`with_swarm_extras`).
    fn swarm_base(seed: u64) -> Self {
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

    /// This configuration with what `swarm` draws last, each from a stream
    /// of its own, so a seed that draws none of them runs as `swarm`'s
    /// base draw: mixed TTLs and misreported releases in a quarter of the
    /// seeds each, and each extra in its share, or `forced`. Undoing them is
    /// clearing `node_ttl_ms`, `Faults::misreported_releases` and `extras`.
    fn with_swarm_extras(self, seed: u64, forced: &[Extra]) -> Self {
        let extras: Vec<Extra> = (Extra::ALL.into_iter())
            .filter(|extra| extra.drawn_by_swarm(seed) || forced.contains(extra))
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
    /// one's vouching (`answer-after-repair`, `two-writers`). Judges'
    /// windows and restarts use the longest TTL, clock excuses the shortest
    /// (`SimConfig::longest_ttl`, `shortest_ttl`).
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
            node_ttl_ms,
            ..self
        }
    }
}

/// A draw of `SimConfig::swarm` added after the rest: from a stream of its
/// own, keyed by `salt`, so adding it moves no other draw of a seed. Half
/// the seeds turn it on, and draw its settings from the stream returned.
fn drawn(seed: u64, salt: u64) -> Option<Rng> {
    let mut rng = Rng::new(seed ^ salt);
    rng.chance(0.5).then_some(rng)
}

impl Faults {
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
