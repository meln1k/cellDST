//! One seed of the fleet, and `fleet_sweep`, which runs many.

use super::clients::{Clients, Verdict};
use super::coverage;
use super::faults::{Faults, STALL_MS};
use super::judge::FleetRun;
use super::node::CelldNode;
use super::options::{from_environment, NodeOptions};
use super::run::{Bundle, Config};
use super::{heal_ms, NODES, RUN_MS};
use moonpool_sim::{
    Attrition, AttritionScope, Chaos, ChaosMode, GrayFailure, NetworkFault, NetworkFaultMask,
    SimulationBuilder, StorageFault, StorageFaultMask,
};
use std::time::Duration;

/// What one seed came to: the fleet's verdict, when its checks ran, and
/// what moonpool itself found (a panic, a stall, an always-assertion).
pub(super) struct SeedRun {
    pub(super) fleet: Option<FleetRun>,
    pub(super) moonpool: Vec<String>,
}

/// Run seed `seed` of the fleet with nodes configured by `options`.
pub(super) fn run(seed: u64, options: NodeOptions) -> SeedRun {
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(NODES.len(), move || {
            Box::new(CelldNode {
                config: Config::fleet(options),
            })
        })
        .workload_factory(move || {
            Box::new(Clients {
                config: Config::fleet(options),
                verdict: judged.clone(),
            })
        })
        .fault_factory(move || {
            Box::new(Faults {
                config: Config::fleet(options),
            })
        })
        .enable_chaos(chaos(options))
        .network_fault_mask(NetworkFaultMask::all().without(NetworkFault::BitFlip))
        .storage_fault_mask(
            StorageFaultMask::all()
                .without(StorageFault::Corruption)
                .without(StorageFault::Misdirect)
                .without(StorageFault::PhantomWrite)
                .without(StorageFault::DiskFailure),
        )
        .chaos_duration(Duration::from_millis(RUN_MS));
    // The cores' facts and hint strikes reach the checks through each
    // process's observer, and moonpool's kills through its own record, so a
    // sweep captures no timeline and turns tracing off. A trace replay keeps
    // both, so the shipped code's logs remain there to debug it.
    let builder = if std::env::var_os("CELLD_SIM_TRACE").is_some() {
        builder
    } else {
        builder
            .capture_timeline(false)
            .trace_level(tracing::level_filters::LevelFilter::OFF)
    };
    simulate(seed, builder, &verdict, run_budget(options))
}

/// How long a run of `options` may take before moonpool's stall guard
/// ends it: the run's own length, with room for the workload's last checks,
/// and with the stall extra its hold and the boot ladder's backoff after it,
/// which the liveness check waits out (`Client::check_liveness`). A guard
/// that trips sooner ends a long healed replay.
pub(super) fn run_budget(options: NodeOptions) -> Duration {
    let backoff_ms = (options.extras.ranks())
        .map(|rank| 3 * options.extras.ttl_ms(rank))
        .max();
    let stall_ms = if options.extras.stall {
        STALL_MS + backoff_ms.unwrap_or_default()
    } else {
        0
    };
    Duration::from_millis(RUN_MS + heal_ms() + 60_000 + stall_ms)
}

/// Moonpool's chaos surfaces a run of `options` enables. The network and
/// storage ones only with their extras: a surface that is off draws
/// nothing, so a run without them keeps its trace. The masks keep what
/// celld can notice. A flipped bit on the peer network is what TCP's
/// checksum stops, and a corrupt, misdirected or phantom disk write is
/// what SQLite, which keeps no checksums, cannot see; celld claims nothing
/// against either. A disk that fails for good hangs every operation, as an
/// operator replaces the machine, so it reads as a wedge.
fn chaos(options: NodeOptions) -> Vec<Chaos> {
    let mut chaos = vec![
        Chaos::Attrition {
            config: attrition(),
            mode: ChaosMode::Swarm,
        },
        Chaos::Cpu(ChaosMode::Swarm),
        Chaos::GrayFailure {
            config: GrayFailure::new(1),
            mode: ChaosMode::Swarm,
        },
    ];
    if options.extras.network {
        chaos.push(Chaos::Network(ChaosMode::Swarm));
    }
    if options.extras.storage {
        chaos.push(Chaos::Storage(ChaosMode::Swarm));
    }
    chaos
}

/// The fleet's process faults, as moonpool's attrition: a crash that loses
/// what was not synced, or a machine that comes back with an empty disk,
/// down for 1 to 15 s (shorter and longer than the 10 s lease). A SIGTERM
/// is the drain extra's, so no graceful reboots.
/// `hint!` sites in shipped code strike through this regime.
fn attrition() -> Attrition {
    Attrition {
        prob_graceful: 0.0,
        prob_crash: 2.0,
        prob_wipe: 1.0,
        recovery_delay_ms: Some(1_000..15_000),
        grace_period_ms: None,
        scope: AttritionScope::PerProcess,
    }
}

/// Run `builder`'s simulation for seed `seed` alone, and collect what it
/// came to: the verdict its workload left, and moonpool's own findings.
pub(super) fn simulate(
    seed: u64,
    builder: SimulationBuilder<Bundle>,
    verdict: &Verdict,
    budget: Duration,
) -> SeedRun {
    crate::disk_bridge::reset_stacks();
    // `CELLD_SIM_CHECK_DETERMINISM` runs the seed twice and reports the
    // first draw where the runs diverge (moonpool's determinism canary).
    let builder = if std::env::var_os("CELLD_SIM_CHECK_DETERMINISM").is_some() {
        builder.check_determinism()
    } else {
        builder
    };
    let report = builder
        .set_debug_seeds(vec![seed])
        .set_iterations(1)
        .run_time_budget(budget)
        .run();
    let moonpool = match report {
        Ok(report) => (report.failure_causes.into_values())
            .chain(report.assertion_violations)
            .map(|cause| format!("moonpool: {cause}"))
            .collect(),
        Err(error) => vec![format!("moonpool: {error}")],
    };
    let fleet = verdict.lock().unwrap().take();
    SeedRun { fleet, moonpool }
}

/// `CELLD_SIM_SEEDS=0..20 cargo test … fleet_sweep -- --ignored`
/// runs the fleet over those seeds. Every finding, enforced or not, is
/// printed as `WATCH` until a 100k sweep on moonpool is clean.
#[test]
#[ignore = "a sweep, run on demand"]
fn fleet_sweep() {
    let seeds = std::env::var("CELLD_SIM_SEEDS").unwrap_or_else(|_| "0..5".into());
    let (from, to) = seeds.split_once("..").expect("CELLD_SIM_SEEDS is FROM..TO");
    let (from, to): (u64, u64) = (from.parse().unwrap(), to.parse().unwrap());
    let options = from_environment();
    let mut swept = coverage::Swept::default();
    for seed in from..to {
        let outcome = run(seed, options(seed));
        for finding in &outcome.moonpool {
            eprintln!("WATCH seed {seed}: {finding:.2000}");
        }
        let Some(fleet) = outcome.fleet else {
            eprintln!("seed {seed}: no verdict");
            continue;
        };
        swept.add(&fleet.coverage);
        let exits = (fleet.faults.iter())
            .filter(|fault| fault.contains("exited"))
            .count();
        eprintln!(
            "seed {seed}: {} violations, {} acknowledged writes, {} reads, {} faults, {exits} exits, \
             trace {:016x}",
            fleet.violations.len(),
            fleet.acknowledged,
            fleet.reads,
            fleet.faults.len(),
            trace_hash(&fleet.trace),
        );
        for hit in fleet.violations.iter().chain(&fleet.watched) {
            eprintln!("WATCH seed {seed}: {hit}");
        }
        // Which path declared each log epoch lost, so a sweep finds the
        // seeds that reach a rare one.
        for loss in &fleet.losses {
            eprintln!("LOSS seed {seed}: {}", loss["cause"]);
        }
        // A hit's cause is in the seed's faults, which a sweep too large
        // for traces keeps only for the seeds that have one.
        if !(fleet.violations.is_empty() && fleet.watched.is_empty() && outcome.moonpool.is_empty())
        {
            for fault in &fleet.faults {
                eprintln!("FAULT seed {seed}: {fault}");
            }
        }
        if std::env::var_os("CELLD_SIM_TRACE").is_some() {
            eprintln!("{}", fleet.trace.join("\n"));
        }
    }
    for line in swept.report(std::env::var_os("CELLD_SIM_COVERAGE").is_some()) {
        eprintln!("{line}");
    }
}

/// A hash of a run's whole trace. The same seed, options and binary give
/// the same hash, so a change to the harness that must not change a run
/// keeps it.
pub(super) fn trace_hash(trace: &[String]) -> u64 {
    use std::hash::{Hash as _, Hasher as _};
    let mut hasher = std::hash::DefaultHasher::new();
    trace.hash(&mut hasher);
    hasher.finish()
}
