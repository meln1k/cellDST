//! Scripted runs on moonpool that a planted bug needs and the random fleet
//! seldom draws.
//!
//! A stale owner: n0 serves a cell to a steady writer and keeps its lease
//! throughout. n1's wall clock steps 9.9 s ahead, so it reads n0's 10 s
//! lease as expired and takes the cell, and nothing tells n0. Each gate
//! ends with a fresh read of the owner record, which says the cell is gone,
//! so n0 acknowledges nothing more; with that read stale
//! (`Mutation::UnverifiedAck`) it goes on acknowledging writes the new
//! owner never restores, which `ack-unowned` and `lost-write` see.
//!
//! A pause cannot make this owner: a node that stops past its lease fences
//! on its first timer when it runs again, before any proof completes.
//!
//! A fold that declares a loss: n0 leads a fleet-posture log whose only
//! follower is n1, and serves a steady writer. n0 is cut off from the
//! bucket. Its writes are still proven by n1, and its last ownership read
//! vouches for them while its lease does; once the lease, which it cannot
//! renew, enters its last third, the next gate reads the owner record,
//! fails, and resets the cell with a tail that only n1's fragment holds. Then n1's machine is wiped.
//! Once the partition heals, the restore's fold finds no member with the
//! fragment and no round out, degrades n0's log, declares the epoch's loss
//! (`log/<session>.e<epoch>.loss.json`, cause `fold`), and the cell is
//! served again. The cell is n0's only writer, so nothing else ships to
//! show that n1 lost its fragment: before the fold degraded the log
//! itself, it refused forever, waiting on a shipper still active at that
//! epoch.
//!
//! An all-node restart: the fleet's clients write in the fleet posture,
//! and 12 to 20 s in every node crashes at once with its disk intact, and
//! all come back within a second of each other, as the operator docs'
//! "start every node at once" advises. Each boot's recovery reaches its
//! peers' recovery listeners, which serve seal and tail, so no log epoch is
//! declared lost. The paired control restarts them 1, 6 and 12 s after the
//! crash, the documented ordered restart, and is recorded, not judged.
//!
//! A reused address: n0 and n1 each lead a fleet-posture log whose only
//! follower is the other, and n0 serves a steady writer. Both lose the
//! bucket at once, past their leases, and fence. Each machine's supervisor
//! starts celld again with no `CELLD_NODE`, so each process runs as a new
//! node, `n0.1` and `n1.1`, on the address its predecessor's lease still
//! names. A read of the cell through `n0.1` must first recover n0's log,
//! and its seal request to n1's address reaches `n1.1`, which refuses it as
//! signed for another node and marks the route stale. Once n1's lease is
//! past the recovery's grace, that refusal settles n1's fate as an address
//! nothing answers on would, the recovery declares the bounded loss (cause
//! `recovery`) and the cell is served again. With the refusal unmarked
//! (`Mutation::UnmarkedStaleOwner`), the recovery takes it for n1's answer
//! and refuses to seal for as long as the run lasts.
//!
//! A bad sector: n0 serves a cell to a steady writer, and every read of
//! its database at epoch 1 starts to fail, as behind a latent sector error.
//! The shell reports the failed read, the core resets the cell, and the
//! restore from the bucket serves it again.

use super::clients::Verdict;
use super::judge::{judge, kind_of, Op};
use super::node::{CelldNode, WAKER_TICK_MS};
use super::options::{Extras, Mutation, NodeOptions, Posture};
use super::run::{Bundle, Config, Run};
use super::sweep::{simulate, SeedRun};
use crate::sim::io::store::StoreFaults;
use crate::sim::moonpool::clock::world_wall_ms;
use crate::sim::moonpool::wire::{call_cell, Wire};
use async_trait::async_trait;
use axum::http::Method;
use moonpool_sim::Providers as _;
use moonpool_sim::{
    FaultContext, FaultInjector, RandomProvider as _, RebootKind, SimContext, SimTimeProvider,
    SimulationBuilder, SimulationResult, TimeProvider as _, Workload,
};
use std::sync::atomic::Ordering;
use std::time::Duration;

const CELL: &str = "do:c0";

/// How far n1's wall clock steps ahead: just short of the 10 s lease.
const STEP_MS: i64 = 9_900;

/// The stale-owner run of seed `seed`, with `options`' planted bug.
pub(super) fn stale_owner(seed: u64, options: NodeOptions) -> SeedRun {
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(2, move || {
            Box::new(CelldNode {
                config: config(options),
            })
        })
        .workload_factory(move || {
            Box::new(StaleOwner {
                options,
                verdict: judged.clone(),
            })
        })
        .fault_factory(move || Box::new(StepN1 { options }))
        .chaos_duration(Duration::from_millis(CHAOS_MS));
    simulate(seed, builder, &verdict, 0)
}

/// Long enough for the step, which comes 2 to 5 s in.
const CHAOS_MS: u64 = 6_000;

/// How long n0's writer goes on once n1 has taken the cell.
const AFTER_TAKEOVER_MS: u64 = 5_000;

fn config(options: NodeOptions) -> Config {
    Config {
        options,
        store: StoreFaults::default(),
        fresh_names: false,
    }
}

/// The scenario's one fault: n1's wall clock steps ahead, 2 to 5 s in.
struct StepN1 {
    options: NodeOptions,
}

#[async_trait]
impl FaultInjector for StepN1 {
    fn name(&self) -> &'static str {
        "step-n1"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let at_ms = ctx.random().random_range(2_000..5_000_u64);
        let _ = ctx.time().sleep(Duration::from_millis(at_ms)).await;
        run.clock("n1")
            .offset_ms
            .fetch_add(STEP_MS, Ordering::SeqCst);
        run.note(format!("step n1's wall clock by {STEP_MS} ms"));
        Ok(())
    }
}

struct StaleOwner {
    options: NodeOptions,
    verdict: Verdict,
}

/// Wait until n1's wall clock has stepped.
async fn stepped(run: &Run, world: &SimTimeProvider) {
    while run.clock("n1").offset_ms.load(Ordering::SeqCst) == 0 {
        let _ = world.sleep(Duration::from_millis(50)).await;
    }
}

/// One request to `node`, recorded as the fleet's clients record theirs.
async fn request(
    run: &Run,
    wire: &Wire,
    world: &SimTimeProvider,
    node: &str,
    write: Option<String>,
) -> bool {
    let start_ms = world_wall_ms(world);
    let (method, body) = match &write {
        Some(value) => (Method::POST, value.clone()),
        None => (Method::GET, String::new()),
    };
    let addr_of = |node: &str| run.addr_of(node);
    let answered = call_cell(wire, addr_of, node.to_string(), CELL, &method, &body).await;
    let ok = answered.is_ok();
    run.record_op(
        Op::answered(CELL, write, start_ms, world_wall_ms(world), answered),
        node,
    );
    ok
}

/// Read the cell through `node` until it answers, for up to 20 s, and
/// say whether it did.
async fn read(run: &Run, wire: &Wire, world: &SimTimeProvider, node: &str) -> bool {
    let deadline = world_wall_ms(world) + 20_000;
    loop {
        if request(run, wire, world, node, None).await {
            return true;
        }
        if world_wall_ms(world) >= deadline {
            return false;
        }
        let _ = world.sleep(Duration::from_millis(500)).await;
    }
}

#[async_trait]
impl Workload<Bundle> for StaleOwner {
    fn name(&self) -> &'static str {
        "stale-owner"
    }

    async fn run(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let bundle = ctx.providers();
        let wire = Wire {
            net: bundle.providers.network().clone(),
            time: bundle.providers.time().clone(),
        };
        let world = SimTimeProvider::new(bundle.world.clone());
        // Each write runs to its answer: a write cut off mid-request could
        // land unrecorded.
        let writer = async {
            let mut stop_ms = None;
            for write in 1.. {
                let now_ms = world.now().as_millis() as u64;
                if run.clock("n1").offset_ms.load(Ordering::SeqCst) != 0 {
                    stop_ms.get_or_insert(now_ms + AFTER_TAKEOVER_MS);
                }
                if stop_ms.is_some_and(|stop_ms| now_ms >= stop_ms) {
                    return;
                }
                if !request(&run, &wire, &world, "n0", Some(format!("w{write}"))).await {
                    let _ = world.sleep(Duration::from_millis(50)).await;
                }
            }
        };
        let takeover = async {
            stepped(&run, &world).await;
            read(&run, &wire, &world, "n1").await;
        };
        futures_util::future::join(writer, takeover).await;
        let _ = read(&run, &wire, &world, "n1").await;
        run.end();
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        run.catch_up(ctx.observability());
        *self.verdict.lock().unwrap() = Some(judge(run.record(), self.options));
        Ok(())
    }
}

/// The all-node restart of seed `seed`, nodes configured by `options`:
/// restarted together, or one after another with `staggered`.
pub(super) fn all_restart(seed: u64, options: NodeOptions, staggered: bool) -> SeedRun {
    use super::clients::Clients;
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(super::NODES.len(), move || {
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
        .fault_factory(move || Box::new(CrashAll { options, staggered }))
        .chaos_duration(Duration::from_millis(super::RUN_MS));
    simulate(seed, builder, &verdict, 0)
}

/// The all-node restart's one fault: every node crashes at once, keeping
/// its disk, and restarts 1 s later, or 1, 6 and 12 s later.
struct CrashAll {
    options: NodeOptions,
    staggered: bool,
}

#[async_trait]
impl FaultInjector for CrashAll {
    fn name(&self) -> &'static str {
        "crash-all"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &Config::fleet(self.options));
        let at_ms = ctx.random().random_range(12_000..20_000_u64);
        let _ = ctx.time().sleep(Duration::from_millis(at_ms)).await;
        for (index, ip) in ctx.process_ips().into_iter().enumerate() {
            let delay = if self.staggered {
                [1_000, 6_000, 12_000][index % 3]
            } else {
                1_000
            };
            ctx.reboot_with_delays(&ip, RebootKind::Crash, &(delay..delay + 1), &(0..1))?;
        }
        run.note(format!(
            "every node crashes at {at_ms} ms and restarts {}",
            if self.staggered {
                "one after another"
            } else {
                "at once"
            }
        ));
        Ok(())
    }
}

/// The fold-loss run of seed `seed`, nodes configured by `options`.
pub(super) fn fold_loss(seed: u64, options: NodeOptions) -> SeedRun {
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(2, move || {
            Box::new(CelldNode {
                config: config(options),
            })
        })
        .workload_factory(move || {
            Box::new(FoldLoss {
                options,
                verdict: judged.clone(),
            })
        })
        .fault_factory(move || Box::new(CutN0WipeN1 { options }))
        .chaos_duration(Duration::from_millis(FOLD_CHAOS_MS));
    simulate(seed, builder, &verdict, 0)
}

/// The cut starts 3 to 5 s in and lasts `CUT_MS`: past the 5 s an
/// ownership read vouches for, and short of the node lease's trusted 6.7 s.
const FOLD_CHAOS_MS: u64 = 12_000;
const CUT_MS: u64 = 6_500;
/// How far into the cut n1's machine crashes, after the gate's ownership
/// read has failed; it is back as the cut heals.
const WIPE_MS: u64 = 5_500;
/// How long n0's writer runs.
const WRITE_MS: u64 = 16_000;

/// The fold-loss faults: n0 is cut off from the bucket for `CUT_MS`, inside
/// its lease, and `WIPE_MS` into the cut n1's machine crashes and comes back
/// with an empty disk.
struct CutN0WipeN1 {
    options: NodeOptions,
}

#[async_trait]
impl FaultInjector for CutN0WipeN1 {
    fn name(&self) -> &'static str {
        "cut-n0-wipe-n1"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let at_ms = ctx.random().random_range(3_000..5_000_u64);
        let _ = ctx.time().sleep(Duration::from_millis(at_ms)).await;
        run.store().set_partitioned("n0", true);
        run.note(format!("partition n0 for {CUT_MS} ms"));
        let _ = ctx.time().sleep(Duration::from_millis(WIPE_MS)).await;
        if let Some(ip) = ctx
            .process_ips()
            .into_iter()
            .find(|ip| run.node_at(ip).as_deref() == Some("n1"))
        {
            ctx.reboot_with_delays(&ip, RebootKind::CrashAndWipe, &(1_000..1_001), &(0..1))?;
            run.note("n1's machine crashes and comes back with an empty disk".into());
        }
        let _ = ctx
            .time()
            .sleep(Duration::from_millis(CUT_MS - WIPE_MS))
            .await;
        run.store().set_partitioned("n0", false);
        Ok(())
    }
}

struct FoldLoss {
    options: NodeOptions,
    verdict: Verdict,
}

#[async_trait]
impl Workload<Bundle> for FoldLoss {
    fn name(&self) -> &'static str {
        "fold-loss"
    }

    async fn run(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let bundle = ctx.providers();
        let wire = Wire {
            net: bundle.providers.network().clone(),
            time: bundle.providers.time().clone(),
        };
        let world = SimTimeProvider::new(bundle.world.clone());
        for write in 1.. {
            if world.now().as_millis() as u64 >= WRITE_MS {
                break;
            }
            if !request(&run, &wire, &world, "n0", Some(format!("w{write}"))).await {
                let _ = world.sleep(Duration::from_millis(50)).await;
            }
        }
        if !read(&run, &wire, &world, "n0").await {
            run.violation(format!("liveness: n0 did not serve {CELL} again"));
        }
        run.end();
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        run.catch_up(ctx.observability());
        *self.verdict.lock().unwrap() = Some(judge(run.record(), self.options));
        Ok(())
    }
}

/// The bad-sector run of seed `seed`, nodes configured by `options`.
pub(super) fn bad_sector(seed: u64, options: NodeOptions) -> SeedRun {
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(2, move || {
            Box::new(CelldNode {
                config: config(options),
            })
        })
        .workload_factory(move || {
            Box::new(BadSector {
                options,
                verdict: judged.clone(),
            })
        })
        .fault_factory(move || Box::new(UnreadableDatabase { options }))
        .chaos_duration(Duration::from_millis(SECTOR_CHAOS_MS));
    simulate(seed, builder, &verdict, 0)
}

/// Long enough for the database to go bad, 2 to 4 s in.
const SECTOR_CHAOS_MS: u64 = 6_000;
/// How long the writer runs.
const SECTOR_WRITE_MS: u64 = 10_000;

/// The bad-sector fault: 2 to 4 s in, every read of the cell's database at
/// epoch 1 fails on the node that holds it, as behind a latent sector
/// error.
struct UnreadableDatabase {
    options: NodeOptions,
}

#[async_trait]
impl FaultInjector for UnreadableDatabase {
    fn name(&self) -> &'static str {
        "unreadable-database"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let at_ms = ctx.random().random_range(2_000..4_000_u64);
        let _ = ctx.time().sleep(Duration::from_millis(at_ms)).await;
        // moonpool fails only the sectors the file has, so plant it once
        // the cell's database is there, and whole.
        let path = format!("/data/{CELL}/ltx/e1/db.sqlite");
        loop {
            for ip in ctx.process_ips() {
                let target = moonpool_sim::EioTarget::Read;
                if ctx
                    .fail_file_with_eio(&ip, &path, 0..1 << 16, target)
                    .is_ok()
                {
                    let node = run.node_at(&ip).unwrap_or(ip);
                    run.note(format!("every read of {path} on {node} fails"));
                    return Ok(());
                }
            }
            let _ = ctx.time().sleep(Duration::from_millis(100)).await;
        }
    }
}

struct BadSector {
    options: NodeOptions,
    verdict: Verdict,
}

#[async_trait]
impl Workload<Bundle> for BadSector {
    fn name(&self) -> &'static str {
        "bad-sector"
    }

    async fn run(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let bundle = ctx.providers();
        let wire = Wire {
            net: bundle.providers.network().clone(),
            time: bundle.providers.time().clone(),
        };
        let world = SimTimeProvider::new(bundle.world.clone());
        for write in 1.. {
            if world.now().as_millis() as u64 >= SECTOR_WRITE_MS {
                break;
            }
            if !request(&run, &wire, &world, "n0", Some(format!("w{write}"))).await {
                let _ = world.sleep(Duration::from_millis(50)).await;
            }
        }
        if !read(&run, &wire, &world, "n0").await {
            run.violation(format!("liveness: n0 did not serve {CELL} again"));
        }
        run.end();
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        run.catch_up(ctx.observability());
        *self.verdict.lock().unwrap() = Some(judge(run.record(), self.options));
        Ok(())
    }
}

/// The reused-address run of seed `seed`, nodes configured by `options`.
pub(super) fn reused_address(seed: u64, options: NodeOptions) -> SeedRun {
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let config = Config {
        fresh_names: true,
        ..config(options)
    };
    let (node, workload, faults) = (config.clone(), config.clone(), config);
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(2, move || {
            Box::new(CelldNode {
                config: node.clone(),
            })
        })
        .workload_factory(move || {
            Box::new(ReusedAddress {
                config: workload.clone(),
                verdict: judged.clone(),
            })
        })
        .fault_factory(move || {
            Box::new(FenceBoth {
                config: faults.clone(),
            })
        })
        .chaos_duration(Duration::from_millis(REUSED_CHAOS_MS));
    simulate(seed, builder, &verdict, 0)
}

/// The bucket goes away 3 to 5 s in, for `FENCE_CUT_MS`: past a node
/// lease, so both nodes fence.
const REUSED_CHAOS_MS: u64 = 18_000;
const FENCE_CUT_MS: u64 = 12_000;
/// How long the writer runs: until the cut, at the latest.
const REUSED_WRITE_MS: u64 = 3_000;
/// When the read through `n0.1` must have been served: well past the cut,
/// n1's lease expiry and the recovery's grace of three lease TTLs.
const REUSED_SERVED_BY_MS: u64 = 90_000;

/// The reused-address fault: n0 and n1 lose the bucket at once for
/// `FENCE_CUT_MS`. The cut is by node, so the processes that boot as `n0.1`
/// and `n1.1` once those fence reach the bucket.
struct FenceBoth {
    config: Config,
}

#[async_trait]
impl FaultInjector for FenceBoth {
    fn name(&self) -> &'static str {
        "fence-both"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &self.config);
        let at_ms = ctx.random().random_range(3_000..5_000_u64);
        let _ = ctx.time().sleep(Duration::from_millis(at_ms)).await;
        let nodes = ["n0", "n1"];
        for node in nodes {
            run.store().set_partitioned(node, true);
        }
        run.note(format!("partition n0 and n1 for {FENCE_CUT_MS} ms"));
        let _ = ctx.time().sleep(Duration::from_millis(FENCE_CUT_MS)).await;
        for node in nodes {
            run.store().set_partitioned(node, false);
        }
        Ok(())
    }
}

struct ReusedAddress {
    config: Config,
    verdict: Verdict,
}

#[async_trait]
impl Workload<Bundle> for ReusedAddress {
    fn name(&self) -> &'static str {
        "reused-address"
    }

    async fn run(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &self.config);
        let bundle = ctx.providers();
        let wire = Wire {
            net: bundle.providers.network().clone(),
            time: bundle.providers.time().clone(),
        };
        let world = SimTimeProvider::new(bundle.world.clone());
        for write in 1.. {
            if world.now().as_millis() as u64 >= REUSED_WRITE_MS {
                break;
            }
            if !request(&run, &wire, &world, "n0", Some(format!("w{write}"))).await {
                let _ = world.sleep(Duration::from_millis(50)).await;
            }
        }
        let served = loop {
            let at_ms = world.now().as_millis() as u64;
            if at_ms >= REUSED_SERVED_BY_MS {
                break false;
            }
            // Machine 0's process once it runs under a new name.
            match run.node_of(0).filter(|node| node != "n0") {
                Some(node) if request(&run, &wire, &world, &node, None).await => break true,
                _ => {
                    let _ = world.sleep(Duration::from_millis(500)).await;
                }
            }
        };
        if !served {
            run.violation(format!(
                "liveness: {CELL} was not served again by {REUSED_SERVED_BY_MS} ms"
            ));
        }
        run.end();
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &self.config);
        run.catch_up(ctx.observability());
        *self.verdict.lock().unwrap() = Some(judge(run.record(), self.config.options));
        Ok(())
    }
}

/// The bundle-GC run of seed `seed`: two fleet-posture nodes with the bundle
/// loop on and `planted` in them, and no fault.
pub(super) fn bundle_gc(seed: u64, planted: Option<Mutation>) -> SeedRun {
    let options = NodeOptions {
        extras: Extras {
            bundles: true,
            ..Extras::default()
        },
        planted,
        ..Posture::Fleet.into()
    };
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(2, move || {
            Box::new(CelldNode {
                config: config(options),
            })
        })
        .workload_factory(move || {
            Box::new(BundleGc {
                options,
                verdict: judged.clone(),
            })
        });
    simulate(seed, builder, &verdict, 0)
}

/// How long the writer may take to fill n0's session past its row index.
const BUNDLE_WRITE_MS: u64 = 60_000;
/// How long the fleet idles once it has: past two of the log's 30 s
/// maintenance ticks, so bundle GC passes every bundle at least twice.
const BUNDLE_IDLE_MS: u64 = 75_000;

struct BundleGc {
    options: NodeOptions,
    verdict: Verdict,
}

#[async_trait]
impl Workload<Bundle> for BundleGc {
    fn name(&self) -> &'static str {
        "bundle-gc"
    }

    async fn run(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let bundle = ctx.providers();
        let wire = Wire {
            net: bundle.providers.network().clone(),
            time: bundle.providers.time().clone(),
        };
        let world = SimTimeProvider::new(bundle.world.clone());
        let is_bundle = |key: &str| key.starts_with("log/n0/") && key.contains("/bundle/");
        let bundles = || {
            run.store()
                .keys("log/n0/")
                .into_iter()
                .filter(|key| is_bundle(key))
                .count()
        };
        // Nothing compacts the cell, so every bundle stays.
        let wanted = crate::node_log::bundles::BUNDLE_ROW_INDEX_CAPACITY + 32;
        for write in 1.. {
            if bundles() >= wanted || world.now().as_millis() as u64 >= BUNDLE_WRITE_MS {
                break;
            }
            if !request(&run, &wire, &world, "n0", Some(format!("w{write}"))).await {
                let _ = world.sleep(Duration::from_millis(50)).await;
            }
        }
        let written = bundles();
        if written < wanted {
            run.violation(format!(
                "setup: n0's session holds {written} bundles, short of {wanted}"
            ));
        }
        let _ = world.sleep(Duration::from_millis(BUNDLE_IDLE_MS)).await;
        // A bundle GC lists while its PUT is in flight is not in the index
        // yet, so GC reads its rows once, from its footer, which is always
        // less than the whole bundle. Reading as much as it holds is
        // downloading it.
        let store = run.store();
        let reread: Vec<(String, u64)> = (store.read_bytes().into_iter())
            .filter(|((reader, path), read)| {
                let size = store.object(path).map_or(0, |body| body.len() as u64);
                reader == "n0" && is_bundle(path) && *read >= size
            })
            .map(|((_, path), read)| (path, read))
            .collect();
        if !reread.is_empty() {
            run.violation(format!(
                "bundle-reread: n0 downloaded {} of its own {written} bundles, bytes: {reread:?}",
                reread.len()
            ));
        }
        run.end();
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        run.catch_up(ctx.observability());
        *self.verdict.lock().unwrap() = Some(judge(run.record(), self.options));
        Ok(())
    }
}

/// The next-minute-alarm run of seed `seed` (denoland/celld#308): one node
/// with alarms arms its cell's alarm for early in the next minute, crashes
/// just before the minute turns and restarts at once. The workload reports
/// an `alarm-late` violation unless the alarm then fires within
/// `ON_TIME_MS` of its deadline.
pub(super) fn next_minute_alarm(seed: u64) -> SeedRun {
    let options = NodeOptions {
        extras: Extras {
            alarms: true,
            ..Extras::default()
        },
        ..Posture::Bucket.into()
    };
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(1, move || {
            Box::new(CelldNode {
                config: config(options),
            })
        })
        .workload_factory(move || {
            Box::new(NextMinuteAlarm {
                options,
                verdict: judged.clone(),
            })
        })
        .fault_factory(move || Box::new(CrashBeforeTheMinute { options }))
        .chaos_duration(Duration::from_millis(CRASH_MS + 1_000));
    simulate(seed, builder, &verdict, 0)
}

/// The scenario's times, from the simulation's start, which is on a
/// minute.
const MINUTE_MS: u64 = 60_000;
const _: () = assert!(crate::sim::moonpool::clock::WALL_EPOCH_MS % MINUTE_MS as i64 == 0);
/// When the alarm is armed, and when it is due: a second into the next
/// minute.
const ARM_MS: u64 = MINUTE_MS - 5_000;
const DUE_MS: u64 = MINUTE_MS + 1_000;
/// When n0 crashes: after the arm, and before the minute turns.
const CRASH_MS: u64 = MINUTE_MS - 1_500;
/// How late the alarm may fire. The first periodic scan after the restart
/// comes a waker tick later, so an alarm left to it misses this.
const ON_TIME_MS: i64 = 500;
const _: () = assert!(CRASH_MS + WAKER_TICK_MS > DUE_MS + ON_TIME_MS as u64);

/// The one fault: n0's process crashes at `CRASH_MS` and restarts at once.
struct CrashBeforeTheMinute {
    options: NodeOptions,
}

#[async_trait]
impl FaultInjector for CrashBeforeTheMinute {
    fn name(&self) -> &'static str {
        "crash-before-the-minute"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let now_ms = ctx.time().now().as_millis() as u64;
        let _ = ctx
            .time()
            .sleep(Duration::from_millis(CRASH_MS.saturating_sub(now_ms)))
            .await;
        for ip in ctx.process_ips() {
            ctx.reboot_with_delays(&ip, RebootKind::Crash, &(1..2), &(0..1))?;
            run.note("n0 crashes and restarts at once".into());
        }
        Ok(())
    }
}

struct NextMinuteAlarm {
    options: NodeOptions,
    verdict: Verdict,
}

#[async_trait]
impl Workload<Bundle> for NextMinuteAlarm {
    fn name(&self) -> &'static str {
        "next-minute-alarm"
    }

    async fn run(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        let bundle = ctx.providers();
        let wire = Wire {
            net: bundle.providers.network().clone(),
            time: bundle.providers.time().clone(),
        };
        let world = SimTimeProvider::new(bundle.world.clone());
        let until = |at_ms: u64| {
            let now_ms = world.now().as_millis() as u64;
            world.sleep(Duration::from_millis(at_ms.saturating_sub(now_ms)))
        };
        let _ = until(ARM_MS).await;
        let at_ms = crate::sim::moonpool::clock::WALL_EPOCH_MS + DUE_MS as i64;
        let (value, start_ms) = ("a1".to_string(), world_wall_ms(&world));
        run.arm(CELL, value.clone(), at_ms);
        let addr_of = |node: &str| run.addr_of(node);
        let body = format!("{value}@{at_ms}");
        let answered = call_cell(&wire, addr_of, "n0".into(), CELL, &Method::PUT, &body).await;
        let armed = answered.is_ok();
        let end_ms = world_wall_ms(&world);
        run.record_op(
            Op::answered(CELL, Some(value), start_ms, end_ms, answered),
            "n0",
        );
        if !armed || end_ms >= crate::sim::moonpool::clock::WALL_EPOCH_MS + CRASH_MS as i64 {
            run.violation("setup: the alarm was not armed before the crash".into());
        }
        let _ = until(DUE_MS + 7_000).await;
        let late: Vec<i64> = (run.record().fired.iter())
            .filter(|fire| fire.token == "a1")
            .map(|fire| fire.world_ms - fire.at_ms)
            .collect();
        if !matches!(late[..], [late_ms] if late_ms < ON_TIME_MS) {
            run.violation(format!(
                "alarm-late: the alarm due at {at_ms} fired late by {late:?} ms after the restart"
            ));
        }
        run.end();
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &config(self.options));
        run.catch_up(ctx.observability());
        *self.verdict.lock().unwrap() = Some(judge(run.record(), self.options));
        Ok(())
    }
}

/// A cell whose local database fails every read is reset and restored from
/// the bucket: it serves again, and nothing enforced fails. Before the
/// reset, every request on it failed with SQLite error 266, and the drain
/// at the end stalled.
#[test]
fn a_cell_whose_database_fails_its_reads_is_restored_from_the_bucket() {
    let mut resets = 0;
    for seed in 0..SEEDS {
        let outcome = bad_sector(seed, Posture::Bucket.into());
        let fleet = outcome.fleet.expect("a verdict");
        let reset = super::tests::reached(&fleet, "probe", "ResetOnStorageFailure");
        eprintln!(
            "seed {seed}: resets {reset}, violations {:?}, moonpool {:?}",
            fleet.violations, outcome.moonpool
        );
        assert!(
            fleet.violations.is_empty() && outcome.moonpool.is_empty(),
            "seed {seed}: {:?} {:?}\nfaults: {:#?}",
            fleet.violations,
            outcome.moonpool,
            fleet.faults
        );
        resets += reset;
    }
    assert!(resets > 0, "no seed reset a cell on a failed read");
}

/// Once its only follower's disk is wiped, a leader whose cell was reset
/// with a tail no member holds declares the loss of that log epoch through
/// its fold, and serves the cell again; nothing enforced fails.
#[test]
fn a_fold_whose_followers_lost_the_tail_declares_the_loss() {
    let options = NodeOptions {
        epoch_gc: true,
        ..Posture::Fleet.into()
    };
    let mut declared = 0;
    for seed in 0..SEEDS {
        let outcome = fold_loss(seed, options);
        let fleet = outcome.fleet.expect("a verdict");
        let causes: Vec<_> = fleet
            .losses
            .iter()
            .map(|loss| loss["cause"].clone())
            .collect();
        eprintln!(
            "seed {seed}: losses {causes:?}, violations {:?}, moonpool {:?}",
            fleet.violations, outcome.moonpool
        );
        assert!(
            fleet.violations.is_empty(),
            "seed {seed}: {:?}\nfaults: {:#?}",
            fleet.violations,
            fleet.faults
        );
        declared += usize::from(causes.iter().any(|cause| cause == "fold"));
    }
    assert!(declared > 0, "no fold declared a loss in {SEEDS} seeds");
}

/// Once both nodes fence together and come back as new nodes on their
/// addresses, the read of a cell the old n0 served recovers n0's log: the
/// refusal at n1's address settles n1's fate once its lease is past the
/// grace, so the recovery declares the loss and the cell is served again.
/// With `UnmarkedStaleOwner` the recovery refuses to seal, and the cell is
/// never served.
#[test]
fn a_recovery_whose_member_address_was_reused_declares_the_loss() {
    let options: NodeOptions = Posture::Fleet.into();
    let liveness =
        |violations: &[String]| (violations.iter()).any(|finding| finding.starts_with("liveness:"));
    for seed in 0..SEEDS {
        let outcome = reused_address(seed, options);
        let fleet = outcome.fleet.expect("a verdict");
        let causes: Vec<_> = (fleet.losses.iter())
            .map(|loss| loss["cause"].clone())
            .collect();
        eprintln!(
            "seed {seed}: losses {causes:?}, violations {:?}, moonpool {:?}",
            fleet.violations, outcome.moonpool
        );
        assert!(
            fleet.violations.is_empty() && causes.iter().any(|cause| cause == "recovery"),
            "seed {seed}: losses {causes:?}, violations {:?}\nfaults: {:#?}",
            fleet.violations,
            fleet.faults
        );
        let planted = reused_address(
            seed,
            NodeOptions {
                planted: Some(Mutation::UnmarkedStaleOwner),
                ..options
            },
        );
        let fleet = planted.fleet.expect("a verdict");
        eprintln!(
            "seed {seed} with UnmarkedStaleOwner: {:?}",
            fleet.violations
        );
        assert!(
            liveness(&fleet.violations),
            "seed {seed}: UnmarkedStaleOwner passed liveness: {:?}",
            fleet.violations
        );
    }
}

const SEEDS: u64 = 6;

/// simultaneous-restart-no-loss: after every node crashes at once with its
/// disk intact and all restart together, no log epoch is declared lost and
/// nothing enforced fails. With `NoRecoverySealTail` the recovery
/// listeners refuse seal and tail, the mutual recovery cannot gather, and
/// a loss is declared. The staggered control is printed, not judged.
#[test]
fn a_fleet_restarted_at_once_declares_no_loss() {
    let options = NodeOptions {
        epoch_gc: true,
        ..Posture::Fleet.into()
    };
    for seed in 0..2 {
        let fleet = all_restart(seed, options, false).fleet.expect("a verdict");
        let losses: Vec<_> = fleet
            .losses
            .iter()
            .map(|loss| loss["cause"].clone())
            .collect();
        eprintln!(
            "seed {seed}: losses {losses:?}, violations {:?}",
            fleet.violations
        );
        assert!(losses.is_empty(), "seed {seed} declared {losses:?}");
        assert!(
            fleet.violations.is_empty(),
            "seed {seed}: {:?}",
            fleet.violations
        );
        let control = all_restart(seed, options, true).fleet.expect("a verdict");
        let causes: Vec<_> = control
            .losses
            .iter()
            .map(|loss| loss["cause"].clone())
            .collect();
        eprintln!("seed {seed}, staggered: losses {causes:?}");
    }
    let planted = NodeOptions {
        planted: Some(Mutation::NoRecoverySealTail),
        ..options
    };
    let caught = (0..4).find(|seed| {
        let fleet = all_restart(*seed, planted, false).fleet;
        fleet.is_some_and(|fleet| !fleet.losses.is_empty())
    });
    eprintln!("NoRecoverySealTail: a loss declared at seed {caught:?}");
    assert!(
        caught.is_some(),
        "NoRecoverySealTail declared no loss in 4 seeds"
    );
}

/// denoland/celld#308: an alarm due early in the next minute fires on time
/// after a restart just before the minute turns. The boot scan used to open
/// only the minutes already begun, so the alarm waited for the first
/// periodic scan, a waker tick later.
#[test]
fn an_alarm_due_next_minute_fires_on_time_after_a_restart() {
    for seed in 0..2 {
        let outcome = next_minute_alarm(seed);
        let fleet = outcome.fleet.expect("a verdict");
        assert!(
            fleet.violations.is_empty() && outcome.moonpool.is_empty(),
            "seed {seed}: {:?} {:?}\nfaults: {:#?}",
            fleet.violations,
            outcome.moonpool,
            fleet.faults
        );
    }
}

/// Without the bug, n0 acknowledges nothing after n1 takes the cell, and
/// n1 restores every write n0 acknowledged; with `UnverifiedAck`,
/// `ack-unowned` sees n0's acknowledgments.
#[test]
fn a_stale_owner_acknowledges_nothing_after_a_takeover() {
    let kind = |finding: &String| kind_of(finding).to_string();
    let (mut acknowledged, mut caught) = (0, 0);
    for seed in 0..12 {
        let clean = stale_owner(seed, Posture::Bucket.into());
        let fleet = clean.fleet.expect("a verdict");
        eprintln!(
            "seed {seed}: {} acknowledged, violations {:?}, moonpool {:?}",
            fleet.acknowledged,
            fleet.violations.iter().map(kind).collect::<Vec<_>>(),
            clean.moonpool
        );
        acknowledged += fleet.acknowledged;
        let planted = stale_owner(
            seed,
            NodeOptions {
                planted: Some(Mutation::UnverifiedAck),
                ..Posture::Bucket.into()
            },
        );
        let fleet = planted.fleet.expect("a verdict");
        let kinds: Vec<_> = fleet.violations.iter().map(kind).collect();
        eprintln!("seed {seed} with UnverifiedAck: {kinds:?}");
        caught += usize::from(kinds.iter().any(|kind| kind == "ack-unowned"));
    }
    eprintln!("{acknowledged} acknowledged; UnverifiedAck caught by ack-unowned in {caught} of 12");
    assert!(
        caught > 0,
        "UnverifiedAck passed ack-unowned for twelve seeds"
    );
}

/// A session past the bundles its row index holds keeps what each evicted
/// bundle carries, so bundle GC downloads none of them. It downloaded every
/// retained one on every pass, each about every seven minutes in
/// production; with `RereadEvictedBundles`, `bundle-reread` sees it again.
#[test]
fn bundle_gc_downloads_none_of_its_own_bundles() {
    let kinds = |outcome: SeedRun| {
        let fleet = outcome.fleet.expect("a verdict");
        assert!(outcome.moonpool.is_empty(), "{:?}", outcome.moonpool);
        (fleet.violations.iter())
            .map(|finding| kind_of(finding).to_string())
            .collect::<Vec<_>>()
    };
    for seed in 0..2 {
        assert_eq!(
            kinds(bundle_gc(seed, None)),
            Vec::<String>::new(),
            "seed {seed}"
        );
        assert_eq!(
            kinds(bundle_gc(seed, Some(Mutation::RereadEvictedBundles))),
            ["bundle-reread"],
            "seed {seed} with RereadEvictedBundles"
        );
    }
}
