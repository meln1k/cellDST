//! The fold that declares a loss: n0 is cut off from the bucket and the
//! machine of n1, its only follower, is wiped.

use super::*;

/// The fold-loss run of seed `seed`, nodes configured by `options`.
fn fold_loss(seed: u64, options: NodeOptions) -> SeedRun {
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
    simulate(seed, builder, &verdict, run_budget(options))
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
