//! The reused address: n0 and n1 fence together and come back as new nodes
//! on their addresses (`Mutation::UnmarkedStaleOwner`).

use super::*;

/// The reused-address run of seed `seed`, nodes configured by `options`.
fn reused_address(seed: u64, options: NodeOptions) -> SeedRun {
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
    simulate(seed, builder, &verdict, run_budget(options))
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
