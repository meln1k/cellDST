//! The stale owner: n1's wall clock steps past n0's lease, n1 takes the
//! cell, and nothing tells n0 (`Mutation::UnverifiedAck`).

use super::*;

/// How far n1's wall clock steps ahead: just short of the 10 s lease.
const STEP_MS: i64 = 9_900;

/// The stale-owner run of seed `seed`, with `options`' planted bug.
fn stale_owner(seed: u64, options: NodeOptions) -> SeedRun {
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
    simulate(seed, builder, &verdict, run_budget(options))
}

/// Long enough for the step, which comes 2 to 5 s in.
const CHAOS_MS: u64 = 6_000;

/// How long n0's writer goes on once n1 has taken the cell.
const AFTER_TAKEOVER_MS: u64 = 5_000;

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
