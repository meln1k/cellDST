//! The bad sector: every read of a cell's database fails, and the restore
//! from the bucket serves the cell again.

use super::*;

/// The bad-sector run of seed `seed`, nodes configured by `options`.
fn bad_sector(seed: u64, options: NodeOptions) -> SeedRun {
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
    simulate(seed, builder, &verdict, run_budget(options))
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
        let reset = super::super::tests::reached(&fleet, "probe", "ResetOnStorageFailure");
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
