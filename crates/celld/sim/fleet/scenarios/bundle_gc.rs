//! Bundle GC over a session past its row index downloads none of its own
//! bundles (`Mutation::RereadEvictedBundles`).

use super::*;

/// The bundle-GC run of seed `seed`: two fleet-posture nodes with the bundle
/// loop on and `planted` in them, and no fault.
fn bundle_gc(seed: u64, planted: Option<Mutation>) -> SeedRun {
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
    simulate(seed, builder, &verdict, run_budget(options))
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
