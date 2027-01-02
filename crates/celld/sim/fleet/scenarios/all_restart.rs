//! The all-node restart: every node crashes at once and all restart
//! together, or one after another as the ordered-restart control.

use super::*;

/// The all-node restart of seed `seed`, nodes configured by `options`:
/// restarted together, or one after another with `staggered`.
fn all_restart(seed: u64, options: NodeOptions, staggered: bool) -> SeedRun {
    use super::super::clients::Clients;
    let verdict = Verdict::default();
    let judged = verdict.clone();
    let builder = SimulationBuilder::with_providers(Bundle::from_env)
        .processes(super::super::NODES.len(), move || {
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
        .chaos_duration(Duration::from_millis(super::super::RUN_MS));
    simulate(seed, builder, &verdict, run_budget(options))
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
