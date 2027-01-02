//! An alarm due early in the next minute fires on time after a crash just
//! before the minute turns (denoland/celld#308).

use super::*;

/// The next-minute-alarm run of seed `seed` (denoland/celld#308): one node
/// with alarms arms its cell's alarm for early in the next minute, crashes
/// just before the minute turns and restarts at once. The workload reports
/// an `alarm-late` violation unless the alarm then fires within
/// `ON_TIME_MS` of its deadline.
fn next_minute_alarm(seed: u64) -> SeedRun {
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
    simulate(seed, builder, &verdict, run_budget(options))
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
