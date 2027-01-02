//! The faults moonpool has no surface for, drawn by a fault injector: a
//! pause long or short against the lease, a partition from the bucket and
//! a wall-clock step, most of them on a node that runs cells.
//! Crashes, power losses and wiped machines are moonpool's attrition
//! (`sweep.rs`), so a `hint!` in shipped code can strike too. Every fault
//! heals when the chaos window closes.
//!
//! The extras that act on the world are here too, drawn from the same
//! stream only when they are on: the `drain` operator's SIGTERMs, which
//! are moonpool's graceful reboots, and the `lost-record` operator's
//! deletion of an owner record.

use super::operator::lose_record;
use super::run::{Config, Run};
use super::timeline::FaultKind;
use super::RUN_MS;
use crate::sim::moonpool::clock::world_wall_ms;
use async_trait::async_trait;
use moonpool_sim::{
    FaultContext, FaultInjector, RandomProvider as _, RebootKind, SimulationResult,
    TimeProvider as _,
};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// How long the stall extra holds a node's bucket listing: past the 60 s
/// maintenance watchdog.
pub(super) const STALL_MS: u64 = 70_000;

pub(super) struct Faults {
    pub(super) config: Config,
}

/// What the injector does when its time comes.
#[derive(Clone, Debug)]
enum Due {
    /// A paused node runs again.
    Resume(String),
    /// A node partitioned from the bucket reaches it again.
    Reconnect(String),
    /// The drain extra: an operator sends a node SIGTERM.
    Stop,
    /// The preserve extra: an operator preserves a node.
    Preserve,
    /// The lost-record extra: someone outside the fleet deletes a record.
    Lose,
    /// The stall extra: one node's next bucket listing is held for 70 s.
    Stall,
    /// The stall extra: one node pauses for this long, past the 30 s
    /// recovery-claim TTL.
    LongPause(u64),
}

/// What is due when, in order; ties in the order they were added.
#[derive(Default)]
struct Agenda {
    due: BTreeMap<(u64, usize), Due>,
    added: usize,
}

impl Agenda {
    fn add(&mut self, at_ms: u64, due: Due) {
        self.due.insert((at_ms, self.added), due);
        self.added += 1;
    }

    fn next_ms(&self) -> u64 {
        self.due.keys().next().map_or(u64::MAX, |(at, _)| *at)
    }

    /// The next item due by `now_ms`.
    fn take(&mut self, now_ms: u64) -> Option<Due> {
        let entry = self.due.first_entry()?;
        (entry.key().0 <= now_ms).then(|| entry.remove())
    }
}

fn now_ms(ctx: &FaultContext) -> u64 {
    ctx.time().now().as_millis() as u64
}

/// The node to strike, and its IP: an adversary strikes where it hurts, so
/// mostly a node that runs cells.
fn pick_target(run: &Run, ctx: &FaultContext) -> Option<(String, String)> {
    let random = ctx.random();
    let ips = ctx.process_ips();
    if ips.is_empty() {
        return None;
    }
    let runs_cells = |ip: &&String| run.node_at(ip).is_some_and(|node| run.runs_cells(&node));
    let owners: Vec<&String> = ips.iter().filter(runs_cells).collect();
    let ip = if !owners.is_empty() && random.random_bool(0.75) {
        owners[random.random_range(0..owners.len())].clone()
    } else {
        ips[random.random_range(0..ips.len())].clone()
    };
    Some((run.node_at(&ip)?, ip))
}

impl Faults {
    /// Undo a fault that has run its course, at `wall_ms`.
    fn heal(run: &Run, due: &Due, wall_ms: i64) {
        match due {
            Due::Resume(node) => {
                if let Some(gate) = run.gate(node) {
                    gate.set(false);
                }
                run.fault_heals(FaultKind::Pause, node, wall_ms);
            }
            Due::Reconnect(node) => {
                run.store().set_partitioned(node, false);
                run.fault_heals(FaultKind::Partition, node, wall_ms);
            }
            Due::Stop | Due::Preserve | Due::Lose | Due::Stall | Due::LongPause(_) => {}
        }
    }

    /// Draw one fault, and add its heal to `agenda` if one is due later.
    fn draw(&self, run: &Run, ctx: &FaultContext, agenda: &mut Agenda) -> SimulationResult<()> {
        let Some((node, ip)) = pick_target(run, ctx) else {
            return Ok(());
        };
        let random = ctx.random();
        // Shorter and longer than the 10 s lease, so some faults move
        // ownership and some do not.
        let lasts: u64 = random.random_range(1_000..15_000);
        let until = now_ms(ctx) + lasts;
        let wall_ms = world_wall_ms(ctx.time());
        match random.random_range(0..3) {
            0 => {
                let Some(gate) = run.gate(&node).filter(|_| !ctx.is_dead(&ip)) else {
                    return Ok(());
                };
                gate.set(true);
                run.note(format!("pause {node} for {lasts} ms"));
                run.fault_begins(FaultKind::Pause, &node, wall_ms, "pause");
                agenda.add(until, Due::Resume(node));
            }
            1 => {
                run.store().set_partitioned(&node, true);
                run.note(format!("partition {node} for {lasts} ms"));
                run.fault_begins(FaultKind::Partition, &node, wall_ms, "partition");
                agenda.add(until, Due::Reconnect(node));
            }
            _ => {
                let mut step: i64 = random.random_range(-2_000..2_000);
                let clock = run.clock(&node);
                // The steps are sized for the 10 s lease. Under the
                // mixed-ttl extra, every node's clock stays within a sixth
                // of the smallest TTL of a machine that booted, so two
                // clocks stay within its third, the margin the fleet claims
                // safety inside (docs/guarantees.md). It draws nothing more.
                let mixed = self.config.options.extras.mixed_ttl.is_some();
                let smallest = run.booted_ttls().into_iter().min().filter(|_| mixed);
                if let Some(bound) = smallest {
                    let bound = bound as i64 / 6;
                    let offset = clock.offset_ms.load(Ordering::SeqCst);
                    step = (offset + step).clamp(-bound, bound) - offset;
                }
                clock.offset_ms.fetch_add(step, Ordering::SeqCst);
                run.note(format!("step {node}'s wall clock by {step} ms"));
                let tally = if step < 0 {
                    "step-back"
                } else {
                    "step-forward"
                };
                run.fault_begins(FaultKind::Step(step), &node, wall_ms, tally);
            }
        }
        Ok(())
    }

    /// The drain extra's stops and the lost-record extra's loss, as the old
    /// fleet's `Roller` and `Operator` draw them.
    fn plan_extras(&self, ctx: &FaultContext, agenda: &mut Agenda) {
        let random = ctx.random();
        let extras = self.config.options.extras;
        if extras.drain {
            // One to three stops while the clients run. Half the runs with
            // more than one put two of them a moment apart.
            let mut stops: Vec<u64> = (0..random.random_range(1..4_u64))
                .map(|_| random.random_range(4_000..RUN_MS - 6_000))
                .collect();
            if stops.len() > 1 && random.random_bool(0.5) {
                stops[1] = stops[0] + random.random_range(0..400_u64);
            }
            stops.into_iter().for_each(|at| agenda.add(at, Due::Stop));
        }
        if extras.lost_record {
            agenda.add(random.random_range(5_000..25_000_u64), Due::Lose);
        }
        if extras.preserve {
            // One to three preserves while the clients run.
            for _ in 0..random.random_range(1..4_u64) {
                agenda.add(random.random_range(4_000..RUN_MS - 6_000), Due::Preserve);
            }
        }
        if extras.stall {
            agenda.add(random.random_range(3_000..30_000_u64), Due::Stall);
            let lasts = random.random_range(31_000..40_000_u64);
            // Early enough that the chaos window's close, which heals every
            // fault, does not cut it under 30 s.
            agenda.add(random.random_range(2_000..8_000_u64), Due::LongPause(lasts));
        }
    }

    /// The stall extra's held listing: one node's next bucket listing is
    /// held past the 60 s maintenance watchdog.
    fn stall_listing(run: &Run, ctx: &FaultContext) {
        let Some((node, _)) = pick_target(run, ctx) else {
            return;
        };
        run.store().stall_next(&node, STALL_MS);
        run.note(format!(
            "stall {node}'s next bucket listing for {STALL_MS} ms"
        ));
        run.tally_fault("bucket-stall");
    }

    /// The stall extra's long pause: one node pauses for `lasts` ms, past
    /// the 30 s recovery-claim TTL.
    fn long_pause(run: &Run, ctx: &FaultContext, lasts: u64, agenda: &mut Agenda) {
        let Some((node, ip)) = pick_target(run, ctx) else {
            return;
        };
        let Some(gate) = run.gate(&node).filter(|_| !ctx.is_dead(&ip)) else {
            return;
        };
        gate.set(true);
        run.note(format!("pause {node} for {lasts} ms"));
        let wall_ms = world_wall_ms(ctx.time());
        run.fault_begins(FaultKind::Pause, &node, wall_ms, "long-pause");
        agenda.add(now_ms(ctx) + lasts, Due::Resume(node));
    }

    /// Send SIGTERM to a node. moonpool's graceful reboot cancels the
    /// process's shutdown token; the node exits and its supervisor restarts
    /// it (`CelldNode::run`). The grace outlasts celld's own process
    /// deadline, so within the chaos window only a drain that overruns that
    /// deadline is cut off, and moonpool restarts that one. But moonpool
    /// also kills every process still in its grace when the chaos window
    /// closes, at `RUN_MS` (`cut_pending_graces`), as a crash: a stop drawn
    /// late enough is cut there before its own deadline, and no stop check
    /// judges it. The judge counts those as `stop-cut-by-chaos-end`
    /// (`shutdown::grace_kills`).
    fn stop(&self, run: &Run, ctx: &FaultContext, preserve: bool) -> SimulationResult<()> {
        let Some((node, ip)) = pick_target(run, ctx) else {
            return Ok(());
        };
        if ctx.is_dead(&ip) {
            run.note(format!(
                "operator: {node} is down or stopping, nothing to stop"
            ));
            return Ok(());
        }
        if preserve {
            run.preserve_next(&node);
        }
        let restart = ctx.random().random_range(500..3_000_usize);
        let deadline_ms = crate::env_vars::shutdown_timing_with_grace_ms(
            self.config.options.extras.drain_grace_ms,
        )
        .expect("the default shutdown timing")
        .total_ms as usize;
        let grace = deadline_ms + 1_000;
        ctx.reboot_with_delays(
            &ip,
            RebootKind::Graceful,
            &(restart..restart + 1),
            &(grace..grace + 1),
        )?;
        run.note(format!(
            "operator: stops {node} gracefully; it restarts {restart} ms after the deadline if it overruns it"
        ));
        run.fault_begins(
            FaultKind::Stop,
            &node,
            world_wall_ms(ctx.time()),
            if preserve {
                "preserve-stop"
            } else {
                "drain-stop"
            },
        );
        Ok(())
    }

    /// Delete an owner record, or try again in a second when none
    /// qualifies yet.
    fn lose(run: &Run, ctx: &FaultContext, agenda: &mut Agenda) {
        let now = now_ms(ctx);
        // Too late for the fleet to meet the loss under faults.
        if now + 5_000 >= RUN_MS {
            run.note("operator: no owner record to lose".into());
            return;
        }
        let random = ctx.random();
        let wall_ms = world_wall_ms(ctx.time());
        match lose_record(&run.store(), wall_ms, |of| random.random_range(0..of)) {
            Some(note) => {
                run.note(note);
                run.tally_fault("lost-record");
            }
            None => agenda.add(now + 1_000, Due::Lose),
        }
    }
}

#[async_trait]
impl FaultInjector for Faults {
    fn name(&self) -> &'static str {
        "celld-faults"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let run = Run::shared(ctx.state(), &self.config);
        let mut agenda = Agenda::default();
        self.plan_extras(ctx, &mut agenda);
        let mut next_fault = now_ms(ctx) + ctx.random().random_range(2_000..6_000_u64);
        while !ctx.chaos_shutdown().is_cancelled() {
            let wake = next_fault.min(agenda.next_ms());
            let wait = Duration::from_millis(wake.saturating_sub(now_ms(ctx)));
            crate::asyncrt::select_biased! {
                "a fault due as the chaos window closes still lands";
                _ = ctx.time().sleep(wait) => {}
                () = ctx.chaos_shutdown().cancelled() => break,
            }
            let now = now_ms(ctx);
            while let Some(due) = agenda.take(now) {
                match due {
                    Due::Stop => self.stop(&run, ctx, false)?,
                    Due::Preserve => self.stop(&run, ctx, true)?,
                    Due::Lose => Self::lose(&run, ctx, &mut agenda),
                    Due::Stall => Self::stall_listing(&run, ctx),
                    Due::LongPause(lasts) => Self::long_pause(&run, ctx, lasts, &mut agenda),
                    heal => Self::heal(&run, &heal, world_wall_ms(ctx.time())),
                }
            }
            if now >= next_fault {
                self.draw(&run, ctx, &mut agenda)?;
                next_fault = now + ctx.random().random_range(2_000..6_000_u64);
            }
        }
        let wall_ms = world_wall_ms(ctx.time());
        for due in agenda.due.values() {
            Self::heal(&run, due, wall_ms);
        }
        run.faults_heal(wall_ms);
        run.note("every fault healed".into());
        Ok(())
    }
}
