# grace-work-not-cut

Gap agent G1 (coverage-balance F4, `grace` extra). Discovery-phase evidence.

## What led to it

The system DST runs the real `crates/celld/shutdown_drain.rs` with the `grace` extra, where `drain_grace_ms` is 2 000 or 10 000 (`sim/fleet/options.rs:133-136, 177-181`). No check is designed around it. The catalog's "Already covered" row maps S59 to `work-cut-early`, but that is a core DST check (`crates/sim/src/world/judges.rs:369-397`), and it judges the core's cancellation against the simulated shell's own copy of the grace (`p.drain_grace`). It does not judge the real `ShutdownDrain::hand_off`, which computes the grace the core gets:

```
grace_end = started_ms + grace_ms
grace = release.then(|| grace_end.saturating_sub(now))
```

(`shutdown_drain.rs:198-209`). Its pre-drain and stall-window logic also runs only in the system DST.

The scripted host already models `waitUntil` work for this purpose. With the extra, a POST spawns a 1 000 ms task that holds `EventSettled` (`sim/io/cell_host.rs:381-392`), "shorter than the shortest grace, so a drain that waits its grace out never cuts it".

Run (drain plus grace, bucket posture, seeds 0..9, `/tmp/dst-research-probes/g1/sys-drain-grace-0-10.txt`): `DrainGrace` was scheduled in 6 seeds and fired in 1. `DrainGraceCancelled` was 0, as designed, and `DrainGraceGateAdmitted` was 0, because the host never sends `GateRequestAt`. No check looked at whether any `waitUntil` was cut.

## Check

**Never**, as a system DST monitor. The scripted host records, per cell and process:

- each `waitUntil` task: spawn mono, settle mono;
- each runtime stop for that cell (its `StopRuntime` and handoff release in `cell_host.rs`).

The drain extra records SIGTERM mono per process (`sim/fleet/faults.rs:157-186`). A stop of cell c on a draining process P at time s with an unsettled task spawned before SIGTERM, where s < SIGTERM + G and the task would settle before SIGTERM + G, is **grace-work-cut**.

Excused:

- a fenced or halted process;
- a lost lease, since `ReleaseAll` cannot hold a cell it no longer owns;
- the process deadline (`handoff_deadline_ms`).

For coverage, the extra should also draw some `waitUntil` lengths beyond G, from its own stream so that seeds without it keep their trace. That reaches the cancel branch, where the cut must land at or after SIGTERM + G and not before.

## Planted bug

`Mutation::GraceFromHandOff`: `grace_end = now + 0` in `hand_off` (`shutdown_drain.rs:205`), so the core gets a grace of 0, `end_drain_grace` cancels at once (`crates/logic/lib.rs:5965-5980`), and the task is cut. A second plant counts the grace from `hand_off` rather than from the stop signal (`now + grace_ms`). That one is caught only by the "not later than" coverage form, in the other direction.

## Relation to existing checks

The system-DST twin of `work-cut-early` (core DST, watched, `CutWorkEarly`). It judges the real `shutdown_drain.rs` and the real `Actor` cancellation path. Related: `drain-token-released-by-stop` uses the same drain extra, and moonpool's `cut_pending_graces` limits late stops in the same way (catalog gap).

## Caveats

- moonpool's grace cut at the 40 s chaos end kills a process still in its grace. Those stops must be excluded (cause `grace_period_expired`).
- The 10 s grace with a 1 s task leaves a large margin, so most hits would come from plants. The value is in judging the real code at all.

## Open questions

- Does the core see a `waitUntil` as activity (`is_active`) through `EventSettled` in the scripted host, as production's `js.rs` does (`settling`, `js.rs:4896`)? If it does not, the grace path never holds a cell for it, and the property needs the host to report activity first.
