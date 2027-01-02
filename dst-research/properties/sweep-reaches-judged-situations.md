# sweep-reaches-judged-situations

Gap agent G1 (coverage-balance F1). Discovery-phase evidence.

## What led to it

Several existing checks, and some catalog properties, hang off branches that no seed reaches, and neither simulator fails a sweep when that happens. The `NEVER` lines are printed but nothing gates on them, and the system DST does not count fault kinds at all.

Run evidence:

- Core DST, swarm 0..299, `--coverage` (run, shared validated binary, `/tmp/dst-research-probes/g1/core-cov-0-300.txt`):
  - never taken: `LogRecoveryGaveUp`, `ReconcileDeadline`, `RouteRefreshDeadline`, `EvictionDeadline`, `DormantReleasedWithSockets`, `DormantKeptUnrestored`, `WakeDuringHandoff`;
  - thin: `ResumeSuperseded` 1 seed, `SwapStopWhileDraining` 1 seed, `ResumeFailed` 2, `ShedStoppedFutile` 2;
  - present: `DrainGraceCancelled` 10 seeds, `DrainGraceGateAdmitted` 8, `SwapAtIdlePoint` 76, `SwapRestartFailed` 36.
- System DST, fleet + epoch GC + swarm 0..100 (shared log `/tmp/dst-research-probes/sys/fleet-swarm-0-100.txt`): 40 probes never taken, including every `Swap*`, both `DrainGrace*`, `ResumeSuperseded` and `LogRecoveryGaveUp`. These events never occur: `Evict`, `EvictRequested`, `Rebalance`, `BeginPreserve`, `GenerationChanged`, `HeapsCondemned`, `RuntimeStopFailed`, `GateRequestAt`, `WakeHint`. The phase `swapping` is never entered.
- System DST, `CELLD_SIM_EXTRAS=drain,grace`, bucket posture, seeds 0..9 (run, `/tmp/dst-research-probes/g1/sys-drain-grace-0-10.txt`): the `DrainGrace` timer was scheduled in 6 seeds and fired in 1, and `DrainGraceCancelled` and `DrainGraceGateAdmitted` were each 0. The reason is by design: the scripted host's `waitUntil` work lasts `WAIT_UNTIL_MS` = 1 000 ms (`crates/celld/sim/io/cell_host.rs:39, 381-392`), shorter than the shortest grace (2 s, `sim/fleet/options.rs:177-181`). The host also never sends `GateRequestAt`.
- `LogRecoveryGaveUp` (`crates/logic/lib.rs:4784-4787`) is the core's per-cell give-up after `owner_log_recovery_attempts`. The core swarm draws a low limit of 1 or 3 in some seeds (`crates/sim/src/lib.rs:661-663`). `LogRecoveryFailed` happens in 6 of 300 seeds, but never in a seed with the low limit, so the give-up is never reached.
- `claim-while-draining` (`crates/sim/src/checks/contract.rs:370-379`) judges claims. The refusal that keeps it clean, `refuse_new_ownership_during_drain` (`crates/logic/lib.rs:2271-2285`, called at `:2295, :2356, :4151, :4673`), has no probe. So nothing shows whether a draining core ever reached a claim decision for an unowned cell or for another node's cell (sut-analysis S47: "never fired").
- Fault tally: the system DST prints `FAULT` lines only for seeds with a finding (`SWEEP_LOG`). Its coverage classes are `bucket`, `effect`, `event`, `hint`, `peer-request`, `phase`, `probe` and `timer-*` (grep of the log), and none of them is a fault class. Moonpool's network and storage families, `celld.store.hang` (`sim/io/store.rs:357`), the pause, the partition, the step and the lost-record operator are not counted per seed.

## SUT and simulator files

- Core: `crates/logic/probe.rs` (add a `DrainRefusedNewOwnership` probe at `lib.rs:2278-2284`, as its own commit with trace hashes unchanged, per AGENTS.md), and the `--coverage` report in `crates/sim`.
- System: `crates/celld/sim/fleet/coverage.rs` (add a `fault` class, counted where each fault is injected: `sim/fleet/faults.rs`, `sim/io/store.rs`, and moonpool's chaos report if it exposes one), and `crates/celld/sim/sweep.sh` for the gate.

## Failure scenario

A refactor that stops the harness from producing a situation, such as a draw that never coincides with a fault, a renamed hint or an extra that silently stops firing, turns every check hanging off it into a pass that tests nothing. AGENTS.md already says that "a property over an effect, a phase or a probe on a `NEVER` line passes without testing anything". This property makes that rule mechanical.

## Relation to existing checks

New. The `NEVER` lines in both simulators exist, but nothing gates on them.

## Caveats

- The thresholds are sized from small runs.
- Some situations need workload changes before they can be reached at all, so the gate should be introduced per situation, each landing with the change that makes it reachable.

## Open questions

- Does moonpool expose a per-seed count of its own chaos injections (network families, storage faults, attrition causes), or must the harness count them at its own call sites? This decides whether the fault tally can include moonpool's families without re-implementing them, which AGENTS.md forbids.
- Should a thin sweep fail CI, or only print? Failing it would block merges whenever a seed range is too small.
