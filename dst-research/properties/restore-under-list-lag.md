# restore-under-list-lag — Some restores and lost-record reads list while a lag hides a proven upload

Imported from a parallel dst-research run at the same commit (thread https://ampcode.com/threads/T-01a2b8da-b569-7159-b94f-2456b8ef27d2, discovery G1). It is the coverage gate for the list-lag fault that `restore-sees-proven-tip` and `no-fresh-claim-beside-ltx` need.

## The property

In at least k seeds per 2000 swarm seeds with the list-lag fault drawn, each of these happens at least once:

1. a restore over a released record lists a chain shorter than the bucket held;
2. a takeover restore does;
3. a lost-record read or first-claim re-list sees no LTX while the bucket holds some;
4. such a read reports an older newest epoch than the bucket holds.

The safety checks that judge these situations are `lost-write`, `stale-read`, `epoch-reused`, `two-writers`, `torn-restore` and `unrestorable`, plus the watched `lost-handler-write`, `alarm-call-repeated`, `alarm-undiscoverable` and `epoch-restored-twice`.

## Check

- **Kind:** sometimes (coverage), core DST.
- A counter in `crates/sim/src/checks.rs`, fed by `world/bucket.rs` (`ReadChain`: lagged chain against `Store::chain_below`) and `world/lost_record.rs` (lagged against true `newest_ltx_owner`), printed as `PROBE`-style lines.
- A thin-sweep gate in `tests/sim.rs` beside the thresholds of `every_fault_at_once_breaks_nothing_but_the_known_core_bugs`, once the fault may run in the suite (it must stay out of enforced suites until a defence lands; see `restore-sees-proven-tip`).
- Coverage, because the value is keeping the fault from going inert.

## Scenario

- Needs the list-lag fault drawn from roughly 100 ms to 10 s.
- Parallel run's counts: restore paths are reached at hundreds of ms (11 short restores in 200 seeds at 250 ms, 245 at 1000 ms); lost-record paths only at seconds (0 at 250 ms, 1 at 1000 ms, 25 in 400 seeds at 3 s, 96 at 10 s).
- The patch prints `LOSTLAG` lines for lagged lost-record reads, which the reproduction's outputs contain.

## Planted bug

The fault off, or lagging only the oracle's view: the counts drop to 0.

## Relation to existing checks

New. No coverage counter or `PROBE` line judges listings today, because no listing can lag.

## Why it matters

Without it, a list-lag fault could be added, pass every sweep and test nothing: two of the four paths need lags ten times longer than the other two, and most lagged listings hide nothing.

## Open questions

- What k per 2000 seeds is reasonable? It needs a measuring sweep once the fault exists; the probe ran the fault in every seed.

### Investigation Log

#### Do the reproduced runs reach the lagged paths? (2026-12-28, run)

- Examined: `.amp/in/orb-backup/other-run/runs/lag250-foreign.txt`, `lag1000-foreign.txt`, `lag3000-foreign.txt` (the scratch patch, unvalidated, foreign-only).
- Found: the outputs carry `LOSTLAG` lines such as `LOSTLAG t=684 n0 c3 lagged=None real=Some((1, "n1")) record=true` (path 3) and `lagged=Some((7, "n3")) real=Some((8, "n3"))` (path 4); short restores show up as `lost-write` and `stale-read` failures at every lag, and seed 152's short restore (traced) is a `took_over: true` restore that follows an applied release (path 2).
- Not found: per-path counts in this thread's runs (the parallel run's counts above were not re-tallied), nor a traced short restore with `took_over: false` (path 1).
- Conclusion: paths 2 to 4 are reached in this thread's runs; path 1 rests on the parallel run's counts. k is still unmeasured (open question, untagged).
