# deploy-moves-by-max-age

Gap agent G1 (wildcard W6, coverage-balance G9, V23). Discovery-phase evidence.

## What led to it

V23 (`sut-analysis.md:556`) promises that after a deploy every resident cell moves to the new generation, at an idle point or forced once `max_age_ms` is up. The only check is the watched `deploy-stuck` (`crates/sim/src/checks.rs:418-425`, judged in `world/judges.rs:329-350`). It has these limits:

- It is judged only for a deploy that starts in a settled fleet (`world/operator.rs:175-183`).
- It has no planted bug, and no seed in swarm 0..299 hit it (run, `/tmp/dst-research-probes/g1/core-cov-0-300.txt`).
- It looks only at processes still on the deploy's generation and not shutting down.

The system DST never deploys: `GenerationChanged` and every `Swap*` probe are on its `NEVER` lines.

In the core DST the swap machinery is well reached (swarm 0..299, run):

| Reached | Seeds | Times |
|---|---|---|
| `resident -> swapping` | 129 | 487 |
| `SwapAtIdlePoint` | 76 | |
| `SwapRestartFailed` | 36 | |
| `SwapOffCondemnedHeap` | 69 | |
| `SwapStopWhileDraining` | 1 | |

`e469aa7` (a swap stop on a draining node) is past bug history in this area. The forced move is `forced_by_age` at `crates/logic/lib.rs:5623-5628`, which uses `generation_changed_mono_ms` (set at `:5549`).

## Check

**Eventually**, in the core DST, extending `judge_deploy`:

- **Bound.** Starts at the core's `GenerationChanged`. The bound is `max_age_ms + DEPLOY_SLACK_MS` (10 s, `judges.rs:29`).
- **What must hold within it.** Every cell published on that process runs generation ≥ the deploy's.
- **What it adds to `deploy-stuck`:**
  1. Judged also in unsettled runs. The clock restarts at the last fault that touched the process or its cell's bucket ops, so faults excuse only their own duration, not the whole deploy.
  2. A planted bug, so the check is pinned.
  3. Coverage: deploys judged with a working cell that reached `max_age_ms` before an idle point (a forced move), at least 10 per 300 seeds.
- **Excused:**
  - shutdown;
  - fence;
  - a condemned heap, which is judged by `condemned-heap-kept`;
  - a newer deploy, which restarts the clock.

## Planted bug

Drop `forced_by_age` from the stale filter at `lib.rs:5623-5640`, so only idle-point swaps happen. A cell under constant client load then never moves. This is a core change, pinned by a unit test in `checks/`. A shell-side `Mutation` for the system DST, once it deploys: the shell never sends `GenerationChanged` after a deploy publish.

## Relation to existing checks

Extends `deploy-stuck` (core DST, watched, unpinned). `work-cut-early` (`CutWorkEarly` forces every move at once, `operator.rs:161-167`) judges the opposite direction, moving too early. Together the two bound a move from both sides.

## Caveats

Whether a cell under the core's client loads ever stays busy long enough to need the forced path is unknown. The coverage clause must show that it does, or else the plant goes uncaught.

## Open questions

- How many deploys per 300 seeds are judged at all, given `settled()` gating? There is no counter. Add one (`stats.deploys` exists, `operator.rs:154`, but the judged count does not) before choosing thresholds.
- Should the system DST get a deploy extra? It is the only place the real swap path (`actor.rs` swap stop and restart) would run.
