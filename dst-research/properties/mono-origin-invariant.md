# mono-origin-invariant

Gap agent G1 (coverage-balance F2, clock origin). Discovery-phase evidence.

## What led to it

The catalog dropped a clock-origin differential because the SUT legitimately keys wake entries by UTC minute, which is a wall-clock origin. The monotonic origin is a separate question, and the SUT should not depend on it at all except at one branch.

- Every core process starts at `mono_base = net_rng.range(1e9, 2e9)` (`crates/sim/src/world/process.rs:36`). Real hosts boot with a monotonic clock near 0.
- The core uses monotonic differences, and initialises several stamps to 0: `last_used_mono_ms: 0` (`crates/logic/lib.rs:671`), `generation_changed_mono_ms: 0` (`:931`) and `now_mono_ms: 0` (`:972`).
- With a large origin, a stamp left at 0 reads as "infinitely long ago". With an origin near 0, it reads as "just now". So a missed initialisation shows up only near a real boot. Today `generation_changed_mono_ms` is set only with `current_generation` (`lib.rs:5544-5552`, guarded by `current != 0` at `:5624`), so this is safe by reading.
- The one intended dependence: an unrepresentable lease anchor early in uptime fences (`lib.rs:2731-2744`). The catalog lists this branch as unreachable, because origins are always about 1.5 to 2e9 ms.

## Check

A **differential** as a paired run in the core DST. Seed S runs twice, with every process's `mono_base` drawn as usual and again from `0..ttl_ms` (a separate stream, or a `--mono-origin low` flag). The per-client sequence of results (op, result value or error kind) and the set of check kinds that fire must be identical. Wall times stay unchanged in both runs, so wake keys are unaffected.

Excused: a run where the early-uptime fence probe fires. A new probe is needed at `lib.rs:2741`, or the `NodeFenced` reason can be compared. That branch is the intended difference, and the differential doubles as its coverage.

## Planted bug

The core treats `last_used_mono_ms == 0` as "never used", or computes idle as `now_mono_ms - last_used_mono_ms` without the saturating sub used at `lib.rs:6600`. A more realistic plant: initialise `generation_changed_mono_ms` only on the second `GenerationChanged`. A deploy is then forced by age at once under a large origin and not under a small one.

## Relation to existing checks

New. Determinism is already checked per seed by the trace hash, but no run varies the origin.

## Caveats

- The paired runs diverge as soon as any event ordering depends on absolute monotonic values. Agenda ordering is by simulator time `t`, so by reading that is fine.
- The comparison must be on outcomes, not trace hashes, because the trace contains monotonic stamps.

## Open questions

- Does the agenda or any tie-break in `crates/sim/src/world` order by absolute monotonic values? If one does, the differential has false positives, and the comparison must be per process rather than over the whole run.
