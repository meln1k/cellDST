> **INVALIDATED (second evaluation, 2026-12-28).** The premise is false: no path today sends `RuntimeStopFailed` for a stop the core cannot handle (traced in `evaluation/gap-fill-review.md` claim (b), re-derived independently). The `unreachable!` at `crates/logic/lib.rs:5477` plus the system DST's `actor-panic` and the core DST's panic already catch the planted bug. The shell's mapping in `report_stopped_when_released` belongs in a unit test. The catalog lists this under `Already covered` and `Invalidated`; the file moved to `properties/invalidated/`.

# runtime-stop-failed-contract

From gap agent G2 (coverage-balance G13; sut-analysis §4.14).

## What led to it

- `crates/logic/lib.rs:5446-5478` (`runtime_stop_failed`) handles exactly these pairs:
  - `(Evict, Failed)`;
  - `(Evict, Storage)`;
  - `(Cleanup, _)`.

  Anything else is `unreachable!("only an eviction or a cleanup stop fails")`.
- `take_cleaning` (`lib.rs:5426-5436`) returns `None` unless the cell is in `Phase::Cleaning` at that op.
- The shell sends `RuntimeStopFailed { failure: Storage }` for **any** stop whose release returns `DatabaseUnreadable` (`crates/celld/actor.rs:1316-1333`, inside `report_stopped_when_released`). That loop serves every non-swap cause (`actor.rs:4100-4160`):
  - `Evict` → `StopMode::Evict`;
  - `Cleanup` → `Rebase`;
  - `Fence` → `CloseInPlace`;
  - `Reset` → `Discard`.
- `Reset` stops are `Phase::Cleaning { cause: Reset }` (`lib.rs:3288`, `5320`).
- So if `stop_cell(.., Discard)` or `CloseInPlace` ever returns `DatabaseUnreadable`, a release build aborts the node. For example, `refuse_failed` on a cell already marked failed (`ltx_repl.rs:1027-1033`), when that runs on the discard path.
- **Run** (coverage-balance): `RuntimeStopFailed` is on the system DST's `NEVER event` line over 100 seeds.

## Check

**Always**, as an SUT assertion under `celld_internal_tests` in the shell, at `actor.rs:1323-1333`. A `RuntimeStopFailed` is sent only for a stop whose `StopMode` is `Evict` or `Rebase`. Its core twin is a contract check in `crates/sim/src/checks/contract.rs`: every `RuntimeStopFailed` the shell model sends names a `Cleaning` op whose cause is `Evict` or `Cleanup`.

Coverage: a `RuntimeStopFailed` in at least 1 per 100 system seeds with the storage extra.

## Planted bug

The `Discard` path calls `release` (which starts with `refuse_failed`) before unlinking. A reset of a cell already marked failed then reports `RuntimeStopFailed`, and the core hits `unreachable!`.

## Open questions


None.

### Investigation Log

#### Can `stop_cell` with `Discard` or `CloseInPlace` return `DatabaseUnreadable` today?

- Examined (gap-fill review, re-derived independently in `/tmp/dstr/rederive-gap.md`): `crates/logic/lib.rs:5425-5478, 5731-5747, 5827-5833, 7185-7259, 1817-1824`; `crates/celld/actor.rs:1316-1343, 4083-4160`; `runtime.rs:1149-1190, 1372-1491`; `facet_streams.rs:237-276`; `ltx_repl.rs:1027-1033, 3153-3160, 3193-3295`; `sim/io/cell_host.rs:644, 708-714`.
- Found: `RuntimeStopFailed` comes only from `report_stopped_when_released`. `Storage` needs an error that downcasts to `DatabaseUnreadable`, built only by `refuse_failed` and `release`, which a stop reaches only through `release` (Cleanup) or `evict` (Evict). `Failed` needs a deadline, which only a bounded stop has, and only evictions are bounded. Reset/Discard returns `Ok` for the root and every facet. Fence/CloseInPlace returns only untyped `anyhow` errors and its op is not indexed, so `take_cell_op` drops the event. Swap fails only with untyped errors and is unbounded.
- Conclusion: resolved, the property's premise is false. The `unreachable!` at `lib.rs:5477` cannot be reached today.

#### Is a Fence-caused stop ever in `Phase::Cleaning`?

- Examined: the fence path `lib.rs:7185-7231` and `compensate_retired_runtime` `lib.rs:7246-7259`.
- Found: both emit `StopRuntime` with `op = self.op()` and set `Phase::Fenced`; the op is never indexed.
- Conclusion: resolved, no.

