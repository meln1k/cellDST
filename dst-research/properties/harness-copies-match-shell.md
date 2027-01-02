# harness-copies-match-shell

Gap agent G1 (coverage-balance F2.2 and F2.3, G5). Discovery-phase evidence.

## What led to it

Both simulators re-implement pieces of the shell by hand, and nothing ties a copy to its original. If the shell changes, the simulator keeps proving the old behaviour.

1. **Core DST bucket timeout.** `STORE_TIMEOUT_MS = 15_000` at `crates/sim/src/world/bucket.rs:21-22`, with the comment "(`crates/celld/bucket.rs`)", copies the shell's `with_timeout(Duration::from_secs(15))` at `crates/celld/bucket.rs:665`.
2. **Core DST renewal bound.** `(remaining / 2).clamp(250, 2_500)` at `crates/sim/src/world/shell.rs:95-101` copies `crates/celld/actor/effects.rs:121-128`. They match today (by reading). The shell falls back to the ownership client's own timeout when there is no authority, and the sim falls back to `STORE_TIMEOUT_MS`.
3. **Core DST timer coalescing.** `Slot` at `crates/sim/src/world/shell.rs:17-29` copies `TimerSlot` at `crates/celld/actor.rs:54-72`. The variants correspond one to one today: `Renew`/`NodeLeaseRenew`, `Fence`/`NodeLeaseFence`, `Alarm`/`CellAlarm`, `Deadline`/`OperationDeadline`, `Queued`/`QueuedActivation`, `Recovery`/`OwnerLogRecoveryRetry`, `DrainGrace`. `crates/sim` cannot see `celld` (its dependencies are `celld-logic` and ltx), so no compile-time tie exists.
4. **System DST recovery listener.** `serve` at `crates/celld/sim/fleet/node.rs:417-454` and `wire.rs:332-337` answer only `/peer/log/seal` and `/peer/log/tail` while recovering, "as `main`'s internal listener does". `main`'s rule is `HttpSurface::Recovery` at `crates/celld/main.rs:3010-3021`, which `recover_with_follower_listener` serves at `:3067-3105`. One difference by reading:
   - **Main** retires every recovery-surface connection when recovery ends (`drain_tx.send(true)` and waiting for the connections, `:3101-3103`), so a peer reconnects and reaches the normal surface.
   - **Harness** snapshots `recovering` per connection at accept (`node.rs:440-442`) and never retires the connection, so a keep-alive connection opened during recovery would keep answering 503 after recovery.

   Whether the harness's peer client reuses connections across that point is unknown.

## Check

- **Differential, unit-level.** Move each shared rule into `crates/logic`, where both crates can call it:
  - the attempt timeout;
  - `renewal_attempt_bound_ms(remaining)`;
  - a `timer_slot(&Timer) -> SlotKey` mapping;
  - the recovery allow-list `recovery_allows(path)`.

  Then make the sim's copy a call to it. Where a move is not possible, add a test under `celld_internal_tests` that compares the shell's value with the sim's constant through a `pub` re-export in `celld-logic`.
- For item 4: the harness either calls the shared `recovery_allows` and retires its recovery connections as `main` does, or a system-DST **Never** check fires when any non-seal and non-tail `/peer/` request is refused 503 "predecessor recovery in progress" by a process whose `recovered` flag is already set.

## Planted bug

- Change the shell's renewal clamp at `actor/effects.rs:126` to `clamp(250, 5_000)` without touching the sim. The differential fails, and no sweep does today.
- For item 4: drop `"/peer/log/tail"` from `main.rs:3013`. No DST sees this today, because the harness has its own list.

## Relation to existing checks

New. AGENTS.md requires a simulator refactor to keep trace hashes, and the variants that are new to the core are exhaustive matches. Neither covers a changed constant or a changed rule on the shell side.

## Caveats

This is unit-test territory (`Coverage: none, unit test`). Its value is that it guards every other core-DST property against judging a stale model.

## From the second evaluation (gap-fill review, 2026-12-28)

- Gap review, lens 1: the entry mixed a unit-level comparison with a system DST Never, which the catalog format forbids. Split: the connection-lifetime clause is now `recovery-surface-stale` (its evidence file holds the listener material and the moved open question). This entry is a unit-level consistency test; Type changed from Differential to Safety and it moved out of the Differential category. All cited lines were checked by the review.

## Open questions


- Are there more hand-copied rules than these four, such as the 3x-TTL member grace (`node_log.rs:4877`) or the drain token TTL? A grep for "as production does" and "(`crates/celld" in `crates/sim/src/world/` would list them.

