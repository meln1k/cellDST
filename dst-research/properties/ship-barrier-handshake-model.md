# ship-barrier-handshake-model — no fleet round slips past a reconfiguration's drain barrier

Agent P4 (owner: shell-concurrency-atomics; focus: determinism and model fidelity).

## What led to it

- A Dekker-style handshake between two real threads (`crates/celld/node_log.rs`):
  - `ShipperHandle::ship_batch` (`:3695-3707`) does `outstanding.fetch_add(1, SeqCst)`, *then* `degraded.load(SeqCst)`. If the log is not degraded, it takes sequence numbers and ships the round to the current ensemble.
  - `maintain` (`:5533-5541`) does `current.degraded.store(true, SeqCst)`, *then* `log_tier::may_reconfigure(current.outstanding.load(SeqCst) > 0, …)`. If nothing is outstanding, the old fragments become abandonable and the ensemble is replaced.
- The comment at `:3695-3699` records a past bug: "the old order let a batch slip past a reconfiguration's decision and fleet-ack frames on the retired ensemble that the barrier never counted." The safety of fleet acknowledgements (S20, S26, S31) rests on this order.
- **Neither DST can see it.**
  - The core DST has no shell; its node log is a model (`crates/sim/src/world/node_log.rs`).
  - The system DST runs one thread. `asyncrt::blocking` is a task (`asyncrt/provider_exec.rs:146-151`), and there is no `.await` between `fetch_add` and `load`, or between `store` and `load`. The two sequences never interleave there, so reverting the order is invisible to every check (SUT analysis §3.2, W2).
- The same pattern recurs elsewhere: `activated` around `live_log.activate` (`node_log.rs:3772-3784`), and the compaction flags `queued/retry_after_ms/cancelled` (`ltx_repl.rs:4547-4580`).

## The property

In every interleaving of `ship_batch` and `maintain` on one shipper: if `maintain` observed `outstanding == 0` after setting `degraded`, then no `ship_batch` that read `degraded == false` assigns sequence numbers on that ensemble afterwards. Equivalently, every round shipped on the retired ensemble is counted by the barrier that retired it.

## Where the check goes

**Small-model check.** It is a `loom` (or `shuttle`) test in `crates/celld`. The test extracts the two atomic sequences into a model with the same `SeqCst` operations: two or three threads, one `maintain` and two `ship_batch`, with an assertion on a ghost counter of rounds shipped after the barrier passed. The repository has no loom or shuttle dependency today. The cheaper alternative is to put the two sequences behind a small `struct DrainBarrier` that both paths call, and model-check that struct alone.

Kind: always, over all interleavings. Coverage: none (unit/model test).

## Planted bug

The documented old order in `ship_batch`: `degraded.load` before `outstanding.fetch_add`. loom finds the interleaving ship-load(false) → maintain-store(true) → maintain-load(0) → ship-fetch_add → ship on the retired ensemble. Weakening either operation to `Relaxed`/`Acquire`-`Release` is a second plant: store-buffering needs `SeqCst` on both sides.

## Relation to existing checks

New. Consequences would surface, if ever, as `lost-write` or `declared-loss` (system) only with real threads, which no simulator has. `fleet-proof-unbacked` (core, watched) judges the *model's* fleet proofs.

## Scope of related flags

- `activated` (`node_log.rs:3753-3784`) is a monotone latch inside each round's future: it is loaded as false, the activation is CASed, and it is stored as true only once that is applied. It is not a store-buffering handshake. A round credits a fleet ack only after it, or an earlier round, applied the activation, whatever the interleaving. Two pipelined rounds may both activate, which is a redundant conditional write. It needs no model.
- The compaction requeue (`ltx_repl.rs:4547-4580` against `enqueue_compaction`, `:4317-4347`) is the same store-buffering shape as the ship barrier. The worker stores `queued = false` and then loads the source watermark. A publisher advances the watermark and then CASes `queued` from false to true. Its failure is a lost wakeup (a compaction not requeued until the next publication), not a lost acknowledgement. It can reuse the same model harness with its own invariant, "a publication after the worker's last load is never left unqueued", as a separate, lower-priority test.

## From evaluation (synthesis, 2026-12-28)

- Implementability: the model needs the handshake extracted into its own type first; as specified it would check a copy.

## Open questions

None open; see the Investigation Log.

### Investigation Log

#### Is `ShipperHandle` called from more than one OS thread in production?

- Examined: `crates/celld/node_log.rs:3683-3707` (`ship_batch`), `:4170-4200` (`ship_at_epoch` calls `ship_batch` under the manager's `inner` std mutex), `:5468-5545` (`maintain`: clones `inner` under the same mutex, *releases* it, then `degraded.store` and `outstanding.load`; it also holds `live_log`, an async lock the ship path does not take), `:6136, 6212` (`maintain` runs in the maintenance watcher task), `ltx_repl.rs:5280-5297` (the ship loop calls `ship_at_epoch` at submission inside its own spawned task), and `crates/celld/main.rs:3175-3178` (`tokio::runtime::Builder::new_multi_thread()`).
- Found: the ship loop and the maintenance watcher are separate tasks on a multi-thread Tokio runtime, so they can run at once on two worker threads. No lock spans the handshake: `maintain` drops `inner` before its store and load. The race is real in production, not latent.
- Conclusion: resolved. The property stands at P2.

#### Should the same model cover the `activated` flag and the compaction flags?

- Examined: the code under "Scope of related flags" above.
- Found: `activated` is a latch with no cross-variable ordering requirement. The compaction requeue is a store-buffering pair with a liveness consequence.
- Conclusion: resolved. Model the ship barrier alone, as specified. `activated` needs no model, and the compaction requeue is an optional second instance of the same harness with a lost-wakeup assertion.
