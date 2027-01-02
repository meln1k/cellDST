# core-state-bounded-by-live-work — in a quiet node, the core's per-request and per-cell bookkeeping holds only live work

Agent P3 (focus: resource boundaries). Covers the watched core kind `capacity-mark-leaked` (90 of 500 seeds), which the brief asked me to trace.

## Trace verdict: capacity-mark-leaked (core DST, swarm seed 11)

The trace is `/tmp/dst-research-probes/p3/core-s11.trace`.

- **The hit.** `WATCH 11: t=1947 capacity-mark-leaked: n1#1 still marks request 174 as a capacity handoff after it ended`.
- **What the trace shows, at t=1947:**
  - `n1 <- CapacityRequestAt { request: 174, cell: "c1" }`
  - `n1 -> Complete { request: 174, result: Ok(Remote { node: "n2", epoch: 0 }) }`

  The capacity-handoff request was answered at once from a cached remote route.
- **The mechanism** (`crates/logic/lib.rs`):
  - `request()` inserts into `capacity_requests` before routing (`:3739-3741`).
  - `request_authorized`'s cached-route arm pushes `Effect::Complete` itself (`:3842-3858`), as do the `Fenced`, timed-out-start and draining-`Inactive` arms (`:3859-3870`). **(I1)** So does `request()`'s own not-authoritative arm (`:3745-3751`). None of them goes through `complete_request`, which is the only routing path that removes the mark (`:1932`).
  - `cancel` also removes it (`:4015`), but production sends no cancel for an answered request.
  - The only bulk prune is in `begin_preserve` (`:4112-4115`).
- **Discriminating detail.** The set is consulted only via `cell.requests` filtered by membership (`:4185-4195`), and a leaked id is on no cell. So the leak **decides nothing** but grows by one id per such request for the process's lifetime. That matches `docs/testing.md:933-944`.
- **Verdict: a core bug** (a resource leak, not a safety bug). It is correctly watched.

## Wider by reading: `cells` never drops `Inactive` entries

- **The map.** `State.cells: BTreeMap<CellId, Cell>` (`lib.rs:736`).
- **The access pattern.** Every handler takes a cell out with `self.cells.remove(&id)` and puts it back (38 `remove` and 50 `insert` sites, for example `request_authorized` at `:3825` with `unwrap_or_default()`).
- **No drop path.** I found no path that drops an entry once it is `Inactive` with no requests, ops or sightings: no `retain` on `cells` exists (`grep -n 'retain(|' lib.rs`).
- **Ingress makes it unbounded.** A node that forwards requests for cells it does not own keeps a `Phase::Remote` entry with a route cache for each one (`:3842`), and keeps it once the cache expires. An ingress node's core state therefore grows with the number of distinct cells it has ever seen, not with the cells it holds.
- **Production versus the sims.** Production fleets have one cell per DO (rooms, documents, tenants; R:84-92), so this is unbounded in production. Both sims use at most 10 cells (core DST) or 6 (system DST), so it is invisible there.
- Confidence that no drop path exists is **medium**: by reading only, and 38 removal sites were not all inspected. **(I1)** There are 25 `self.cells.remove` sites (24 in `lib.rs`, 1 in `lost_record.rs`). All were checked, and every path re-inserts, so confidence is now high (by reading). Stale `Phase::Remote` entries with a dead cache accumulate too, and the bound must count them.

Other request- or op-keyed collections: `request_cells`, `active_requests`, `admitted_gates`, `gate_pinned`, `barriers`, `ownership_refreshes`, `eviction_notifications`, `retired_runtime_ops`, `timed_out_runtime_starts`, `lost_records`, `handoff_requests` (`lib.rs:698-911`). Only the capacity and handoff marks are judged for leaks (`checks/ledger.rs:115-136`).

## Check

- **Kind:** eventually. It is a simulator monitor in the core DST, in `checks/ledger.rs`, judged on the 1 s load sample once the fleet is quiet (`settled_from()`), like the other quiet-fleet judges.
- **What is computed, from `State::ledger()`, per process:**
  - **(a) No request-keyed entry for an ended request.** Every id in `capacity_requests`, `handoff_requests`, `request_cells`, `active_requests`, `admitted_gates` and `gate_pinned` is pending, active or an open offer. That generalises the existing `marks` judge.
  - **(b) No op-keyed entry for an op the shell has answered.** Every op in `barriers`, `ownership_refreshes`, `eviction_notifications`, `retired_runtime_ops` and `timed_out_runtime_starts` is still outstanding at the shell. The sim knows its in-flight effects.
  - **(c) No idle cell entries past a bound.** The number of `cells` entries that are `Inactive` with no requests, ops, sighting or route cache in use is ≤ a small bound, for example the number of cells touched in the last N seconds.

    **(I1)** Idle means: `Inactive`, or `Remote` with a non-reusable cache, with `alarm`, `alarm_wake`, `resume_epoch`, `resume_demand` and `confirming` clear, and no requests, ops, refusals or sockets. An entry with an armed alarm or a resume epoch is not idle.
- **The ledger must expose the extra collections.** Only (c) needs a new ledger field, `cells` by phase, which it already has as `LedgerCell` (`ledger.rs:45`).
- **Excuses:** a fenced core (`ledger.rs:28`); state awaiting a late reply the sim still has in flight.
- **Why this kind:** a leak is visible only once work stops. During chaos the sets legitimately hold live work.

## Scenario

- Today's swarm reaches (a) (`capacity-mark-leaked` 90 of 500) and probably (b).
- **(c) needs a workload change (simulator gap).** Many distinct cell ids: for example a long tail of 1 000 ids drawn with a Zipf-like weight, beside the existing hot cells. The cells must come from a stream of their own so that old seeds keep their hashes.
- Coverage: an ingress node forwards requests for ≥ 100 distinct cells it never owns, in at least 10 of 100 seeds.

## Planted bug

- **For (a):** drop `self.request_cells.remove(&request)` in one answer-at-once arm, for example the `Fenced` arm. That is a core change; the project's `Mutation`s are shell-only, so the planted bug would be a patch used only in evaluation.
- **For (b):** forget `self.retired_runtime_ops.remove(&op)` at `lib.rs:7241`.
- **For (c):** none is needed beyond today's code, which already fails it by reading. A later fix that prunes idle `Inactive` entries becomes the regression to keep.

## Relation to existing checks

- **Extends `capacity-mark-leaked` and `ownership-mark-leaked`** (`checks/ledger.rs:115-136`, watched). It adds the other request- and op-keyed collections, and per-cell growth, which no check judges.

## From I1 (open-question investigation)

**No drop path exists for `State.cells` (by reading, higher confidence).** There are 25 `self.cells.remove(` sites, not 38: 24 in `crates/logic/lib.rs` and 1 in `lost_record.rs:84`. A script (`.amp/in/orb-backup/i1_cells.py`) lists each site's enclosing function with its insert and return counts. Every site with an early return was read by hand:
- `alarm_observed` `:3253`;
- `cell_alarm_timer` `:3425`;
- `alarm_finished` `:3601`;
- `capacity_peers_read` `:4492`;
- `node_log_recovered` `:4750`;
- `retry_owner_log_recovery` `:4823`;
- `runtime_start_timed_out` `:5121`.

Each re-inserts on every path. `take_cleaning` (`:5426-5435`) returns the cell to its two callers, and both re-insert (`:5452-5477`, and `eviction_stop_failed` at `:5532`). The two `retain` calls at `:2164` and `:2208` act on local vectors. `begin_preserve` and `fence` re-insert every entry (`:4068`, `:7184`).

**So (c) is unbounded:** one entry per cell ever seen. A request for an unknown cell creates one (`request_authorized`, `:3825`, `unwrap_or_default()`), and so do a fleet wake hint (`:3989`) and a worker route.

**Correction to (c): stale `Phase::Remote` entries accumulate too.** An expired route keeps `Phase::Remote` with a dead cache: `route_refresh_expired` only spends the refresh (`remote_route.rs:359-363`), and the next request re-resolves from the `Inactive | Remote` arm (`lib.rs:3913-3925`). The bound must count `Inactive` entries **and** `Remote` entries whose cache is not `reusable` (`remote_route.rs:84-90`).

**What an idle entry still carries.** The `Cell` fields (`lib.rs:398-510`) that outlive work and would make pruning unsafe or lossy:

- `alarm` (`Armed`/`Firing`) and `alarm_wake`. An `Inactive` cell's alarm timer wakes it (`cell_alarm_timer` Inactive arm, `:3505-3517`). If the entry were pruned, `cell_alarm_timer` would find nothing (`:3425-3427`) and drop the timer-driven wake. The bucket wake entry would remain the only path.
- `resume_epoch`. A clean reload's local database is reused only through it (`:2177`, `:2262`, `:4284-4289`). Pruning it loses the reuse: a cost, not a safety issue.
- `restore_failed` and `unrestored_claim`. They feed `keeps_record` (`:531-533`), which matters only while the node holds the record (Dormant). Both are recomputed on the next claim (`:4325`, `:4869`) and cleared by a successful restore (`:4981-4982`). On an `Inactive` entry they are inert.
- `alarm_source`. It orders alarm publications against `held_epoch` (`:3273-3276`). An `Inactive` entry has no `held_epoch`, so it is inert.
- `capacity_refusals`, `requests`, `waiting_for`, `releasing`, `restoring`, `websockets`, `queued_generation`. These are live work. An entry holding any of them is not idle.
- `last_used_mono_ms`, `last_used_request`, `local_request_count`, `eviction_refused_mono_ms`, `isolate`, `generation`. Ordering and statistics only, harmless to drop for an `Inactive` cell.

**A safe idle predicate** is therefore: phase `Inactive`, or `Remote` with a non-reusable cache; `alarm`, `alarm_wake`, `resume_epoch`, `resume_demand` and `confirming` all clear; and no requests, ops, refusals or sockets. The check's bound applies to entries that match it.

**The capacity mark is read only while a request is parked.** It is read in two places:
- `capacity_requests` filtered through `cell.requests` (`lib.rs:4185-4195`);
- the queue-deadline refusal loop over `queued.requests` (`:6471-6477`).

Both see parked requests only. The mark is set before routing (`:3739-3741`) and removed only by `complete_request` (`:1932`), `cancel` (`:4015`), the queue loop (`:6477`) and `begin_preserve` (`:4112-4115`).

**The answer-at-once arms that leak it:**
- the cached `Remote` arm (`:3842-3858`);
- `Fenced` (`:3859-3862`);
- the timed-out start (`:3863-3866`);
- draining `Inactive` (`:3867-3870`);
- **the not-authoritative arm of `request()` itself (`:3745-3751`), which the trace verdict above missed.**

`handoff_requests` must stay marked before routing, because `request_authorized` reads it during routing (`:3902`). For both marks, the smallest complete fix is one cleanup in `request()` after routing: if the request is not parked (`!request_cells.contains_key`), remove its marks. That covers every current and future answer-at-once arm. The planted regression is then dropping that one cleanup line.

## From evaluation (synthesis, 2026-12-28)

- Re-derived (`/tmp/dstr/rederive-eval.md`, claim 2): clause (a)'s "pending" and "active" invariants are tautologies (`ledger.rs:138-139`); the claim that (a) needs shell ground truth is refuted, because `capacity-mark-leaked` already compares `capacity_requests` with `pending_requests`; mark removals also happen at `begin_preserve` (`lib.rs:4112-4113`) and `expire_queued` (`lib.rs:6477`).
- So the capacity-mark leak is the existing check's finding, not this property's; the catalog no longer marks this property `fails today`. Its added value is (b) and, mainly, the per-cell map growth (c), which is by reading only.
- The open question about the capacity-mark fix stays: it now concerns the existing check's fix.

## Open questions

- Should the capacity-mark fix be a single post-routing cleanup in `request()`, or per-arm removals? (needs human input: a design choice for the owner. Evidence above favours the single cleanup, which also covers the not-authoritative arm at `lib.rs:3745-3751`.) It decides the planted regression, not the check.

### Investigation Log

#### Q1: Does an `Inactive` entry carry state the core must keep, and is pruning it safe?
- **Examined:** the `Cell` struct (`lib.rs:398-560`) and every use of `restore_failed`, `unrestored_claim`, `resume_epoch`, `alarm_source` and `owner_log_recovery_attempts`; `cell_alarm_timer` (`:3425-3530`); `remote_route.rs:66-90, 359-363`.
- **Found:** `alarm`/`alarm_wake` and `resume_epoch` must be kept. The rest is inert or statistics on an `Inactive` cell. Stale `Remote` entries also accumulate.
- **Not found:** a remote-route cache, epoch hint or lost-record sighting on an `Inactive` entry. Lost records live in `lost_records`, not on `Cell`.
- **Conclusion:** resolved. Pruning is safe under the predicate above. Without pruning, (c) is a real leak, not an intentional cache.

#### Q2: Is any of the `cells.remove` sites a drop without a re-insert?
- **Examined:** all 25 `self.cells.remove(` sites (script plus manual reading of the early-return ones), and all `retain`/`clear` calls in the module.
- **Found:** every path re-inserts. The "38 sites" count in the earlier text is corrected to 25.
- **Not found:** any drop.
- **Conclusion:** resolved. (c) is unbounded by reading. The claim's confidence rises from medium to high, though still not run, because the sims have at most 10 cells.

#### Q3: Should the capacity-mark fix go in the answer-at-once arms, or should `request()` mark only after routing?
- **Examined:** `request()` (`lib.rs:3720-3752`), `request_authorized` (`:3824-3930`), `complete_request` (`:1925-1934`), and every read of `capacity_requests` and `handoff_requests`.
- **Found:**
  - The capacity mark is read only for parked requests.
  - `handoff_requests` is read during routing, so it cannot move after routing.
  - A fifth leaking arm exists: not-authoritative.
- **Not found:** an owner statement of intent.
- **Conclusion:** (needs human input). The evidence favours one post-routing cleanup in `request()`.
