# no-false-failure-when-quiet — a healthy fleet fails no request

Agent P4 (liveness-bounds owner; focus: model fidelity, wildcard).

## What led to it

- The claim (V14, `crates/logic/durability.rs:16-24, 53`): "a stalled store fails waiters one budget after its last proof; **a healthy busy node fails nobody**." `docs/guarantees.md` describes `DurabilityUnproven`, `AcquireFailed`, `RestoreFailed`, `ResolveFailed` and `NodeUnavailable` as answers to real trouble.
- No oracle penalises a false failure (SUT analysis §6, "fail safe can hide availability bugs").
  - `unanswered` and `unresolved` count an error answer as an answer.
  - `liveness` needs only one success per cell, and its goals retry every 200 to 500 ms until the deadline (`world/liveness.rs:141-149`), so intermittent false failures are invisible.
- **Probe (run): core swarm seed 1**, quiet window t ∈ [35 000, 43 000) (settle = chaos + 15 s; clients stop at 43 s). The trace has 1661 `Ok` results and 2 errors. Both are `Err(NodeUnavailable)` from n2, which began a preserve (`BeginPreserve`) at t=38174, for requests that n0 had forwarded on a cached route (`Ok(Remote{node: "n2", epoch: 1048579})`). Those two are an operator act, not a false failure. The window looks clean but needs that excuse.

## The property

In a quiet fleet (from `settled_from()`, `world/liveness.rs:58`, until clients stop), every client request that does not cancel ends in success, or in an excused refusal. The excused refusals are:
- a handler error the workload drew (`error_probability`);
- `CapacityExhausted` while every candidate node is at `max_resident` or under memory pressure;
- a refusal by a node that is draining, preserving or rebalancing, or that is the target of such an operator act in the window;
- an alarm-imminent or other documented eviction refusal;
- a storage failure on a replica whose bad sector was drawn during chaos. `bad_sector` is sticky on the open replica (`crates/sim/src/world/clients.rs:747-761`), so it keeps failing reads after `chaos_ms` until the replica is discarded.

`CapacityExhausted` is excused only while the cell waits for capacity (`WaitingCapacity`: residency or memory at the cap). The same answer after a `WaitingActivation` timeout, behind `max_activations` for a whole `operation_deadline_ms` (`crates/logic/lib.rs:2094-2105, 6434-6477`), means an activation stuck for 15 s in a quiet fleet, so it is a hit.

Any `DurabilityUnproven`, `AcquireFailed`, `RestoreFailed`, `ResolveFailed`, `RuntimeFailed`, `PublishFailed` or `NodeUnavailable` without an excuse is a false failure.

## Where the check goes

- **Core DST, simulator monitor**, at each client completion (`world/clients.rs`, where answers are counted). Kind: always, on every quiet-window answer. Start it watched, as `quiet-failure`.
- System DST: no quiet client traffic exists. Clients stop at `RUN_MS`, and only the liveness probe runs after heal (`sim/fleet/clients.rs:88-110`). Not applicable until a calm workload phase exists.

## Planted bug

In `owner_cas_completed` (`crates/logic/lib.rs:4913-4923`), a `CasOutcome::Rejected` (another ingress won the race to claim a cold cell) fails the waiting requests with `AcquireFailed`, instead of re-reading the owner and routing remote. Cold cells are common in a quiet fleet: idle eviction (`idle_evict_ms`), rebalances and evictions keep making cells dormant, and requests for one cell arrive at several ingresses. The planted bug makes the losing ingress fail its callers. Every safety check stays clean, goals succeed on a retry, and `unanswered` counts the failure as an answer.

Not usable as a plant here: changing `QUEUED_BUDGETS` or the fixed-budget regime (`crates/logic/durability.rs:16-24`, the 2026-09-01 false-failure incident). The core DST does run `proof_deadline` (`world/replicator.rs:14, 692`), but its 10 s budget (`PROOF_BUDGET_MS`, `replicator.rs:31`) is never approached by a quiet fleet's upload latency, so that regression stays invisible without a burst workload (simulator gap).

## Relation to existing checks

New. `unanswered` and `unresolved` bound *when* a request resolves, not *how*, and `liveness` needs only one success per goal.

## Caveats

- The quiet window in a swarm run is short: about 8 s from 35 s to 43 s. A calm traffic phase after settle would add triggers cheaply (simulator gap).
- Per-call shell faults stop at `chaos_ms` (Investigation Log); only the sticky bad sector outlives chaos, and it is excused above.
- Production does not re-dispatch a forward that a draining or preserving target refused with `NodeUnavailable` (503, no stale-route header; `crates/celld/main.rs:2073-2096`), and the core DST's ingress matches that (`crates/sim/src/world/clients.rs:465-488`). The excuse for refusals by a draining or preserving target therefore stays until the owner decides whether that refusal should be re-dispatchable (open question).

## From evaluation (synthesis, 2026-12-28)

- Implementability: hook the route-completion and release sites. Coverage-balance G9: open question added on admission 503s.

## Open questions


- (needs human input: production and the core DST both pass a forwarded request's `NodeUnavailable` to the caller without re-dispatch, although the target ran nothing; only `Route::Remote` and `CapacityExhausted` carry the stale-route header, `crates/celld/main.rs:2073-2096`) Should a forward refused by a draining or preserving target before it started be re-dispatched, as `NotOwner` is (`crates/logic/routing.rs:20-58`)? If yes, seed 1's two errors are false failures and the draining/preserving excuse shrinks to refusals at the ingress itself. If no, the excuse stays as written.
- Are admission refusals (V28: 64 fetches per DO, then 503 `Retry-After: 1`) excused, or hits? Coverage-balance G9 could not tell from the excuse list. If they are hits, a burst workload would flag designed back-pressure.

### Investigation Log

#### Do the per-call `Chances` faults stop at `chaos_ms`?

- Examined: `crates/sim/src/world/faults.rs:16-35, 37-61, 83-86` (`Chance::fires(chaos)` is `chaos && rng.chance(rate)`; `in_chaos` is `t < chaos_ms`), every call site (`world/shell.rs:230-233, 256, 273-274`, `world/replicator.rs:389-390`, `world/clients.rs:754-757`), the bucket faults (`world/bucket.rs:242-260`, gated on `t < chaos_ms`), surges (`faults.rs:147-150`), lost records (`world/lost_record.rs:38`) and the fault schedule (`faults.rs:123, 148, 175, 222`).
- Found: start, cold-start, slow-start, publish, reuse and storage chances all pass `in_chaos()`, so none fires after `chaos_ms`, and the bucket faults and surges stop too. One exception: a bad sector drawn during chaos stays on the open replica (`replica.bad_sector` is sticky, `clients.rs:757-760`) and fails later reads of it. Operator acts (preserves, rebalances, drains) continue after chaos; seed 1's preserve at t = 38174 shows it.
- Conclusion: resolved. Add the sticky-bad-sector excuse. Operator acts stay excused.

#### Should the ingress retry a forward that a preserving target refused before starting it (S48)?

- Examined: `crates/logic/routing.rs:1-58` (`Attempt::NotOwner`, `NeverConnected`, `Ambiguous`); `crates/celld/main.rs:345-360` (`classify_remote_attempt`), `:1414-1421` and `:1175` (`STALE_ROUTE_HEADER` maps to `NotOwner`), and `:2073-2096` (the forwarded target answers `409` plus the stale header only for `Route::Remote` and `CapacityExhausted`, and `503 route failed` for any other `RequestError`, `NodeUnavailable` included). Also `crates/logic/lib.rs:2271-2284, 3740-3752, 3870-3873` (`NodeUnavailable` from a draining node, or a node that is not authoritative), `crates/sim/src/world/clients.rs:1-17, 465-488` (the sim's ingress bounces only on Remote/CapacityExhausted and settles every other error as a failure), and `docs/guarantees.md:410-418`.
- Found: production does not re-dispatch the refusal, and the sim models that faithfully. The refusal happens in the core's routing, before any handler runs, so re-dispatching it would not break at-most-once. The design text names only "a peer answered that it no longer owns the cell" and "never connected" as retryable.
- Conclusion: needs human input. Whether a draining target's `NodeUnavailable` should carry the stale-route header is a design choice. Until it is decided, the excuse stays, and the seed-1 errors stay excused.

#### Which refusals count as healthy under load beyond the capacity cap?

- Examined: every `CapacityExhausted` producer in `crates/logic/lib.rs` (`:4185-4196` capacity handoffs, `:6434-6477` `expire_queued` for `WaitingActivation`/`WaitingCapacity` after `operation_deadline_ms`), `admit_or_queue_activation` (`:2094-2105`), `docs/README.md:397-441` (placement, `capacity_waiting`, `activation_waiting`) and `:700-712` (hot-cell overload: `503` with `X-Celld-Overload`, a shell admission limit of 64 that the core DST does not run).
- Found: below `max_resident`, `CapacityExhausted` comes only from a request queued behind `max_activations` for a whole operation deadline (15 s), or from a capacity handoff that the target cannot take. In a quiet sim fleet, restores take milliseconds, so a 15 s queue means a stuck activation. Hot-cell overload is a shell-only refusal and cannot occur in the core DST.
- Conclusion: resolved. Excuse `CapacityExhausted` only from `WaitingCapacity` or when every candidate is at `max_resident` or under memory pressure. Count it as a hit after a `WaitingActivation` expiry.
