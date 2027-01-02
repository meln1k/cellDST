# departed-member-released

Gap agent G1 (wildcard W3). Discovery-phase evidence.

## What led to it

No node leaves for good, and no new node id joins, during a judged run in either DST:

- In the core DST, `Machine.retired` is set only in `World::audit` (`crates/sim/src/world/liveness.rs:85-101`), and every crash restarts (`world/process.rs:128-133, 165`).
- In the system DST, attrition always restarts after 1 to 15 s (`sim/fleet/sweep.rs:103-113`), the drain extra restarts 0.5 to 3 s after the deadline (`fleet/faults.rs:157-186`), and the fleet is fixed at n0..n2.

The docs present elastic use ("Add nodes", an autoscaler; `docs/README.md:383-460`). Two production paths exist for nodes that never return:

- **Dead-node GC.** `scan_nodes`/`retire_dead_node` treats any expired record as dead (`node_record_is_dead`, `crates/logic/dead_node_reconciliation.rs:38-45`) and retires it with a tombstone CAS, then a delete (`crates/celld/dead_node_gc.rs:356-405`). A folded record is never deleted.
- **The member-fate grace.** Recovery waits max(3·ttl, 20 s) for a member before treating it as conclusively gone (`crates/celld/node_log.rs:4870-4882`).

In both sims every dead node returns, so these paths always race a restart and never run to their steady state.

`takeover-within-bound` excuses fleet log recovery "while any member of the dead session's ensemble is down (the core model waits until that member answers or is retired, `fold.rs:48-53`)". With a member that never returns, that excuse would cover a permanent wedge.

## Check

**Eventually**, in both DSTs, as a monitor:

- **Bound.** Starts when a node departs for good (a crash or SIGTERM with no restart; the departure is drawn from its own stream). The bound is max(3·ttl, 20 s) + one maintenance tick (30 s) + K, with K = 10 s.
- **What must hold within it.**
  1. Every cell whose record named the departed node is served by a live node: a probe request succeeds, or the record names a live node.
  2. No live node's ensemble names the departed node.
  3. With `alarms` (dead-node GC on), `nodes/<departed>.json` is a tombstone or absent, unless it is still folded or unsealed.
- **Excused:** unhealed faults, and a declared loss for cells whose only copy was on the departed disk.
- **Coverage:** a departure in the calm window followed by no restart, at least 10 per 100 seeds with the draw. Scale-out (a new id joining) is also counted, at least 10 per 100 seeds, as a driver for rebalance.

## Planted bug

In `node_log.rs:4877`, the member-fate grace treats a lapsed lease as "may return" forever (drop `lease_long_dead`), so recovery of the dead session waits indefinitely and clause 1 fails. A core-side plant: `fold.rs` waits for "answers" only, never "retired".

## Relation to existing checks

Narrows the ensemble excuse in `takeover-within-bound` to the production bound. Dead-node GC racing a restart is already judged by `lease-delete-only-tombstone`, so this property does not re-judge it; it adds the case where nothing races.

## Open questions


- In the system DST, which node owns dead-node GC for a departed node when only 2 of 3 remain? This decides whether clause 3 is reachable with `alarms` and a 3-node fleet.

### Investigation Log

#### Does the core fold model have a "retired" signal that a departure without a restart could set?

- Examined (gap-fill review, traced): `crates/sim/src/world/node_log/fold.rs:50-53`, `world/liveness.rs:62-64, 85-101`.
- Found: yes, `Machine.retired`; the audit already retires every machine and adds a new-id node with a deadline.
- Conclusion: resolved; the Status now says Extends the audit goals, and the model plant is dropped.

