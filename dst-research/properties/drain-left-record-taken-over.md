# drain-left-record-taken-over — a record a drained node leaves is served again within a bound

Agent P2 (focuses: distributed coordination and failure recovery). The drain itself belongs to P3 (drain-shutdown-readiness). This file records the trace verdict on the drain-left-record seeds, which the brief assigned to P2, and the property it suggests.

## Trace verdict: system DST seeds 15 and 31 (fleet, epoch GC 1, extras swarm)

Run: `CELLD_SIM_POSTURE=fleet CELLD_SIM_EPOCH_GC=1 CELLD_SIM_EXTRAS=swarm CELLD_SIM_SEEDS=N..N+1 CELLD_SIM_TRACE=1 $SB …`. The traces are `/tmp/dst-research-probes/p2-order/s15.trace` and `s31.trace`. Both seeds replay their sweep findings exactly: trace hashes 5f6cc611b8b0fa61 and f451c0fb1353d35b, 0 violations each.

- **Seed 15:**
  1. n0 held `do:c4` at epoch 2.
  2. n2 was partitioned, and n0's durability proofs for do:c4 e2 timed out ("ltx durability timed out", trace lines 50-54).
  3. At mono 31598 `OperationDeadline{op:29}` released 7 requests with `Err(DurabilityUnproven)`, and the cell reset to `Inactive` (StopCause::Reset, `lib.rs:5338-5351`).
  4. `ReleaseAll` came 3 ms later at 31601 and emitted nothing.
  5. n0 exited at 34309 with `own.json = {n0, e2}`.
  6. Meanwhile n2 routed do:c4 `Remote` to n0 (it read a live lease, `expires_ms` 1800000040327, at 33401), and clients got "draining".
  7. n0's next process re-claimed e3 at about 35.7 s. That restore failed (`disk I/O error`, line 57), and e4 served at about 38.5 s.
  8. The final reads hold every acknowledged write.

  Unavailability for do:c4 lasted from about 31.6 s to 38.5 s.
- **Seed 31:**
  1. n0 claimed do:c4 e3 at mono about 11 s. `RestoreCompleted{op:56, Err(Definite)}` failed the waiting requests with `RestoreFailed`, and an owner read failed too. The cell went `Inactive`, and the record named {n0, e3}.
  2. `ReleaseAll` at 26458 walked only other cells.
  3. n0 exited at 29133, after a moonpool kill, while its drain had already reported drained.
  4. The next process claimed e4 from its own record and served from about 36.5 s.
- **Discriminating detail.** In both seeds the last core action on the cell before the drain was a reset or a failed restore, which left it `Inactive` with the record still naming the node. This is exactly the documented by-design case: "A cell the core gave up on… the record goes on naming the node" (docs/testing.md:2629-2652). No write was lost (0 violations, and the final reads are complete).
- **Verdict:** neither a SUT bug nor a simulator bug. The **property is too strict**: it has no excuse for reset cells. What matters is how long the cell stays unserved, not that a record remains.

## Check

- **Kind:** eventually. It is a **simulator monitor** in the system DST: `crates/celld/sim/fleet/shutdown.rs` records each left record at the exit, and the judge evaluates it at the end over the client history.
- For each left record (cell c, node n, epoch E, exit time t), some client request for c must be answered successfully by some node within `TTL + RESTART_SLACK` (10 s + 10 s) of the latest of three times: t, the end of the last fault on n, and the end of the last fault on any node holding a recovery claim on n's log (I3: seed 3's takeover recovery ran 16 s under partitions). Otherwise **drain-left-unserved**.
- **Excuses:**
  - no client asked for c in that window;
  - n restarted and its new process holds c (the restart is the intended path);
  - an unhealed fault on every node;
  - a node-log recovery of n still in progress under a fault on the recovering node's path to the bucket.
- `drain-left-record` itself stays as an informational watch, or is demoted to coverage.

## Planted bug

Make the drain also refuse a later takeover, for example by leaving the lease unexpired at exit through one last renewal with a long expiry. Or make the takeover path treat a sealed log of a *drained* node as still recovering. Either way, the left cell stays unserved past the bound.

## Relation to existing checks

Extends `drain-left-record` and `drain-kept-record` (watched, about 13k per 100k seeds). It replaces "a record remains", which is benign by design, with "the cell was unserved past a bound", which is the harm. The `liveness` check (enforced) judges only after the 60 s heal, and only that every node serves every cell, so a 20-40 s per-cell outage during chaos passes it.

## From evaluation (synthesis, 2026-12-28)

- Implementability C1: excuses need fault intervals. dst-fit: P2 proposed, kept as an open question.

## Open questions


- Should the core re-activate and hand off, rather than leave, an `Inactive` cell whose record still names a draining node, by restoring it so the restore folds any tail, then running the ordinary handoff proof? A blind release is unsafe in the fleet posture (see the investigation log). A re-activation is a core design change with drain-time cost, and it decides whether this stays a bounded-outage property or becomes a "drain leaves no record" property. `(needs human input)`
- Should the priority rise to P2? dst-fit argues that a 25 s per-cell outage repeated at every rollout step is the unhappy path the sweep already reaches (6 of 100 fleet+swarm seeds; drain-only seed 3). That is an impact judgment no probe settles.

## From P3 (lifecycle transitions; owner of drain-shutdown-readiness)

- **Another hit in a drain-only run.** System DST, fleet posture, `CELLD_SIM_EXTRAS=drain` (no other extras), seed 3, traced (`/tmp/dst-research-probes/p3/drain-s3.txt`). n0 drained and exited at 12831 ms while `cells/do:c1/own.json` and `cells/do:c2/own.json` were both `{"epoch":1,"node":"n0"}`, and its core held both cells as `inactive`. Two left records came from one stop, with no lost-record, alarm or storage extra, so the shape does not depend on the swarm extras.
- **The baseline.** Fleet posture, epoch GC, extras swarm, seeds 0..100: 6 seeds (15, 31, 48, 52, 82, 98). Seed 98's core held the cell as `unknown`, the "record left by the previous process" case (`docs/testing.md:2646-2648`).
- **A harness gap that hides more of these.** moonpool's `cut_pending_graces` force-kills every graceful reboot still in its grace at the chaos end (`RUN_MS` = 40 s; `moonpool-sim/src/runner/orchestrator.rs:946-967`). In drain seed 5, n1's drain began at about 32 s and was killed at 40 000 ms with cause `grace_period_expired`, before `judge_stop` ran. The harness comment says only an overrunning drain is cut (`sim/fleet/faults.rs:157-161`), which is wrong. Stops drawn late in the 4..34 s window are therefore never judged, and their left records are never counted. See `drain-token-released-by-stop`.
- **Lifecycle angle on the open question.** In P2's two traces and in seed 3, the drain's `ReleaseAll` walks only resident and dormant cells (`pump_release`). An `Inactive` cell whose record names the node is one the core already proved it holds nothing unfolded for, unless `keeps_record` applies (`lib.rs:531-533`). It is reset because a proof failed, not because a tail is missing. If the core tracked "my record still names me" for `Inactive` cells, a draining node could release those records with the same read-then-CAS as any release. That would turn a TTL-long outage per rollout step into a handoff. Whether a reset cell can still hold an unfolded fleet-posture tail is the question that decides it. I agree with P2 that this needs a human answer.

## Synthesis

- Found by P2 (traced seeds 15 and 31 while tracing the watched baseline) and by P3 (owner of drain-shutdown-readiness, drain-only seed 3). Both are kept under this slug. P3's harness finding (moonpool's `cut_pending_graces` cuts late stops unjudged) is shared with `drain-token-released-by-stop` and is listed once in the catalog's Simulator gaps.

## From I3 (open-question investigation)

- **The bound must allow node-log recovery under faults, and the "heal" must be defined.** In drain-only seed 3 (fleet posture, `/tmp/dst-research-probes/i3/drain-3.full`), n0 exited at 12 831 ms. Its `Stop` said `sealed: true`, yet its lease record still had `log state "open"`: its last `nodes/n0.json` write was at 10 381 ms. `Stop::sealed` reports that `quiesce_and_seal_within` finished in time, not that the bucket holds a sealed log. `quiesce_and_seal` only stops tasks and runs `close_gracefully` (`crates/celld/node_log.rs:4041-4069`), and main's comment says the seal is "guarded inside". So n2 had to recover n0's log. It claimed recovery at 22 073 ms (after n0's lease expired at about 20.4 s), and the recovery failed repeatedly on an unreachable store (lines 52-60 of the run output). It sealed only at 38 106 ms. do:c1 and do:c2 were claimed at 38 146 and 38 160 ms: **25.3 s unserved**, more than the 20 s bound. Meanwhile n0's restarted process waited out the predecessor recovery ("predecessor recovery in progress"). The run had partitions of n1 (7.6, 4.8 s), n2 (10.7 s) and pauses of n1 (11 s). So the property's "unhealed fault" excuse is what decides this seed, and the excuse must name the faults on the recovering node's path to the bucket, not only the stopped node's.
- **Side finding for `stop-unsealed`.** That check judges `Stop::sealed`, which seed 3 shows can be `true` while the bucket's log state stays `open`. A drained node whose seal was skipped therefore passes `stop-unsealed` and still forces a full log recovery on its taker. This is by trace (seed 3); I did not check how often it happens.

### Investigation Log

#### Should a draining node release `Inactive` cells whose record still names it, or does `keeps_record` forbid it?

- Examined: `crates/logic/lib.rs:524-541` (`keeps_record`, `may_release`), `:5329-5351` (`StopCause::Reset` sets `Inactive`), `:5026-5036` (a failed restore sets `restore_failed` and `Dormant`), `:2265-2284` (`refuse_new_ownership_during_drain`), `:6046-6120` (`pump_release`, which walks only dormant queue brokers, residents and dormant cells), `docs/guarantees.md:236-245` (fleet proof = follower fsync, no bucket), `docs/testing.md:2628-2655`.
- Found:
  - `keeps_record` applies only to `Dormant` cells. A reset cell is `Inactive` and never enters the release walk at all, so `keeps_record` neither allows nor forbids it.
  - A reset follows a failed proof on a cell that was `Resident`. In the fleet posture, writes acknowledged earlier in that epoch may be proven only by follower fsync (`guarantees.md:242-245`) and not yet be in the bucket. A peer that adopted a released record restores from the bucket alone (`keeps_record`'s comment, `lib.rs:525-530`) and would lose them. A takeover from this node recovers its log first and does not. So a blind `ReleaseOwner` of a reset cell is unsafe in the fleet posture.
  - In the bucket posture every acknowledged write had a bucket proof (`guarantees.md:236-238`), so a release looks safe there by reading. I did not check this against in-flight uploads.
  - The safe alternative is re-activation: a draining core may still claim a record that names itself (`refuse_new_ownership_during_drain` returns false when `prior == self.node`). It would restore, folding any tail, and then hand off through the ordinary proof. It does not do this today: the request that would read the record is refused with `NodeUnavailable` (`docs/testing.md:2632-2635`).
- Conclusion: `(needs human input)`. Whether a drain should restore and hand off reset cells, at the cost of drain time, is a design decision. Until it is made, the property stays a bounded-outage liveness check, and "a record remains" stays benign.

#### Is 20 s the right bound when a takeover first needs node-log recovery?

- Examined: system DST drain-only seed 3, fleet posture (bucket writes to `nodes/n0.json` and `cells/do:c{1,2}/own.json`, the fault notes, the recovery errors), `crates/celld/node_log.rs:4041-4069`, `crates/celld/main.rs:4951-4968`, and P2's seeds 15 and 31 (served again 4.2 s and 7.4 s after the exit).
- Found: without faults on the taker's path, the outage is the lease remainder plus the restart: a few seconds to about 10 s, as in seeds 15 and 31. With them, recovery stretched seed 3 to 25.3 s, because `Stop::sealed` does not guarantee a sealed log. The 20 s bound holds only when measured from the heal of every fault that touches the taker's recovery.
- Conclusion: resolved. Keep 20 s (TTL plus restart slack), but measure it from the later of the exit, the end of the last fault on the stopped node, and the end of the last fault on any node holding a recovery claim on its log. Add `node-log recovery under a fault` to the excuses, rather than widening the bound.

