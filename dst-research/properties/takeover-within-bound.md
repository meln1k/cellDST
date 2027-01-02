# takeover-within-bound — a dead owner's cell is served elsewhere within a lease-scale bound

Agent P4 (focus: time and numbers; liveness-bounds owner).

## What led to it

- The claims:
  - "A failed machine's cells are served elsewhere once its lease expires" (V1; `docs/README.md:50-51`, `docs/guarantees.md:398-400`);
  - "~11 s at the tail" is measured (`docs/testing.md:3248-3250`);
  - a lost record is held one TTL and repaired by 2 TTL at the latest (V5, `lost_record.rs:16-49`).
- What checks today:
  - Core DST `liveness` (enforced) asks only for one write per cell within 30 s *after* every fault (`world/liveness.rs:62-102`).
  - `unanswered` (watched) allows 30 s, counted from settle.
  - System DST `liveness` allows 20 s after a 60 s heal.

  None measures time-to-takeover, and none runs during chaos. `liveness` is pinned only by total-failure mutations (`RejectClaims`, `CleanupRetriesUnreadable`). The SUT analysis (§6) notes that every liveness check is post-heal and coarse.
- The takeover path is `resolve_owner_read` → `ReadingNodeLease` → (fleet: `RecoveringOwnerLog`) → `Acquiring` with takeover (`crates/logic/lib.rs:4637-4700`; the peer's expiry test is `peer.expires_ms > now_ms` at `:4544`). Each step is a bucket round trip with its own 15 s `OperationDeadline`.

## The property

Suppose a client request (or an alarm wake hint) for cell c reaches a live, authoritative, non-draining ingress P at true time t, and c's record names a node O whose lease had expired on P's own clock before t: O's process is dead or fenced. Takeover is demand-driven: an activation starts only from a request or a wake hint (`admit_or_queue_activation` callers, `crates/logic/lib.rs:2094-2105`; `wake_hint`, `:3951-3990`). So the clock starts at the first such request or wake after the expiry, never at the expiry itself. Then the request is answered with success within B = ttl + K, unless a fault disturbed P or the bucket during [t, t+B]. K covers the takeover chain's round trips plus restore and start, for example 5 s at the sim's store latency (≤ 120 ms per hop outside spikes).

Excuses:
- a pause, partition, gray disk or bucket fault on P or on the path in the window (`World::disturbed_until`, `world/liveness.rs:45`);
- a lost record (V5: B becomes 2·ttl + K);
- fleet-posture log recovery that waits on an undecided follower. The core DST's model waits for every unanswering, unretired member until it answers or is retired (`crates/sim/src/world/node_log/fold.rs:48-53`), with no grace timer. Production waits until such a member's lease is `max(3·ttl, 20 s)` past its expiry (`crates/celld/node_log.rs:4870-4895`; `docs/guarantees.md:337-342`). Excuse the request while any member of the dead session's ensemble is down, or, if it is to be judged, give the bound `ttl + max(3·ttl, 20 s) + K` from that member's expiry;
- memory or capacity refusal (`CapacityExhausted` with every node at `max_resident`);
- a handler error the workload drew.

## Where the check goes

- **Core DST, simulator monitor**, in `world/judges.rs` next to `judge_answered`. It is an **eventually** check, judged per request on its answer or at its deadline.
- Trigger bookkeeping: when a process dies (`process.rs:133`) or halts, record its cells and its last published `expires_ms`. A client request (`clients.rs` `arrive`) to another node for such a cell starts the clock.
- Coverage requirement: takeovers measured with no excuse, at least 1 per 20 seeds.

## Planted bug

The takeover gate waits an extra lease: `peer.expires_ms + ttl > now_ms` at `lib.rs:4544`, or the lost-record hold (`lost_record.rs:139`) applied to every dead owner. Both are "safe" changes. Every safety check stays clean, and `liveness` (30 s) still passes for TTL ≤ 10 s. Each takeover now takes at least 2·ttl, which this check flags.

## Relation to existing checks

New. It is strictly tighter than `liveness` (core), and it judges during chaos, which no liveness check does. `zombie-process` bounds the dead node's *own* halting, not its cells' new home.

## Simulator gaps that matter

- The core DST schedules crashes only in the first 20 s, together with every other fault, and restarts the same node after 1 to 3 TTL (`world/faults.rs:221-252, 334-348`). A clean "one crash in a calm fleet" measurement is therefore rare. A crash fault in the calm window (post-chaos, with no other faults) would give the property clean triggers. Without it, most triggers are excused.
- Clients pick an ingress by the core's own `node_authoritative()` (`clients.rs:277-286`). That is realistic as a health check, but a suspended node keeps its traffic.

## From evaluation (synthesis, 2026-12-28)

- Re-derived (`/tmp/dstr/rederive-eval.md`, claim 3): implementability's "vacuous" is too strong; the property is nearly vacuous (about 1 in 80 seeds; seed 55's halt at t=35765 lands at the settle instant). The property is kept; its excuse moves to per-node fault intervals, and it is blocked on the calm-window crash fault and those intervals. The coverage requirement stays.
- Wildcard W3: the ensemble excuse ("until that member answers or is retired") would cover a permanent wedge after a scale-in; it should narrow to production's `max(3·ttl, 20 s)` once the model honours retirement.

## Open questions

- (partial: `docs/testing.md:3247-3250` is a measurement of a ten-node lab fleet, not a promise, and `docs/guarantees.md:163` promises service "once the lease has run out" without a bound, so K is a harness calibration) Which K should the check use? It decides whether the plant `peer.expires_ms + ttl` (an extra 3 to 10 s at sim TTLs) is told apart from normal takeovers. First land the monitor recording `served − max(expiry, first request)` per takeover over 300 core seeds, then set K above the observed tail of unexcused takeovers and below one TTL.

### Investigation Log

#### Which K does the design intend, and is the ~11 s tail a promise or a measurement?

- Examined: `docs/testing.md:3236-3250` (a list of measurements: "A lab fleet measured…", "Ten small nodes held real scale… every cell was available again on another node in ~11 s at the tail (with reserve headroom)"). Also `docs/guarantees.md:155-170, 396-407`, `docs/README.md` (no failover bound), and a core trace of swarm seed 1 (`/tmp/dst-research-probes/I4/s1.txt`; ttl 3000, store latency 1-120 ms).
- Found: the 11 s is a measurement with a 10 s TTL and production latency, in a section of measured numbers. No doc states a bound beyond "once the lease has run out". In seed 1 most cells of a fenced or crashed node were already served elsewhere before the crash line (n0 fenced at 26286 after a pause; c3 was served by n1 at epoch 3 at 26305). Takeover time cannot be read off a trace without the monitor's bookkeeping.
- Not found: a measured distribution in the sim.
- Conclusion: partial. K is a calibration choice. Measure it with the monitor in watched mode first.

#### Takeover is demand-driven: should the clock start at expiry or at the first request after it?

- Examined: every caller of `admit_or_queue_activation` and `begin_cold_route` (`crates/logic/lib.rs:2080-2105`, with callers at `:2134, 2180, 2219, 3493, 3508, 3925, 3931, 3996, 4836, 5231, 5296, 5381`); `wake_hint`/`wake_hint_authorized` (`:3951-3990`); and `dead_node_reconciliation.rs:1-40`, which only retires `node-cells/` markers and activates nothing.
- Found: a cold activation (and so a takeover) starts only from a client request, a capacity or handoff request, a queued activation, or a wake hint from the alarm collector. Nothing activates a dead owner's cells on its own.
- Conclusion: resolved. The clock starts at the first request or wake hint for the cell that reaches a live authoritative ingress after the owner's published expiry (on that ingress's clock).

#### In the fleet posture, is log recovery of a dead leader bounded by the 30 s recovery claim, or can it take minutes?

- Examined: `crates/celld/node_log.rs:4860-4895` (member fate grace `(ttl·3).max(20 000)`), `:319-326` (claim TTL 30 s, heartbeat 5 s), `:5120-5240` (windowed gather of 512 MiB), `docs/guarantees.md:337-356` (follower grace; "Recovery of a large dead node can take minutes"; retries every `CELLD_RECOVERY_RETRY_MS` = 1 s, up to 240), the core model `crates/sim/src/world/node_log/recovery.rs:1-45, 245-290` and `fold.rs:27-60`.
- Found: three different bounds apply. When every follower answers, recovery is a few bucket round trips (claim, seal, gather, upload, seal). When a follower is down, production declares it gone only `max(3·ttl, 20 s)` after its lease expired, and until then the takeover retries every 1 s. The core model has no such timer: it waits until the member answers (it restarts after 1 to 3 TTL) or is retired. "Minutes" applies only to logs of many 512 MiB windows, which the sim never builds. The 30 s claim TTL matters only when a recoverer itself dies.
- Conclusion: resolved. Judge takeovers with every follower reachable at ttl + K. Excuse those with a down follower (or bound them by the follower's return plus K). A dead recoverer adds 30 s, so excuse it too.
