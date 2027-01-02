# authority-on-current-wall — authority decisions hold against the node's current wall clock and published expiry

Agent P4 (focuses: time and determinism; model fidelity; wildcard). Owned area: clock-envelope.

## What led to it

- The claim (`docs/guarantees.md:406-407`, S44): "celld checks the published expiry on every routed request, so a request is safe even before the fence runs." The `node_authoritative` doc comment (`crates/logic/lib.rs:1001-1009`) says the same: "A peer treats the record as dead the instant `now_ms` reaches `expires_ms`, so a holder whose lease lapsed must answer `false` here… A suspended VM's timer fires late, but a request evaluated after resume still refuses."
- **The code checks only the monotonic clock** (`lib.rs:1011-1018`): `now_mono_ms - held.last_ok_mono_ms < ttl_ms`. A VM suspend stops the monotonic clock, so after resume this answers `true` however far the wall clock has passed `expires_ms`. The fence timer, by contrast, checks both clocks (`lib.rs:3151-3157`, with the comment "Checking only monotonic elapsed time lets a resumed node retain or renew a record that every peer already considers dead").
- **A stale wall latch.** The core's `now_ms` advances only on events that carry wall time (`event_now_ms`, `lib.rs:7268-7280`). `RequestAt` and `OutputAt` carry only monotonic time. `HeldNodeLease::vouches` and `LeaseStamp::vouches` use that latched `self.now_ms` for their wall arm (`lib.rs:581-587`, `output_gate.rs:336-338`). The doc comment on `LeaseStamp::vouches` (`lib.rs:362-367`) says the wall arm is there "so a VM suspend the monotonic clock does not count ages it too". After a resume, an output evaluated before the first wall-carrying event is judged on the pre-suspend wall time.
- **Traced (run): core DST swarm seed 1** (`/tmp/dst-research-probes/clock/s1.trace`; TTL 3000 ms):
  - At t=9630, n1#1 is VM-suspended for 7255 ms. Its published lease runs to `1800000011673`.
  - At t=16321, n0 claims c3 by takeover at epoch 2 (`CasOwner{op:85, takeover: true}`), and restores it at t=16485.
  - At t=16885, n1 resumes with wall `…16885`, 5.2 s past its published expiry. It answers `Complete{Ok(Local)}` 39 times (of 129 deferred requests it handles before t=17011), runs their handlers, and opens their outputs (`OutputAt` → `AwaitDurable` on epoch 1).
  - Only at t=17011 does a `SelfNodeLeaseRead` plus `TimerFired{NodeLeaseRenew}` fence it, and every held output fails `NodeFenced`.
  - Nothing unsafe left the node in this seed. The outputs needed proofs, and an `OwnerRead` at t=16885 had refreshed the latch. But every local route in [16885, 17011) was granted after the published expiry, against the claim.
- **(I1) Rate, run.** An offline monitor over swarm 0..299 judged 156 seeds without clock steps. It found:
  - 402 local routes past the published expiry, in 7 seeds;
  - 1 `FireAlarm` past it (seed 191, with a fresh wall latch, so the monotonic-only `node_authoritative` alone is at fault);
  - 1 leased release past `expires − ttl/3` (seed 286, latch 146 ms stale after a 1.5 s suspend).

  See "From I1".
- The contract check `local-route-unauthoritative` (`crates/sim/src/checks/contract.rs:183-186`) compares against `ledger.authoritative`, which *is* `node_authoritative()` (`crates/logic/ledger.rs:135`). It cannot see this.
- In production the window is wider. The monotonic renew timer fires up to ttl/3 after resume (3.3 s by default), so local routes on a dead lease can last that long. Seed 1 was short only because an ambiguous lease CAS readback happened to land at resume.

## The property

Every authority-dependent decision the core makes must hold against the node's wall clock as it is at that moment. The decisions are a local route grant (`Complete{Ok(Local)}`), a Worker route, `FireAlarm`, and a release on the lease (`Release{Ok(Lease)}`). For a route or fire: true node wall < the `expires_ms` of the lease generation the node holds. For a leased release: true node wall < `expires_ms − margin`.

## Where the check goes

- **Core DST, simulator monitor.** In `World::drive` (`crates/sim/src/world.rs:823-892`) or `checks/contract.rs`, at each such effect, compare `World::wall(node)` (`world.rs:686`) with the node's current lease record in the simulated bucket. A step's own error is excused by construction, because the comparison uses the node's own clock, as the claim does.
- Start it watched, as `route-after-published-expiry`.
- System DST: not reachable. Its pause keeps the monotonic clock running, and there is no VM suspend (see Simulator gaps).

## Planted bug (after the fix)

The fix would stamp wall time on `RequestAt`/`OutputAt`, or extrapolate the latch by monotonic elapsed time, and check `now_ms < expires_ms` in `node_authoritative`. The regression to plant afterwards: drop the wall arm from `HeldNodeLease::vouches` or from `node_authoritative`, the way it stands today. A suspend longer than the remaining lease then makes the monitor fire on the first post-resume request.

## Relation to existing checks

New. `local-route-unauthoritative`, `alarm-unauthoritative` and `output-unauthoritative` judge against the core's own `node_authoritative`, so they agree with the bug. The `leased-*` twins excuse every outcome under suspend. `superseded-read` and `answer-after-repair` judge only what clients saw, and only when a superseded write is actually revealed.

## Caveats

- `docs/guarantees.md:268-275` concedes that "a VM suspend the monotonic clock does not count" breaks lease vouching. The self-fencing paragraph (`:406-407`) does not concede it for routing, and the code comments say the opposite. Which document is authoritative is a question for the owner.
- In seed 1 the gate made the outcome safe. What this property finds is a broken claimed mechanism plus wasted, superseded handler work (writes into a superseded epoch prefix, which S35 tolerates). It is not a lost write.

## From I1 (open-question investigation)

**Probe (run): an offline monitor over core DST traces.** Script: `.amp/in/orb-backup/i1_wall.py`. Output: `/tmp/dst-research-probes/i1/wall300b.txt`.

- **Setup.** Swarm seeds 0..299. A seed was judged only with no clock steps and no slow monotonic clock: 156 seeds, 40 of them able to suspend.
- **The node's own wall** is world time plus the offset its `StartNodeLease` showed, which covers the fixed skew.
- **The published expiry** is, conservatively, the latest `expires_ms` the node sent in any `CasNodeLease`. That can only under-count violations.

| Decision | Total | Past the bound | Seeds |
|---|---|---|---|
| `Complete{Ok(Local)}` (bound: `expires_ms`) | 187 586 | **402** | 7: 1, 3, 11, 30, 101, 142, 191 |
| `FireAlarm` (bound: `expires_ms`) | 4 685 | **1** | 191 |
| `Release{Ok(Lease)}` (bound: `expires_ms − ttl/3`) | 82 420 | **1** | 286 |

Every hit is in a seed with suspends.

**Seed 286, traced.** TTL 3000, margin 1000.
1. n0's last renewal before the suspend applied at t=18473, with `expires_ms` …21441.
2. n0 is suspended from about t=18779 to t=20318. Its monotonic clock reads 1370237310 at t=18600 and 1370237489 at t=20318, so it advanced 179 ms in 1718 ms.
3. At t=20494, n0 makes `Release{request:771, Ok(Lease)}` while its wall is about …20475, past `expires − margin` = …20441.
4. Its latched `now_ms` was about 146 ms behind, below the margin line, so `HeldNodeLease::vouches` (`lib.rs:581-587`) passed on both arms.

No peer could take over before …21441, so nothing stale left the node.

**Seed 191, traced.**
1. n0's lease (`expires_ms` …4994) was last renewed at t=2735.
2. Its monotonic clock advanced 533 ms between t=2735 and t=7217.
3. At t=7217, with a **fresh** wall latch (`AlarmObserved now_ms` …7510), n0 issued `FireAlarm` and 88 local routes, 2.5 s past its expiry.

This shows that `node_authoritative` ignores even a fresh wall reading: it checks only `now_mono_ms − last_ok_mono_ms < ttl_ms` (`lib.rs:1011-1018`). n0 fenced at t=7316 on `TimerFired{NodeLeaseRenew}`.

**Production stamps wall time the same way the simulator does (by reading).** Every `TimerFired` carries `now_ms()` (`crates/celld/actor.rs:2739-2751`). `RequestAt`, `OutputAt` and `LoadSampled` carry only the monotonic clock (`event_now_ms`, `lib.rs:7268-7280`), and no event fires on resume. The latch therefore refreshes at the first timer of any kind (operation deadlines, alarm re-arms, the renew timer), or at an `OwnerRead`, `NodeLeaseRead`, `AlarmObserved` or `AlarmFinished`. With no traffic, the renew timer bounds it at about ttl/3 of monotonic time after resume. The renew timer then fences on wall expiry (`lib.rs:3151-3157`). A fresh latch fixes `vouches` but not `node_authoritative`.

**The docs disagree with each other, and the code matches neither fully.**
- `docs/guarantees.md:268-275` concedes that a VM suspend breaks lease vouching. That covers stale reads and lost fleet-proven writes.
- `docs/guarantees.md:406-407` claims "celld checks the published expiry on every routed request".
- The `node_authoritative` comment (`lib.rs:1001-1009`) claims "a request evaluated after resume still refuses", which the code does not do.
- `docs/testing.md:1586-1587` records swarm 4385: "a suspended owner woke … still authoritative on its monotonic clock".
- `docs/testing.md:1861` says "A VM suspend, which `CLOCK_MONOTONIC` does not count, does the same."

The authors know suspends defeat the monotonic check. Whether routing was meant to be covered is not stated anywhere.

**History.** `git log -L1001,1018:crates/logic/lib.rs` shows the monotonic check arrived with v0.2.0 (`3f22aed`, a squashed release). Before it, v0.0.2 (`1d3f5bd`) answered by variant only. `8f936e3` (#61, 2026-12-09) added the wall arm to `HeldNodeLease::vouches` but left `node_authoritative` alone. No commit message explains the choice.

## From evaluation (synthesis, 2026-12-28)

- Wildcard W5: this property's question and `clock-envelope-enforced`'s suspend excuse depend on one human decision; linked in the catalog-wide Open Questions. No field changed.

## Open questions

- Is the monotonic-only `node_authoritative` deliberate, so that the docs (`docs/guarantees.md:406-407`, the `lib.rs:1001-1009` comment) are what is wrong? Or should routing check `now_ms < expires_ms` as the fence timer does? (needs human input: the code, two docs and the testing notes disagree, and the squashed history gives no rationale; see the Investigation Log.) It decides whether the property lands as a bug report against the code, or as a docs fix plus the leased-release half only.

### Investigation Log

#### Q1: Is the monotonic-only `node_authoritative` deliberate?
- **Examined:**
  - `lib.rs:1001-1018, 581-587, 3140-3165, 7262-7316`;
  - `docs/guarantees.md:262-282, 400-407`;
  - `docs/testing.md:1580-1595, 1855-1870`;
  - `git log -L` and `-S`/`-G` on the two predicates.
- **Found:**
  - The authors know about suspends: the testing notes and the fence-timer comment say so.
  - `vouches` was given a wall arm in #61, and `node_authoritative` was not.
  - Seed 191 shows a fresh latch past expiry with routes still granted.
- **Not found:** any statement that routing is meant to rest on the monotonic deadline only; any commit rationale.
- **Conclusion:** (needs human input).

#### Q2: How often does a leased release land after a resume, before any wall-carrying event?
- **Examined:** the offline monitor above over swarm 0..299 (156 judgeable seeds), and the seed 286 trace.
- **Found:** 1 of 82 420 leased releases was past `expires − ttl/3` (seed 286, latch 146 ms stale, 34 ms past the line). Local routes past expiry: 402 in 7 seeds. `FireAlarm` past expiry: 1.
- **Not found:** a stale read caused by any of them. In these seeds the gate or the absence of a takeover kept them safe.
- **Conclusion:** resolved. Rare (about 1 per 300 seeds) but present. The leased-release half also fails today, watched.

#### Q3: Does production stamp a wall-carrying event soon enough after a real resume?
- **Examined:** `crates/celld/actor.rs:2725-2751` (timer firing) and `event_now_ms` (`lib.rs:7268-7280`).
- **Found:**
  - Production stamps wall time on every timer and on store reads, as the simulator does.
  - Nothing fires on resume.
  - With no traffic, the refresh is bounded by the renew timer at about ttl/3 monotonic. Production's default TTL is 10 s, so about 3.3 s.
  - A fresh latch does not help `node_authoritative` (seed 191).
- **Not found:** a resume hook, or a periodic wall-stamped event other than timers.
- **Conclusion:** resolved, by reading. The simulator matches production here, so its hit rate is representative.
