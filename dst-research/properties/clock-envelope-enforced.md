# clock-envelope-enforced — leased releases are excused only when the clocks really left the envelope

Agent P4 (focuses: time, numbers and determinism; model fidelity). Owned area: clock-envelope.

## What led to it

- The claim (`docs/guarantees.md:247-275`, S21/S22): a read-only output or a fleet-proven write may reuse the cell's last ownership read while the node lease vouches. That is safe "while the peers' clocks agree with the owner's within the margin" (ttl/3). Only a clock ahead by more than the margin, or a VM suspend that the monotonic clock does not count, breaks it.
- The core DST does not judge that bound. `broken_unless_leased` (`crates/sim/src/checks.rs:202-215`) turns `stale-read`, `late-ack`, `lost-write` and `answer-after-repair` into watched `leased-*` hits for every release the core made on the lease whenever `Faults::clocks_can_disagree()` is true (`crates/sim/src/lib.rs:731-736`). That function is true for `max_skew_ms > 0`, `clock_steps > 0`, `suspend_probability > 0` or `slow_mono_clock`. It ignores whether the drawn values can cross the margin, and whether a pause, and therefore a suspend, can happen at all.
- **Probe (run, validated core binary, swarm seeds 0..199, config line only):**
  - 16 of 200 seeds (8 %) have true clocks. They are the only seeds where a leased release is judged strictly.
  - In 58 of 200 seeds (29 %) the excuse applies, yet the envelope holds by construction. These seeds have no clock steps, and either `suspend_probability` is 0 or `pauses` is 0, so no suspend can happen. The fixed skew is at most ±300 ms per machine, so the relative skew is at most 600 ms. The smallest margin is 2000/3 = 667 ms (TTL 2 s); the other TTLs give 1000, 1667 and 3333 ms.
  - The remaining 126 seeds have steps or real suspends. In some of them the accumulated relative offset stays below the margin, and the excuse is unneeded there too.
  - Script and outputs: `/tmp/dst-research-probes/clock/cfg0-200.txt`, `cfg2.txt`.
- The system DST is weaker still. `judge.rs:152-154` watches every `stale-read` finding as soon as *any* wall-clock step happened in the run, on any node. Steps are one of the three fleet fault kinds, drawn every 2 to 6 s for 40 s (`sim/fleet/faults.rs:104-134, 215-246`). By reading, a seed with no step is therefore rare (about (2/3)^10 ≈ 2 %). In practice the system DST's `stale-read` is watched on almost every seed. **(I1)** The system DST's monotonic clock does not drift: celld reads moonpool's `now()`, `ClockDrift` moves only `timer()`, and `Chaos::Clocks` is not enabled (`crates/celld/asyncrt/provider_exec.rs:188-189`, `sim/fleet/sweep.rs:77-95`). The step timeline alone bounds the error.
- `docs/testing.md:1196-1199` reports that 27 of 10 000 swarm seeds per mode hit `leased-stale-read`. Nobody has said how many of them were inside the envelope.

## The property

A release that the core made on the node lease (`Reveal::leased`) and that reveals superseded state (`stale-read`, `late-ack`, `lost-write` or `answer-after-repair`) is excused only in two cases:

- (a) during the vouching read's lifetime, from its issue to the release, some peer's wall clock ran ahead of the holder's by at least the margin, or the holder was VM-suspended, or it runs a slow monotonic clock;
- (b) the documented S23 shape holds: the release rests on a read made after a renewal that landed inside the prior lease's margin (`Probe::LeaseRenewedInsideMargin`, `lib.rs:2515`), and the read is still within ttl/2 of that renewal.

Every other such release is the enforced kind.

## Where the check goes

- **Core DST.** Put it in `Checker::broken_unless_leased` (`checks.rs:202`). It needs, per machine, the offset timeline (`world.rs:581-583` fixed skew; `world/faults.rs:241-247` steps) and the suspend intervals (`faults.rs:256-289`). The world passes a `clock_excuse(holder, read_issued_t, release_t) -> bool` instead of the run-wide flag. The read's issue time is already known to the world as the `VerifyOwnership`/`OwnershipVerified` pair for that residency. For (b), the world sees every lease CAS apply time at the bucket and the prior record's `expires_ms`.
- **(I1) Corrected excuse windows.**
  - For (a), compare the taker's offset over [the issue of the holder's `CasNodeLease` whose record the taker's lease read returned, the release] with the holder's minimum offset over the same span. Not only over the vouching read's lifetime.
  - For a suspend, excuse releases whose vouching read was issued before the completion of the holder's first lease renewal issued after the resume. Neither "straddles the suspend" nor "ttl/2 after it".

  The `clock_excuse` signature therefore takes the release's read issue time and the lease-generation anchor, not only `read_issued_t`. See "From I1".
- **System DST.** Replace `stepped` in `judge.rs:152-154` with a per-answer test. The fault notes need moonpool time for each step (today they hold only the text, `faults.rs:130`). The judge keeps each machine's offset over time and excuses a stale read only if, during [op start, op end], the offset difference between the answering node and the node whose claim superseded it was at least ttl/3 (3333 ms, `sim/fleet/node.rs:32`), or (b) holds.

## Failure scenario (what a planted bug looks like)

`ownership_margin_ms` returns ttl/6 instead of ttl/3 (`types.rs:343-364`), or `LeaseStamp::vouches` uses `max_age` = ttl instead of ttl/2. In a skew-only seed with TTL 2 s and two machines skewed +300 and −250 ms, the 550 ms relative skew is below the true 667 ms margin but above the planted 333 ms. A peer then judges the holder's lease expired and claims, while the holder still vouches, and the holder serves a read from the old epoch. Today the run is excused (`max_skew_ms > 0`), and the hit lands as a watched `leased-stale-read`. With the check, it is a `stale-read` violation.

## Relation to existing checks

- **Extends** `stale-read`, `late-ack`, `lost-write` and `answer-after-repair` (core), and `stale-read` (system). It narrows the `leased-*` excuse (`broken_unless_leased`) and the system DST's `stepped` excuse.
- No new data is needed in the core beyond the clock timeline. The system DST needs step times.

## Caveats

- S23 is a self-declared known bug. Excuse (b) must be exactly as narrow as the docs' description, or the check fails on the known bug. If S23 also hits outside the (b) window, the property fails today; see the open questions. **(I1)** By reading, S23 cannot hit outside (b) for a taker ahead by less than the margin, because a peer judges a lease against its read's issue time (`lib.rs:4425-4440`, `remote_route.rs:164-166`). None of the 5 traced `leased-stale-read` hits in swarm 0..2000 lies inside the envelope.
- The margin argument (`crates/logic/lib.rs:1032-1050`) concerns a peer *ahead* of the holder. A peer behind cannot take over early, so only the signed difference (taker − holder) matters.
- In the system DST, `superseded` means another node's record version. The taker is identifiable from the bucket history (`props.rs`).

## From I1 (open-question investigation)

**Sweep (run).** Core swarm seeds 0..2000, validated binary, in 300-seed chunks (`/tmp/dst-research-probes/i1/lsr.txt`; the 0..500 baseline came from the brief). It found 5 `leased-stale-read` hits in 4 seeds, and no `leased-late-ack` or `leased-lost-write`. That is 4 per 2000 seeds, against the documented 27 per 10 000. Each hit was traced (`t675`, `t815`, `t1678`, `t1958`). The holder is the node that answered stale; the taker is the claimant of the superseding epoch. Offsets come from `StartNodeLease now_ms − t` and the trace's "wall clock steps by" lines.

| Seed | TTL / margin | Holder | Taker, claim | Taker − holder | Inside the envelope? |
|---|---|---|---|---|---|
| 675 (t=21674) | 3000 / 1000 | n1#2, offset 0 | n0, e8 takeover at t=21518; n0's machine stepped +2065 at t=5851 (it persists across restarts) | +2065 | No |
| 675 (t=34695) | 3000 / 1000 | n4#2, offset 0 | n0, e12 takeover at t=34224 | +2065 | No |
| 815 | 2000 / 667 | n1#1, −9 | n0, e2 takeover at t=4013; n0 +253 skew, stepped +1254 at t=2882 | +1516 | No |
| 1678 | 3000 / 1000 | n2#1, 0 | n4, e11 takeover at t=20842; stepped +2334 at t=11709 | +2334 | No |
| 1958 | 10000 / 3333 | n1#1, suspended 20 198 ms (t=11498 to 31696) | n4, e2 takeover at t=22804 | −2 (n4 +43, n1 +45), but the holder was suspended | No (suspend) |

Every traced hit lies outside the envelope, so each is legitimately excused under (a). None needed (b). **No traced seed shows the property failing today.** The other 23 or so documented seeds per 10 000 were not traced.

**Excuse (b) is the full S23 shape for a taker ahead by less than the margin (by reading).**

The mechanism:
- A peer judges a lease dead against the wall time it **issued** the read at: `issued_ms` is stamped into `Phase::ReadingNodeLease` (`crates/logic/lib.rs:4425-4440`) and compared in `lease_names_owner` (`remote_route.rs:164-166`, `lib.rs:4638`).
- The bucket is linearizable.

The argument:
1. Suppose a peer read the old record L. The read was served before the renewal R landed, so `t_issue ≤ t_land`.
2. The peer found L dead, so `peer_wall(t_issue) ≥ L.expires`.
3. With `peer − holder = d < margin`, that gives `holder_wall(t_land) ≥ L.expires − d > L.expires − margin`. R landed inside L's margin.
4. The holder detects that on completion through `prior.vouches(now_ms, now_mono_ms)` (`lib.rs:2513-2517`). The monotonic arm is exact absent a suspend or a slow clock. The holder then bumps `lease_continuity`, and only reads made after the bump can vouch (`LeaseStamp::vouches`, `lib.rs:368-373`).

So a renewal landing outside the margin cannot be overtaken by a taker ahead by less than the margin, and the docs' claim (`docs/guarantees.md:268-282`) is correct as narrowed.

**A refinement to excuse (a), by reading.** What decides a takeover is the taker's offset when it **issued** its lease read, against the holder's offset when it **anchored** the lease record that read returned (`expires = anchor_wall + ttl`). It is not the offsets during the vouching read's lifetime. A holder step before the anchor, undone later, would be missed by a window that opens at the read. So (a) should compare the maximum taker offset over [anchor of the read-returned lease record, release] with the minimum holder offset over the same span. The anchor is the issue time of that record's `CasNodeLease`.

**When a suspend excuses (by reading).**
- A suspend leaves the monotonic deficit in the lease the holder holds when it resumes.
- Every read stamped before the first renewal completed after resume can still vouch, up to ttl/2 of age (`max_age`). The wall arm of `LeaseStamp::vouches` uses the stale latch (`lib.rs:7268-7280`), so it does not count the gap either.
- That first renewal starts from `TimerFired{NodeLeaseRenew}`, which carries a fresh wall (`crates/celld/actor.rs:2739-2751`). Its completion compares against the prior record on the fresh latch, and bumps continuity if the suspend pushed it into the margin. If the lease had already expired on the wall clock, the fence timer fences (`lib.rs:3151-3157`).
- So the excuse should cover every leased release whose vouching read was issued before the completion of the holder's first lease renewal **issued after the resume**. That release can come up to about ttl/3 after the resume (the renew cadence), and the read can then vouch for up to ttl/2 more.
- "Only reads that straddle the suspend" is too narrow: reads issued after the resume and before that renewal are as exposed. A fixed "ttl/2 after the resume" is too short when the renewal lags.

Seed 1958 is the straddling case. Seed 286 (see `authority-on-current-wall`) shows a release 176 ms after a resume on a 146 ms-stale latch.

**The system DST's monotonic clock does not drift (by reading).** celld's `mono_ms` in the system DST is `providers.time().now()` (`crates/celld/asyncrt/provider_exec.rs:92-93, 188-189`). It applies moonpool's per-process `ClockModel` only when `Chaos::Clocks` is enabled, and `fleet/sweep.rs:77-95` never enables it. Moonpool's `ClockDrift` network fault drifts only `timer()`, world-wide, up to 50 to 150 ms ahead of `now()` and never behind (moonpool `40f0266` `sim/world.rs:470-497`, `network/config.rs:192-195`). `rg '\.timer\(\)' crates/celld crates/ltx` finds no use. The wall clock is world time plus the machine's step offset (`crates/celld/sim/moonpool/clock.rs:15-19, 61-66`). **So in the system DST the step timeline alone bounds clock error.** This also means a simulator gap: moonpool's `Chaos::Clocks` (5 % rate error, random boot epochs, `sim/clock.rs:54-63`) is available and unused.

## From evaluation (synthesis, 2026-12-28)

- dst-fit (run, swarm 0..299 configs): 275 of 300 seeds excuse leased releases; 91 of them (82 skew-only within the envelope, 9 with suspends but no pauses) can never leave the envelope. Narrowing `clocks_can_disagree` (`lib.rs:731-736`) is applied as the cheap first step.
- dst-fit F3: the system excuse is set at `judge.rs:154` and applied at `:176`.
- Implementability: the per-release excuse also needs the taker's identity and the lease read events.
- Wildcard W5: this property's suspend excuse and `authority-on-current-wall` encode opposite readings of a suspend; the catalog-wide Open Questions link them.

## Open questions

- How many of the documented 27/10 000 `leased-stale-read` seeds lie inside the envelope? (partial: 4 of 4 hit seeds in swarm 0..2000, 5 hits, all traced outside it; 3 by a taker step at least the margin, 1 by a 20 s suspend; seeds 2000..10000 not traced.) It decides whether the property fails today.
- Do excuse rules (a) (anchored window) and the renewal-keyed suspend window hold up as a live monitor? (partial: derived by reading and checked against 5 traced hits; no monitor was run, and the brief forbids code changes here.) It decides how many of the 126 step-or-suspend seeds per 200 the check can still judge without false failures.

### Investigation Log

#### Q1: How many of the 27/10 000 `leased-stale-read` seeds are inside the envelope?
- **Examined:** swarm 0..2000, with traces of 675, 815, 1678 and 1958: config lines, fault lines, `StartNodeLease` offsets and the superseding `CasOwner`.
- **Found:** 5 hits, all outside the envelope (step ≥ margin ×3, suspend ×1).
- **Not found:** an inside-envelope hit; an S23-shaped hit.
- **Conclusion:** (partial: 4 seeds traced; the remaining documented seeds lie in 2000..10000).

#### Q2: Is excuse (b) the full shape of S23?
- **Examined:**
  - `lib.rs:1032-1050`, `2488-2520` and `4425-4476`;
  - `remote_route.rs:164-166`;
  - `docs/guarantees.md:268-282`.
- **Found:** with issue-time evaluation and linearizable reads, a takeover by a peer ahead by less than the margin requires the renewal to land inside the margin. The holder's monotonic arm detects that and bumps continuity.
- **Not found:** a path where a renewal landing outside the margin is overtaken without a suspend, a slow monotonic clock or a holder step.
- **Conclusion:** resolved. (b) is complete, and the docs' envelope claim is not wrong. Excuse (a)'s window is corrected to open at the anchor of the lease record the taker read.

#### Q3: Should a suspend excuse only releases whose read straddles it, or every release up to ttl/2 after it?
- **Examined:**
  - `LeaseStamp::vouches` (`lib.rs:362-374`) and `HeldNodeLease::vouches` (`:581-587`);
  - `complete_node_lease_write` (`:2488-2520`);
  - the fence timer (`:3140-3160`);
  - production timer stamping (`actor.rs:2739-2751`);
  - seeds 286 and 1958.
- **Found:** neither proposal is right. The exposure lasts until the first post-resume renewal completes, plus the vouching read's remaining age (ttl/2).
- **Not found:** nothing missing.
- **Conclusion:** resolved by reading. Excuse releases whose vouching read was issued before the first post-resume renewal's completion.

#### Q4: Does the system DST's monotonic clock drift under moonpool network chaos?
- **Examined:**
  - `crates/celld/asyncrt/provider_exec.rs`;
  - `crates/celld/sim/fleet/sweep.rs:40-95`;
  - `crates/celld/sim/moonpool/clock.rs`;
  - moonpool `40f0266`: `providers/time.rs`, `sim/world.rs:470-497`, `sim/clock.rs`, `network/config.rs`, `runner/config.rs:225-245`.
- **Found:** celld reads `now()`, not `timer()`. `ClockDrift` touches only `timer()`. `Chaos::Clocks` is off.
- **Not found:** any celld read of `timer()`.
- **Conclusion:** resolved. No drift. The offset timeline bounds the error. `Chaos::Clocks` is an unused moonpool surface, a simulator gap.
