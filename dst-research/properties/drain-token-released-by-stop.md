# drain-token-released-by-stop — a graceful stop leaves no live drain-token claim of its own behind

Agent P3 (focuses: lifecycle transitions, resource boundaries). Owned area: drain-shutdown-readiness.

## What led to it

- **Serialization (S60, R:494-496).** A fleet drain is serialized by the advisory `drain/token.json`, whose claim has a 120 s TTL (`crates/celld/drain_token.rs:21-25`).
- **The cost of a stuck token** (`crates/celld/shutdown_drain.rs:52-60`). "A deadline-cut donor leaves the replacement behind the 120-second token TTL and turns serialization into artificial rollout recovery." `ShutdownDrain::new` therefore reserves `min(total/10, 1 s)` of the budget for the release CAS.
- **Release semantics** (`drain_token.rs:241-262`). An ambiguous release is "bounded by the TTL". A clean release, or one superseded by another claim, needs nothing further.
- **No check judges it.** The system DST's `drain-token-overlap` (watched) judges only overlap of claims. The core DST models the release (`world/shutdown.rs:211`, "Release the drain token whether or not the drain completed") and judges only `donors-overlap`.

### Probe: system DST, `drain` extra, fleet posture, seeds 0..6, traced

Traces are in `/tmp/dst-research-probes/p3/drain-s*.txt`.

- **Seeds 2 and 3:** every claim (149 or 66 bytes) is followed by its release (137 or 54 bytes) before the exit.
- **Seed 5:**
  1. n1 was SIGTERMed at about 32 s, when clients start getting `draining`.
  2. It claimed the token at 35 627 ms.
  3. moonpool killed it at **40 000 ms** with cause `grace_period_expired`.
  4. No release followed, and the token stayed claimed for its TTL.
  5. No finding was printed: `judge_stop` never ran, because the process was killed inside `drain_and_seal`.
- **The cause is the simulator, not celld.**
  - The kill time equals `RUN_MS`, the chaos end. moonpool's `cut_pending_graces` force-kills "every process whose graceful reboot still waits out its grace period" at the chaos end (`moonpool-sim/src/runner/orchestrator.rs:946-967`, rev `40f0266`).
  - The sim's comment says the opposite: "only a drain that overruns that deadline is cut off" (`crates/celld/sim/fleet/faults.rs:157-161`). The process deadline was 40 s from the SIGTERM (`DEFAULT_SHUTDOWN_TOTAL_MS`, `env_vars.rs:12`), so celld had not overrun.
- **Simulator gap.** Stops are drawn at 4 to 34 s (`faults.rs:144-145`), and a drain may legitimately take up to 40 s. Every stop drawn late enough is cut at 40 s, unjudged, and its residue (token, records) is invisible to every drain check.

### Probe: how often (I3, system DST, fleet posture, `drain` extra, seeds 0..19, each traced)

The script is `.amp/in/orb-backup/i3-drain-cut.sh`. Its output is in `/tmp/dst-research-probes/i3/drain-*.full`, with the tally in `drain-tally.txt`.

- 26 stops landed (19 more draws found the node down: "nothing to stop").
  - 16 ended in `exited on SIGTERM: stopped gracefully` and were judged.
  - 2 ended `halted` (self-fence, seed 0).
  - **5 (19%, in 4 of 20 seeds: 5, 7, 15, 19)** were force-killed at exactly 40 000 ms with `grace_period_expired`, the chaos end.
  - The remaining 3 ended `exited on SIGTERM: stopped before it recovered` (seeds 4, 13 and 15): the stop reached a process still recovering its predecessor, so it never drained.
- **Every one of the 4 cut seeds left the token claimed.** The last `drain/token.json` write is a claim with no release after it: seed 5 n1 at 35 627 ms, seed 7 n1 at 33 231 ms (n0 waited behind it), seed 15 n0 at 17 630 ms, seed 19 n0 at 23 230 ms.
- In seeds 15 and 19 the donor had held the token for 22 s and 17 s when it was cut. These are exactly the long drains that could reach celld's own handoff deadline (40 s plus grace), which the planted bug needs. moonpool cuts them first.
- **Intent.** moonpool's cut is deliberate upstream. It was added in `938edf5e` (2026-11-16, "pre-release fixes for … graceful reboots"), is documented in the book (`book/src/part2-foundations/09-process.md:106`, `appendix/04-fault-reference.md:106`), and is modelled on FoundationDB, which "has no grace period at all". celld's harness was written later, on 2026-12-18 (`a786d81`), against that same rev. Yet its comment says "only a drain that overruns that deadline is cut off" (`faults.rs:157-161`). So the harness did not intend a crash during the drain. Its comment describes a behaviour moonpool never had at this rev.

## Check

- **Kind:** always. It runs as a simulator monitor in the system DST, at each stopping process's end.
- **What is judged.** Read `drain/token.json` once the process is gone, at `judge_stop` time. For a process that ends while a moonpool kill is pending, judge it from the kill event in `Kills::since` (`sim/fleet/audit.rs`). If the token names this node (`node` field) and its `expires_ms` lies beyond the end time by world time, it is `drain-token-left`.
- **When the finding applies.** Only when the stop either exited by itself, or was killed by its own grace (`grace_period_expired` *after* its own deadline). A kill by other attrition (`crash`, `crash_and_wipe`) is excused, because the TTL is the designed bound there.
- **Excuses:**
  - the release CAS met a bucket fault (partition of the node, `unavailable`, `lost_response`). The harness can see these in its fault notes, and in the store's per-request fate if recorded;
  - a superseding claim by another node.
- **Companion coverage check.** A stop cut at the chaos end before its own deadline is a harness artifact and must be counted, not judged. Count `stop-cut-by-chaos-end` per sweep. It is about 1 stop in 5 today (5 of 26 in 20 seeds). The fix should bring it to 0. Drawing stops at most `RUN_MS − total_ms − margin` would leave no room in a 40 s run with a 40 s deadline. The usable fixes are a longer chaos window for `drain` runs (or `chaos_until_run_ends()` with the workload waiting for pending stops), or judging a cut stop from the kill event as a crash and saying so in the comment.
- **Why this kind:** the release runs before the exit by construction (`drain_and_seal` → `release_token`), so after the exit the condition is immediate and has no deadline.

## Scenario

The `drain` extra, with bucket partitions and buggify bucket faults near the end of a drain. Both exist. The fix to the chaos-end cut is needed first. Otherwise exactly the late stops that would exercise the deadline-cut path are killed by moonpool, not by celld's deadline.

Coverage: a donor that reaches its handoff deadline with the token held (deadline-cut, not handed off), in at least 3 of 100 drain seeds.

## Planted bug

Set `reserve_ms` to 0 in `ShutdownDrain::new`. That is the behaviour the comment says was fixed. A deadline-cut donor then runs out of budget before the release CAS and exits holding the token. A second option: return early from `release_token` when the drain did not complete.

## Relation to existing checks

- **New.** Inventory: P2 `drain-token-overlap`, `drain-stalled`, `stop-unsealed` (all watched); P1 `donors-overlap` (watched), `ready-stuck` (watched).
- None of these judges what the token looks like after a stop.

## Caveats

- `drain_and_seal` is harness code that mirrors `main`'s loop (`sim/fleet/shutdown.rs:61-140`). A bug in `main`'s ordering, for example releasing after the seal instead of before it, is invisible here. `release_token` and `ShutdownDrain` are shipped.

## From evaluation (synthesis, 2026-12-28)

- Implementability C1/C2: the excuses need fault intervals and a failed-request log.

## Open questions

None remain; see the investigation log.

### Investigation Log

#### Is moonpool's chaos-end cut of pending graces meant as a "crash during drain" fault, or should the sim avoid it?

- Examined: moonpool at rev `40f0266`: `crates/moonpool-sim/src/runner/orchestrator.rs:928-967` (`stop_fault_sources`, `cut_pending_graces`) and `:1460-1480`, the book pages `part2-foundations/09-process.md:106` and `appendix/04-fault-reference.md:106`, and its git history (`938edf5e`, 2026-11-16). celld: `crates/celld/sim/fleet/faults.rs:137-186`, `sweep.rs:54`, and `git log -S` for the harness comment (`a786d81`, 2026-12-18).
- Found: moonpool cuts every pending grace at the chaos end on purpose and documents it. celld's harness was written a month later against that rev, but its comment claims only an overrunning drain is cut. No celld code or doc treats a cut stop as an intended crash, and `judge_stop` simply never runs for it.
- Conclusion: resolved. The cut is a harness gap, not an intended fault for celld. The sim should keep the chaos open past the last stop's deadline, or judge cut stops from `Kills` as crashes and fix the comment. Until then, `drain-token-left` must excuse kills at the chaos end and count them as `stop-cut-by-chaos-end`.

#### How often are stops cut at the chaos end in a 100-seed `drain` sweep?

- Examined: system DST, `CELLD_SIM_POSTURE=fleet CELLD_SIM_EXTRAS=drain`, seeds 0..19, one traced run per seed. The limit was 20 seeds per system run, so this is 20 seeds, not 100.
- Found: 5 of 26 stops (19%) in 4 of 20 seeds were cut at 40 000 ms, and all 4 seeds kept the token claimed. 16 stops were judged.
- Not found: a 100-seed figure. At this rate it would be about 20 seeds and 25 stops.
- Conclusion: resolved, sized on 20 seeds. About one stop in five is lost to the cut, including the long drains this property most needs.
