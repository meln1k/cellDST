# maintenance-phases-return

Gap agent G1 (coverage-balance F4 `hang` extra, G1 #490). Discovery-phase evidence.

## What led to it

`spawn_maintenance` (`crates/celld/node_log.rs:6100-6160`) runs its phases in series on each 30 s tick (`LOG_MAINTENANCE_TICK_MS`, `node_log.rs:3798`):

1. `maintain`
2. `sweep_dead_leaders`
3. `gc_bundles`
4. `gc_superseded_epochs`
5. `gc_compacted_l0`

Phases 1 to 3 run only in the fleet posture. Each phase is awaited under a 60 s `timeout` that only logs, "log maintenance phase has not returned; the ticker is blocked behind it (#490)", and then waits again. It never cancels. The comment names a production incident: on the 2026-08-28 fleet the loop "stopped mid-pass and never returned". So a single phase that never returns stops every later GC phase and every future pass on that node, silently, apart from a warn line.

The `hang` extra (`sim/fleet/options.rs:143-145, 173`; `sim/io/store.rs:283-305, 357-363, 412-434`) stalls a bucket request for production's client timeout of 15 s, or up to the 30 s retry budget, at 2‰. No check judges what a stall does to the maintenance loop. A run lasts `RUN_MS` 40 s plus `HEAL_MS` 60 s (`sim/fleet.rs:53-57`), about 3 ticks.

## Check

**Never**, as an SUT assertion in shipped code, plus a system DST monitor:

- a `hint!` on the watchdog branch at `node_log.rs:6150-6156`, which the sweep reports as a finding (**maintenance-blocked**);
- a liveness clause: in the healed phase, each live process that has run for at least 2 ticks starts a maintenance pass at least once per 2 ticks. This needs a `hint!` or counter at the pass start, read by `sim/fleet/props.rs` or the coverage module.

Excused: a paused process, or a process whose bucket or peers are partitioned at the moment of the check. A phase may legitimately wait for the bucket, but not past the 30 s retry budget plus its own timeouts.

## Scenario

- `hang`, `network` (black holes, slow pairs) and fleet posture, all of which exist.
- A hang longer than 60 s would be needed to trip the watchdog through the bucket alone. That is not produced, by design: hangs end at the client timeout.
- So the check catches a phase that awaits something without a timeout: a peer request into a black hole, a lock, or a channel that is never answered.
- Coverage: a maintenance phase that runs for more than 15 s and then returns (a near miss), at least 5 per 100 seeds with `hang` and `network`.

## Planted bug

`Mutation::MaintainPeerNoTimeout`: one peer call made by `maintain` (ensemble install or follower probe) loses its timeout, so a moonpool black hole on that pair blocks the phase forever. The call site has to be chosen by reading `maintain` (see Open questions).

## Relation to existing checks

New. No check, catalog property or row mentions #490 (coverage-balance G1, grep). `reopen-stuck` (core DST) is the only maintenance-liveness check, and it judges a model.

## From G2 (gap fill for coverage-balance G1; reconstructed from `/tmp/dstr/gap-G2.md` at synthesis)

G2 proposed the same guarantee independently. Its file was overwritten by G1's, so this section restores G2's evidence from its gap output.

- **Watchdog site.** `crates/celld/node_log.rs:6143-6159`; the `Err(_)` branch at `:6152` is where a `hint!`/`Fact` under `celld_internal_tests` would raise the finding. The loop itself is at `:6112-6142` and runs in every posture.
- **Check.** Eventually, two homes: a system DST finding from that `hint!`, and a fleet monitor over per-node phase start and end times. A phase open for more than 60 s is a hit. Excused while the node is paused, or partitioned from the bucket for the whole overlap.
- **Scenario.** About 3 ticks per run. It needs the `hang` extra and the network extra's black holes; neither stalls past 60 s unless some call lacks a timeout. Gap: no unbounded stall of one bucket or peer call. Coverage: maintenance passes started, at least 2 per node per seed.
- **Planted bugs.** Epoch GC awaits a store call with its `timeout` removed while the `hang` fault holds it; or `maintain` awaits a peer append with no deadline across a black-holed route. Every later phase then stops, and no existing system DST check notices.
- **Why it matters.** #490 (2026-08-28): "this loop's heartbeat stopped mid-pass and never returned". Degraded logs never reopen, dead leaders are never recovered, and GC stops.

## Synthesis (merge of G1 and G2)

- Kind conflict: G1's evidence file above says **Never** (an SUT assertion), while both agents' catalog entries say **Eventually**. Resolved as **Eventually**: the guarantee is that each phase ends within its 60 s watchdog and that passes keep starting, which is a bound; the watchdog `hint!` is the cheap form of the same check.
- The catalog entry combines G1's pass-gap clause and near-miss coverage with G2's per-phase timing monitor and its two planted bugs. Both coverage requirements are kept.
- The two agents' first open questions are the same question and are merged.

## Open questions

- Which awaits inside `maintain`, `sweep_dead_leaders` and the three GC phases have no timeout of their own? This names the planted bug's call site and says whether the system DST's network faults can trip the check without a plant.
- Is #490's root cause known? If it is, the planted bug should reproduce that path.
- Do moonpool's black holes leave any peer call pending past 60 s, or does every peer client carry a deadline? (G2.) If every call has a deadline, the check can fire only on a planted bug or a hang longer than the watchdog.
