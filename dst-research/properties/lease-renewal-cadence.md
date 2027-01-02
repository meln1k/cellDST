# lease-renewal-cadence — a held lease is renewed before it enters its last third

Agent P4 (owner: shell-concurrency-atomics, clock-envelope; focus: time, model fidelity).

## What led to it

- Every lease-vouching argument assumes it. `crates/logic/lib.rs:1032-1046`: "while every lease this node published has been renewed before entering its last third (the margin)… a peer… cannot have taken any cell". `docs/guarantees.md:396-400` says the lease is renewed after one third of its lifetime.
- When a renewal lands inside the margin, the core bumps `lease_continuity`, outputs must read again (`Probe::LeaseRenewedInsideMargin`, `lib.rs:2515`), and the S23 known bug becomes reachable (`docs/guarantees.md:277-282`). A late renewal is therefore not only a liveness cost. It is the precondition of a known stale-read shape.
- History:
  - `2481561` ("prevent cell deadline backlogs from starving node lease timers") moved lease timers to their own `DelayQueue` (`crates/celld/actor/production.rs:14-50`, `actor/effects.rs:217-236`).
  - By reading, two starvation paths remain. Lease *futures* are polled inside `Actor::run`'s own `FuturesUnordered` rather than spawned (`actor/effects.rs:214`), so a long core step delays the CAS and its completion. And `production.rs:9-12` selects unbiased, so a lease branch wins with probability 1/k.
  - `pump_release`'s comment (`lib.rs:6058-6061`) records the starvation-to-self-fence shape.
- The core DST cannot see any of this: steps cost no CPU, and its shell copies the timer slots (`world/shell.rs:17-29`). The system DST runs the real actor with moonpool's CPU model (`sim/fleet/sweep.rs:83`).
- Bucket history shows the cadence directly. In system seed 13 (`/tmp/dst-research-probes/clock/seed13-trace.txt`, lines 2433-2496), n2's renewals of generation `1e960ed8` land at t = 98, 135, 1122, 2118, 3131, 4106 and 5129 ms. That is about 1 s apart, because each one also carries a new log epoch. The base cadence is ttl/3 = 3.3 s.

## The property

For each lease generation g of node N, let version v_i of `nodes/N.json` carry `expires_ms` E_i, stamped by N's clock. While N's process runs unpaused and reaches the bucket, version v_{i+1} must land at a true time t at which N's own wall clock (world wall + N's offset) is < E_i − ttl/3. That means it lands before v_i enters its margin.

Excuses, each interval taken from the fault notes:
- N paused, partitioned or killed during [due, landed];
- a buggify bucket fault (`unavailable`, `lost-response`, `slow`, `hang`) on any renewal attempt or readback of N since v_i landed;
- N shutting down.

A gray-failure window is deliberately **not** an excuse (Investigation Log: by reading, gray cannot delay the lease path by more than a few ms).

## Where the check goes

- **System DST, simulator monitor** in `sim/fleet/props.rs`, next to `lease-expiry-regress` (`props.rs:343-354`), over `changes`. It needs fault intervals with times, and N's offset timeline (the step notes need moonpool time; see `clock-envelope-enforced`).
- Kind: always. Start it watched, as `renewal-late`.
- Coverage requirement: renewals judged with no excuse, at least 50 per seed.

## Planted bug

- **Primary (visible by reading):** `NodeLeaseSpec::renew_cadence_ms` (`crates/logic/types.rs:337-339`) returns `ttl_ms * 2 / 3 + 1` instead of `ttl_ms / 3`, keeping `ownership_margin_ms` at `ttl_ms / 3`. Every steady-state renewal then lands just inside the margin, so the check fires in every seed while the safety checks stay clean. It is blunt, but it is the only cadence plant that the excuses below cannot hide.
- **Not usable as first planned:** reverting `2481561`, or a `select_biased!` that puts effects before timers. By reading, moonpool's CPU model charges per *poll* (0.5 to 5 µs) and per byte sent or written (0.5 to 5 ns), times the gray CPU factor (10 to 1000) (moonpool `sim/cpu.rs:1-100`, `runner/gray_failure.rs:137-150`). `Actor::run` (`actor/production.rs:14-58`) drains every ready message, completion and timer in one poll, because moonpool's executor has no cooperative budget (only explicit `yield_now`, `executor/join.rs:134-162`). A backlog of cell deadlines ahead of the lease timer therefore costs no simulated time, and the lease timer fires at the same simulated instant either way. The plant becomes visible only if the harness charges CPU per core step (`moonpool_buggify::cpu_charge`, which celld never calls). That is a simulator gap.
- **Hidden by the excuses:** the 2026-09-03 regression, where `resume_node_lease_after_failure` always waits a full cadence (`crates/logic/lib.rs:2606-2628`). It shows only after a failed attempt, and a failed attempt already excuses the next version: the current code can also land inside the margin then, by design.

## Relation to existing checks

New. `zombie-process` (core, watched) bounds a node that neither holds nor halts within 2·TTL + 5 s. The `2481561` regression test exercises the production adapter, not a fleet. Nothing judges the margin.

## Caveats

- The monitor judges only owner renewals: the writer domain equals the lease's node, `expires_ms` changed, and it is non-zero. Recovery-claimant stamps keep the expiry, and dead-node GC writes `expires_ms 0`. Without that filter, 7 extra "late" versions appeared in fleet seeds 0-9, all of them claimant stamps or tombstones (probe in the Investigation Log).
- Probe (run, fleet posture, epoch GC 1, extras swarm, seeds 0-9 replayed with `CELLD_SIM_TRACE=1`): 870 owner renewals in total. 7 landed after the previous version's `E − ttl/3` on the world clock, by 87 to 2786 ms, after gaps of 6.7 to 9.4 s, and each was on a node that the seed paused or partitioned. The fault notes carry no times, so the excuse could not be matched to the interval. The core's own probe `LeaseRenewedInsideMargin` is reached in 40 of 100 fleet seeds and in 50 of 100 bucket seeds (`COVER` lines in `/tmp/dst-research-probes/sys/`).
- The CPU-backlog bug class (`2481561`) stays outside the system DST until the harness charges CPU per core step (see Planted bug).
- Renewals off the 3.3 s cycle, for log changes or nudges, only make the check easier to pass. The check is on the latest version, so extra renewals are harmless.

## From evaluation (synthesis, 2026-12-28)

- dst-fit F2: lowered to P3. The evidence is I4's run (fleet swarm seeds 0..9: 870 renewals, 7 inside the margin, all excused), which shows the check cannot fire unexcused today except on a constant plant. The constant plant moves to a unit test and a delay-path plant replaces it.
- Implementability C1/C2: the excuses need fault intervals and a log of failed store requests.
- Coverage-balance: this and `lease-expiry-regress-net-of-steps` judge the same lease mutations at `props.rs:343-354` and could be one monitor with two clauses.

## Open questions

None open; see the Investigation Log.

### Investigation Log

#### How does moonpool's CPU model charge a core step, and is the planted bug visible?

- Examined: moonpool at rev `40f02667` (`~/.cargo/git/checkouts/moonpool-61772e3696333ca3/40f0266/crates/moonpool-sim/src/sim/cpu.rs:1-100`, `runner/gray_failure.rs:110-200`, `executor/join.rs:130-170`). Also `crates/celld/sim/fleet/sweep.rs:77-95` (`Chaos::Cpu(Swarm)`, `GrayFailure::new(1)`), `crates/celld/actor/production.rs:14-58`, `actor/effects.rs:200-236`, and `rg cpu_charge crates/` (no hits).
- Found: the CPU model is on for half of the seeds (`swarm_for_seed`). It charges `poll_cost` (0.5 to 5 µs) per poll of a process's task and 0.5 to 5 ns per byte sent or written, times the gray CPU factor (10 to 1000). The actor's select loop handles every ready input inside one poll, since the executor has no cooperative budget. So a core step costs nothing beyond its poll, and a deadline backlog does not delay a lease timer in simulated time. Lease futures (`EffectJob::Lease`) run on the actor task too, but their bucket I/O goes to the in-process `SimStore`, whose latency is drawn per request (`sim/io/store.rs:25-50, 342-344`).
- Conclusion: resolved, by reading. The `2481561` revert is invisible in the system DST. The planted bug changed to a cadence plant, and per-step CPU charging is recorded as a simulator gap.

#### Should a gray-failure window excuse the check?

- Examined: the gray kinds above; the in-process bucket store (`sim/io/store.rs:1-60`; no network hop, so the gray network factor does not apply to bucket calls; it is not a disk, so the gray disk factor does not apply either). Probe: fleet swarm seeds 0-9 traced (`/tmp/dst-research-probes/I4/sys0-9.trace`, script `late.awk`).
- Found: gray CPU can add at most `5 µs × 1000 = 5 ms` per poll to the lease path, and gray disk and gray network do not reach the bucket CAS. In the probe, every late owner renewal (7 of 870) was on a node the seed also paused or partitioned. Whether gray was active in those seeds is not printed.
- Conclusion: resolved. Do not excuse gray windows: by reading they cannot make a renewal late, so any unexcused hit under gray is worth tracing. If gray ever becomes the only explanation of a hit, that is a finding about the CPU model, not noise.

#### Does an ambiguous renewal and its readback count as one renewal or two?

- Examined: `crates/logic/lib.rs:2597-2637` (`resume_node_lease_after_failure`), `:2690-2760` (readback: unchanged record → resume; own zombie → adopt), and `:3186-3208` (each attempt samples a fresh `expires_ms` and CAS-guards on the held etag).
- Found: attempts that do not land leave no version, and at most one attempt per held etag can land. The check reads landed versions only, so the unit is the landed version. An ambiguous attempt that landed late is the next version, and its readback adds no version. Retries after a failed attempt can legitimately land inside the margin (the `remaining / 4` rule targets the expiry, not the margin), so any failed attempt since v_i excuses v_{i+1}.
- Conclusion: resolved. Measure each landed owner version against the previous landed version's `expires_ms`. A bucket fault on any attempt or readback between them excuses it.
