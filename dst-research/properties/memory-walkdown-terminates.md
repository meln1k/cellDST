# memory-walkdown-terminates — a node latched over its memory ceiling either sheds back below the resume line or runs out of evictable cells, within a bound

Agent P3 (focus: resource boundaries). Owned area: memory-pressure-walkdown.

## What led to it

- **Claimed (V21, R:27-29, 452-456).** Memory pressure sheds cells. `pressure.rs:46-58` has two hysteresis latches. While latched, admission is closed (`docs/testing.md:2270-2290`).
- **Bug history: the walk-down wedge.** "A latched node holds the latch while shedding no more, so it refuses every new cell and never evicts an idle one" (`docs/testing.md:1902-1911`). Fixes so far:
  - the futility stop;
  - `ShedRecutAfterActivationLanded`: "memory-not-relieved watches from 1,452 to 38" in 100k seeds (`docs/testing.md:2270-2290`).

  "34 of 38 [remaining wedges] … never take the futility stop, and are not traced yet (swarm 2515)." Each wedge shows up as enforced `liveness` or `alarm-not-fired` only when the refused cells have nowhere else to go.
- **Coverage today (core DST, validated).**
  - `memory-not-relieved` hit 0 of 500 swarm seeds (the inventory's 0..500 summary).
  - Probes in 200 seeds (`failure-deps/cov200.txt`): `ShedStoppedFutile` 1 seed, `ShedRecutAfterActivationLanded` 5 seeds, `CapacityShedNoCandidate` 60 seeds.
  - So the latch is reached, but the walk-down's rare branches almost never are.
- **Model fidelity (`crates/sim/src/world/process.rs:78-99`).**
  - The sampled memory is `base + heap×heaps + cell×open + surge`. RSS equals in-use, cgroup fields are `None`, and memory leaves the instant a database closes.
  - Production samples RSS, allocator slack and the cgroup every 1 s (`memory.rs:22-140`), and trims retained C heap (`main.rs:4043`).
  - So in production an eviction's bytes leave late or partly. That is exactly the "cut sampled after an eviction's memory left but before its stop reached the core" race the docs name, with the timing inverted. The futility stop's "zero yield" reading is *more* likely in production.
- **The system DST does not run memory pressure at all** (inventory, "Shell parts not run").

## Check

- **Kind:** eventually. The home is the core DST, `world/judges.rs` `judge_memory`, on the 1 s load sample.
- **What is judged.** For a process whose core reports `shedding()`: within `MEMORY_RELIEF_MS` (10 s) after the fleet settles, either the latch clears, or the core holds **no evictable cell**. Otherwise the finding is `walkdown-wedged`, naming the latched sample, the cut, and the idle cells left.
- **Evictable, by the core's own rule (I3).** A cell is evictable when `State::eviction_refusal(id, cell)` is `None` (`crates/logic/lib.rs:6331-6349`), the predicate `shed_candidate` filters on (`:6530-6533`). That means:
  - **phase `Resident`;**
  - **not `is_active`** (`:1836-1843`): no active request, and no `Regular` or `Outbound` WebSocket. A hibernatable socket does not pin;
  - **its alarm is `None` or `Armed { covered: true }`.** An uncovered or firing alarm refuses with `AlarmUncovered`;
  - **not `kept_for_alarm`.** That is always false while shedding (`:6319-6324`), so "an armed alarm due soon" does **not** exempt a cell on a latched node.

  A request pinned on an output gate stays active (`activity_finished`, `:6830-6839`), so "pending gate output" is already inside `is_active`. Sticky eviction does not enter the predicate. The permit ceiling (`ConcurrencyLimit`) is dynamic, not a property of the cell. The sim should get this predicate from the core (a `pub` accessor over `eviction_refusal`) rather than re-deriving it.
- **How this sharpens `memory-not-relieved`.** That check (watched) fires on any 10 s latch, even one that holds legitimately because nothing is left to evict. This version excuses that case, so it can be enforced.
- **Excuses:**
  - a socket on the node (as today);
  - a memory surge still active;
  - every resident cell refused by `eviction_refusal` at every sample of the window. See the seed 2515 trace below: this excuse alone would pass the one wedge traced in today's binary, so it must be judged over the window, not at one sample.
- **Why this kind:** walk-down is a control loop. The guarantee is convergence after the inputs stop.

## Scenario

- The `memory` model in half the swarm seeds, with surges. Both exist today, but the wedge branches are thin.
- **Simulator gap: a lagged and partial memory release.** On close, a cell's bytes leave over 1 to 3 samples, or only to a fraction (allocator retention), with an optional `trim` that recovers the rest. It is drawn from its own stream, so seeds without it keep their hashes.
- Coverage: a latched node whose walk-down takes ≥ 2 cuts and then unlatches, in at least 10 of 200 `memory` seeds. Count near misses: latches that cleared after more than 5 s.

## Planted bug

The project's `Mutation`s live in the simulated shell, so use a shell-side bug. **`StaleMemorySample` is not a production failure mode** (I3, by reading). `celld::memory::sample` reads `/proc/self/statm` and the cgroup files afresh on every call. A failed read yields 0 RSS or `None` for the cgroup (`memory.rs:22-32, 41-64, 124-131`), and a failed `spawn_blocking` sample is skipped, not repeated (`main.rs:4044-4054`). Use a mode production has instead: **`RetainedOnClose`**, where a stopped cell's bytes stay in the sample. This is what SQLite's freed pages on the C allocator's free lists did before the trim (`main.rs:4036-4042`: "5,000 hibernated cells kept RSS at 1.6 GB with 1.5 GB of it free", GCE 2026-09-04). A cut then reads zero yield, and the futility stop holds the latch with idle cells left. Caveat: under real retention the futility stop is the designed response, so the mutation shows that the check catches a latch held with idle cells, not that the core is wrong. A core-side alternative, for evaluation only: revert the re-cut of `ShedRecutAfterActivationLanded`.

## Relation to existing checks

- **Extends `memory-not-relieved`** (watched, unpinned, 0 of 500). It adds the excuse that makes it enforceable, a planted bug, and a release model under which the remaining wedges are likely to show.
- It also covers part of what `liveness` and `alarm-not-fired` catch today only as downstream symptoms.

## Seed 2515, traced (I3, today's binary)

`$B --swarm --seed 2515` (validation on) still prints `WATCH t=45629 memory-not-relieved: n0#1 has shed for 24000 ms and still holds 603979776 bytes`; trace `/tmp/dst-research-probes/i3/s2515.trace`. Configuration: 3 nodes, 4 cells, memory total 800 MiB (base 256, heap 64, cell 128 MiB), `cells_per_heap` 2, request gap 2-30 ms, `background_alarms` 0.05, `paged` 1.0.

1. **Overshoot before the latch.** At the 19 629 ms sample n0 held 1 cell (448 MiB) with headroom. Between that sample and the next, it took over and restored c3, c0 and c1 and re-restored c2 (20 091-21 005 ms). The 20 629 sample read 576 MiB with 4 cells still filling; the 21 629 sample read **896 MiB with 4 residents, above the 800 MiB total**. Admission is closed by the latch (`has_capacity`: `occupied_below(max_resident) && !self.shedding`, `lib.rs:1826-1834`), and the latch is folded only at a sample (`load_sampled`, `:6621-6630`). Between samples only the resident ceiling (7) and the activation permits (2) bound admission, so the takeovers' memory went unweighed.
2. **No nomination for 13 s.** From 21 629 to 34 629 ms, none of 13 samples emitted an `EnsureDurable`. The latch's floor is `release_target(4)` = 3 (`pressure.rs:288-290`) against `occupied` 4, and no permit was in use. So `shed_toward_floor` found `shed_candidate() == None` at every sample (`lib.rs:6799-6826`). n0 served about 100 requests a second over its 4 cells (909 `RequestAt` in the window). Every request touched an alarm (1 534 `AlarmObserved`, 183 with `covered: false`). At each sample, each cell was either active or had an uncovered alarm.
3. **Evictions revoked.** The first nominations, c1 at 34 629 and 39 629 ms, were `revocable: true` (`lib.rs:6393`). Both were abandoned by an arriving request, `AbandonEvictionStop` at 34 655 and 39 663 ms, and c1 started again at 34 829 and 39 819 ms.
4. **Relief only when the load fell.** Evictions landed at 43 629, 44 629 and 45 629 ms, after the chaos had ended (`chaos_ms` 20 000, with the client load continuing).
5. **Probes.** A probe build (`eprintln!` in `State::probe`; trace hash `1e3ff88505e86472` unchanged) shows the run's 2 `ShedStoppedFutile` hits on **n1**, not n0. n0 took neither the futility stop nor `ShedRecutAfterActivationLanded`.

So the 2515 wedge is a different mechanism from the traced futility-stop one: **busy-cell starvation**. A walk-down that nominates only at the 1 s sample cannot find an idle moment on a node serving continuously, and revocable evictions yield to every arriving request. The property as first written ("or the core holds no evictable cell") would *excuse* it, because at every sample no cell is evictable. Whether a latch above the node's memory total may legitimately hold while every cell stays busy is a design question (below). The planted bug above does not exercise this mechanism.

## From evaluation (synthesis, 2026-12-28)

- Implementability C3: the excuse needs `eviction_refusal` per cell exposed through the ledger.

## Open questions

- Is a latch that holds above the memory total, because every resident cell stays busy and evictions are revocable, acceptable? Or should a latched node make its evictions non-revocable, or nominate between samples? This decides whether seed 2515 is a wedge the property must catch, which needs a window-based "evictable at some point" excuse, or legitimate load the property must excuse. `(needs human input)`
- Does admitting several restores between two samples, so that the node overshoots its total before the latch engages (2515: 448 to 896 MiB in one sample interval), belong to this property or to an admission property? It matters because the walk-down cannot undo the overshoot while the cells stay busy. `(partial: the overshoot is traced in 2515; whether admission should weigh in-flight activations is not answered by the code or docs)`

### Investigation Log

#### Are the 34 untraced wedges (swarm 2515) the same mechanism as the traced one?

- Examined: `$B --swarm --seed 2515` with `--trace` and `--seeds 2515..2516 --coverage`, a probe build printing `ShedStoppedFutile`, `ShedRecutAfterActivationLanded` and `CapacityShedNoCandidate` with node and time (trace hash unchanged), and `crates/logic/lib.rs:6398-6421, 6522-6576, 6609-6683, 6799-6826`.
- Found: the seed-2515 wedge is busy-cell starvation with revocable evictions and a pre-latch admission overshoot (above). n0 never takes the futility stop. Only one of the 34 seeds was traced: the docs name only 2515.
- Conclusion: `(partial: 2515 is a different mechanism, traced; the other 33 are unnamed in the docs and were not traced)`. The property's excuse changed to "refused at every sample of the window", and a design question was added.

#### What is "evictable" by the core's own rule?

- Examined: `crates/logic/lib.rs:1836-1843` (`is_active`), `:6319-6349` (`kept_for_alarm`, `eviction_refusal`), `:6522-6576` (`shed_candidate_where`), `:6578-6606` (`evict_idle`), `:6799-6826` (`shed_toward_floor`), and `:6830-6839` (gate-pinned requests).
- Found: the rule written under Check above. Imminent alarms do not exempt while shedding. Gate-pinned requests count as active. `evict_idle` adds an idleness filter but does not run while latched.
- Conclusion: resolved. The excuse must call `eviction_refusal` through a core accessor.

#### Does production's sampler ever repeat a stale value?

- Examined: `crates/celld/memory.rs:1-140`, `crates/celld/main.rs:4027-4062` (the sampler task), and `crates/celld/actor.rs:2601-2650, 2879` (`sample_load`, the preserve-time `store_sample`).
- Found: no. Every sample reads `/proc` and the cgroup files afresh. Failures give 0 or `None`, or the sample is skipped. The only stored sample is the one a preserving actor keeps without folding, and the seed sample `start` takes before the first lease.
- Conclusion: resolved. `StaleMemorySample` is unrealistic and is replaced by `RetainedOnClose`, which `main.rs:4036-4042` documents as a real production mode.
