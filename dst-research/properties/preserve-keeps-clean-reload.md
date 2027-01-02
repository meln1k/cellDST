# preserve-keeps-clean-reload — a preserve on a healthy node ends in a clean reload, which its replacement uses

Agent P3 (focuses: lifecycle transitions, resource boundaries). Owned area: preserve-clean-reload.

## What led to it

- **The open shell bug** (`docs/testing.md:1913-1919`). "An eviction snapshot abandons every clean reload. `prune_stale_live` deletes stale live databases, then requires the local inventory to be exactly the resident set, but the inventory also lists eviction snapshots (`db.evicted`), which it keeps. Once a node has evicted a cell to a snapshot, its graceful exits write no clean-reload marker, and its replacement restores from the bucket." The docs list it among "Three shell bugs [that] fail no check".
- **The code.**
  - `ltx_repl.rs:4078-4113`: the inventory lists live files together with `db.evicted` and `db.hibernated`.
  - `prune_stale_live` (`:4140-4160`) forgets `.evicted` siblings.
  - The core DST models the bug as production behaves: `exit` drops the marker when `prune_except` leaves anything else (`crates/sim/src/world/shutdown.rs:184-215`).
- **The cost.** A preserve exists so that a restart reuses local databases instead of restoring every cell from the bucket. Losing it turns a fast restart into a full cold restore: bucket reads and latency proportional to the node's working set. On a node that ever evicted to a snapshot, which is any long-running node, that is every preserve.

### Probe (core DST, validated, swarm seeds 0..300)

Files: `/tmp/dst-research-probes/p3/preserve-stats-0-300.txt` and `preserve-exits.txt`.

- 108 seeds ran 183 preserves and resumed 157 databases.
- 46 of the 108 seeds resumed none, and 8 of those had evictions.
- Over the first 60 seeds with preserves, I paired each `BeginPreserve` with that node's next `exit … (clean reload: …)` line in `--trace`. **81 exits were clean and 18 were not.**
- These counts did not separate abandons caused by an eviction snapshot from those caused by a lost lease. I3's tagged probe later did (seeds 0..299): 29 snapshot, 3 lost lease and 2 deadline abandons in 178 preserve exits. See the investigation log.

## Check

- **Kind:** sometimes (coverage), with an always-if-reached refinement. The home is first the core DST (`world/shutdown.rs` exit), then the system DST once it runs a preserve (`preserve-resume-after-claim`).
- **Always-if-reached.** A preserve that drained, whose node was authoritative at the exit and had uploaded every prepared cell, writes its marker. That is a marker check at `exit`. The finding is `clean-reload-abandoned`, with the reason: a snapshot on disk, a pruned file it could not delete, a paged cell's discarded file (production only, see below), a lost lease, or the shutdown deadline. Only the lost lease and the deadline are excused.
- **Sometimes, at sweep level.** Among preserves whose node had an eviction snapshot on disk at prepare time, at least one in 20 seeds resumes at least one database. This is the coverage that keeps the always-check from passing vacuously.
- **Where, in the core DST.** `World::exit` already computes `prune_except`'s verdict. The check turns its `false` into a watched hit that names the leftover file.
- **Why this kind:** the guarantee is about a rare lifecycle path. Never reaching it is acceptable, but reaching it and losing the marker on a healthy node is a defect.

## Scenario

- **Core DST:** operator preserves (1 to 4 per seed in half the seeds), evictions and rebalances. All exist today. **It fails today by the model.** A probe that tags each abandon's cause (I3, swarm seeds 0..299, see the investigation log) found that 34 of 178 preserve exits wrote no marker. An eviction snapshot caused 29 of them, a lost lease 3, and the shutdown deadline 2. So the core DST already exercises the bug in about 1 preserve in 6, and the always-if-reached check would hit today.
- **System DST:** needs the preserve extra (gap), plus evictions. The system DST runs no `Evict` or `Rebalance` (`NEVER event: Evict EvictRequested Rebalance`), so it needs an eviction source too: idle eviction, or an operator evict.
- Coverage: a preserve on a node holding an eviction snapshot, in at least 5 of 100 seeds with preserves.

## Planted bug

The bug is real and open, so it is the regression to catch once fixed. After the fix, which keeps `.evicted` files that belong to cells the marker does not resume, re-introduce the abandon: make `prune_stale_live` count `.hibernated` files as unexpected.

## Relation to existing checks

- **New.** Inventory: P1 `resumed-superseded` (safety of a resume), `dormant-replica-open` (exempts a preserving process), `released-open`.
- None of these judges that a preserve keeps its marker.

## A second abandon path, by reading (I3)

- A **paged** resident cell also abandons the marker in production. `close_for_reload` (`crates/celld/ltx_repl.rs:4043-4057`) deletes a paged cell's file after its final proof ("the successor pages the complete position in again", `BreakReloadKeepsPaged`). `prepare_clean_reload` still puts that cell in `keep` (`crates/celld/runtime.rs:1103-1106`). `prune_stale_live` then finds `remaining` short of `keep` and fails its `ensure!` (`ltx_repl.rs:4158-4167`). `main` logs `clean_reload_abandoned` ("local reload preparation failed", `main.rs:5025-5029`). Paged restore is on by default (`CELLD_LTX_PAGED`, `ltx_repl.rs:683-685`).
- **The core DST does not model this path.** Its `World::exit` checks only `disk.evicted` (`crates/sim/src/world/replicator.rs:53-56`), and nothing in `world/shutdown.rs` distinguishes a paged replica. So once the snapshot half is fixed, the core DST would show clean reloads that production still loses on paged cells.
- The check's reason field should therefore name `paged` as its own cause, and the core DST's exit should model the discard before the always-check is enforced.
- Not run: no DST runs the real `prepare_clean_reload`.

## From evaluation (synthesis, 2026-12-28)

- dst-fit F1, re-derived (`/tmp/dstr/rederive-eval.md`, claim 4): the core DST check measures the simulator's deliberate copy of the bug (`replicator.rs:50-56`, faithful in the main case, with two small edge differences). Its home moves to a unit test of `prune_stale_live` and to the system DST once preserve runs; the core DST keeps the reachability counter.
- `fails today` now rests on the production path traced step by step in the re-derivation, with the core DST probe as a measure of the copy. Fixing the shell will not clear the core DST's hits.

## Open questions

- Is a paged resident cell meant to abandon the whole clean reload, or should `prepare_clean_reload` drop it from `keep` once `close_for_reload` discards its file? This matters because, if intended, the property's excuse list needs "a paged cell was resident". If not, it is a second instance of the bug, and the core DST must model it before the check can be enforced. `(partial: by reading, the comment at ltx_repl.rs:4049-4053 intends the successor to page the cell in again, which implies the marker should survive; not run, and no owner statement)`

### Investigation Log

#### Is losing the marker on any snapshot the intended conservative choice?

- Examined (P3, during discovery): `docs/testing.md:1913-1919`, `prune_stale_live` (`crates/celld/ltx_repl.rs:4078-4160`).
- Found: the docs list the dropped marker as an open shell bug that fails no check, not as intended behaviour.
- Not found: an owner statement on whether snapshots of cells another node now owns should still abandon the marker.
- Conclusion: `(partial: the docs list it as a shell bug that fails no check, not as intended)`.

#### Is losing the marker on any snapshot the intended conservative choice? (I3, 2026-12-28)

- Examined: `crates/celld/ltx_repl.rs:4078-4167` (`local_cells`, `prune_stale_live`, with their doc comments), `crates/celld/runtime.rs:1095-1138` (`prepare_clean_reload`), `crates/celld/main.rs:4976-5030`, and `docs/testing.md:1913-1919`. I used `git log -S` for the inventory check (added in v0.2.0, `3f22aed`), the `.evicted` listing (v0.4.1, `10cb130`) and the docs entry (`e33d064`, 2026-11-01).
- Found: the code contradicts its own doc comments. `local_cells` is documented as "Enumerate live-named databases. Cached `.evicted` files are separate", but it pushes `db.evicted` and `db.hibernated` entries too (`:4113-4120`). `prune_stale_live` is documented as deleting "stale live-named epochs after the runtime has identified and closed its exact resident set". Its final `ensure!` compares the whole listing, snapshots included, with `keep`. No comment anywhere calls the abandon a conservative choice.
- Safety does not need the abandon. A snapshot of a cell another node now owns is never resumed: reuse needs `resumes_local` (a non-takeover claim by this node at exactly `resume_epoch + 1`, `crates/logic/lib.rs:2259-2263`), and a stale snapshot is used only as a previous-epoch base under `previous_epoch_reusable` (`ltx_repl.rs:3708-3711`).
- Conclusion: resolved. It is a defect: the code contradicts its own documented intent, and `docs/testing.md` lists it as a shell bug. The property stands as written.

#### What share of the abandoned preserves come from snapshots and what share from a lost lease?

- Examined: a probe build of `celld-sim` (a copy of the tree under `/tmp/dst-research-probes/i3/src`, `CARGO_TARGET_DIR=/tmp/dst-research-target-i3`). It adds trace notes naming each abandon's cause in `World::exit` and `poll_shutdown` (`crates/sim/src/world/shutdown.rs:130-131, 172-176, 205-207`). Trace hashes are unchanged: seed 8 gives `44307213af910120` in both binaries. Run over swarm seeds 0..299 with `--trace` (script `.amp/in/orb-backup/i3-preserve.sh`, analysis `.amp/in/orb-backup/i3-pres-analyze.py`, output `/tmp/dst-research-probes/i3/pres-0-299.txt`).
- Found: 178 preserve exits were paired with their `BeginPreserve`. 144 were clean and 34 dropped the marker:
  - **29 eviction snapshot** (`prune_except` false). The leftover files include old epochs of the same cell, for example seed 84 `[("c1", 1), ("c1", 3)]`.
  - **3 lost lease** (`node_authoritative()` false at `Closing`): seeds 25, 227, 248.
  - **2 deadline** (exit at the shutdown deadline while still `Closing`): seeds 23, 268.
- Seed 8's n0#2 preserve is listed as a snapshot abandon, although its `BeginPreserve` answered requests with `NodeFenced`. The node was authoritative again by `Closing`.
- Conclusion: resolved. Snapshots cause 85% of abandons, so the core DST exercises the bug itself, not only the lease excuse. The check needs a third excuse, the shutdown deadline, next to the lost lease, because the deadline exit drops the marker by design (`main.rs:5019-5022`, "exceeded the shutdown deadline").

#### Is a paged resident cell meant to abandon the whole clean reload?

- Examined: `close_for_reload` (`crates/celld/ltx_repl.rs:4043-4057`, the comment at `:4049-4053`), `prepare_clean_reload` (`crates/celld/runtime.rs:1103-1106`), `prune_stale_live`'s `ensure!` (`ltx_repl.rs:4158-4167`), `main.rs:5025-5029`, and the core DST's `World::exit` (`crates/sim/src/world/replicator.rs:53-56`). See "paged" under the failure notes above.
- Found (by reading): `close_for_reload` deletes a paged cell's file after its final proof ("the successor pages the complete position in again"), yet `prepare_clean_reload` keeps the cell in `keep`, so `prune_stale_live` fails and `main` abandons the marker. The comment intends the successor to page the cell in again, which implies the marker should survive. The core DST does not model the discard.
- Not found: an owner statement, and any run of the path.
- Conclusion: `(partial: by reading, the comment at ltx_repl.rs:4049-4053 intends the successor to page the cell in again, which implies the marker should survive; not run, and no owner statement)`.
