# wake-delete-retired-only — a node deletes a wake entry only after its cell's retirement record retires it

Agent P3 (focuses: resource boundaries, lifecycle). Owned area: wake-cleanup-and-alarm-coverage.

## What led to it

- **The claim (S52, G:445-451, `wake.rs:5-8, 131`).** "Cleanup deletes only older identities or a proven-consumed one. A retirement needs a proof, a current owner and a confirmed replacement."
- **The two delete paths in the real shell:**
  1. **Eager:** `WakeFlusher::maintain` (`crates/celld/wake.rs:407-479`). It runs proof, then an owner read, then `publish_retirement`, then deletes `take_retired` plus the one `previous` id.
  2. **Collector:** `Collector::pass` (`wake.rs:566-640`). It reads `wake/retired/<cell>.json` and deletes each listed entry that `record.retires(entry.id)`.
- **Retirement rule:** `Retirement::retires` (`crates/logic/wake.rs:101-103`): `candidate < id || (candidate == id && at_ms.is_none())`. An off-by-one here, or in `take_retired`, deletes the live entry of an armed alarm. A dormant cell then never wakes for that alarm.
- **Run evidence (system DST, `alarms`, seeds 1..7, `/tmp/dst-research-probes/p3/alarms-trace-s*.txt`):** the eager path deletes 20 to 125 wake entries per seed, so the check has material today. The collector path deletes nothing in the sim until its listing works (see `wake-obsolete-entries-collected`).

## Check

- **Kind:** always. It runs as a simulator monitor in the system DST, `crates/celld/sim/fleet/props.rs`, over the bucket history with bodies.
- For every mutation `delete wake/entries/<minute>/<cell>/<id>`, take the version of `wake/retired/<cell>.json` that was current when the delete applied. The delete must satisfy `Retirement{id: record.id, at_ms: record.at_ms}.retires(id)`. Otherwise it is `wake-delete-unretired`.
- **Why this kind:** a delete is destructive and immediate, and the protocol orders the retirement publish strictly before any delete (`maintain`), or reads the record before deciding (`Collector`). So the condition must hold at each delete instant.
- **Excuses:** none. A record replaced by a *lower* id would itself be a bug: `publish_retirement` is a CAS that only raises.

## Scenario

- **Workload and faults:** the `alarms` extra (arms 0.5 to 8 s ahead, about 20% of writes), crashes and restarts, and epoch moves. All of these exist today.
- **Collector path:** it needs the paginated `SimStore` from `wake-obsolete-entries-collected`.
- **Wider reach:** to make an unretired delete matter, an armed alarm on a cell that goes dormant. The `alarms` extra produces some. Pair it with the eviction rebalancing the system DST lacks (`Rebalance` is not run) to raise the count.

## Planted bug

In `maintain`, compute `obsolete` from `take_retired(cell, …)` with an inclusive bound. Equivalently, treat `candidate <= id` as retired regardless of `at_ms`. The current entry of an armed alarm is then deleted right after its own retirement record. With the cell later dormant, the alarm is never discovered. Today that shows only as `alarm-lost` (watched, 30 s slack), and only if the final read happens to show it.

## Relation to existing checks

- **New in the system DST.** Inventory: P2 `alarm-lost`, `alarm-unarmed`, `alarm-refired` judge client-visible consequences, not deletes.
- In the core DST, `alarm-undiscoverable` (watched; `RetireUnproven`, `CollectUnretired`) judges the re-implemented collector and the retirement model, not `wake.rs`.

## Open questions

None remain; see the investigation log.

### Investigation Log

#### Does any shipped path delete a wake entry without a retirement record, for example wake-format migration or dead-node GC?

- Examined: every `.delete(`, `delete_many` and `delete_stream` call in `crates/celld` outside `sim/`. The keys of each: `bucket.rs:1629, 1761` (storage probe objects under `probe/`); `dead_node_gc.rs:337` (markers from `node-cells/`, `:306`) and `:406` (`nodes/<node>.json`); `telemetry.rs:995` (telemetry prefixes); `node_log.rs:4354, 6071` and `node_log/bundles.rs:268` (log objects); `kv_blob.rs:119`; `ltx_repl.rs:3477` (streams); `cell_runtime.rs:248` (facets). Also `wake_format.rs` (every bucket call) and `rg 'wake/'` across the crate.
- Found: only `wake.rs:469` (`maintain`) and `wake.rs:620` (`Collector::pass`) delete under `wake/entries/`. `wake_format` only reads and puts `wake/format.json`, and checks with `objects_page(prefix, None, 1)` that the legacy prefixes are empty (`wake_format.rs:173-193`). Dead-node GC never touches `wake/`.
- Conclusion: resolved. No excuse is needed. Any third delete path added later would be judged by the check.

#### Can an old owner's eager delete land after a new owner republished the same id during a move?

- Examined: `crates/celld/wake.rs:407-479` (`maintain`: proof, then `read_owner` requiring `owner.epoch == source.id.epoch && owner.node == node`, then `publish_retirement` by CAS, then deletes), `crates/logic/wake.rs:95-103` (`PublicationId { epoch, sequence }`, `retires`), and `logic/wake.rs:236-238` (`entry_key` includes the id).
- Found: an entry's key carries its `PublicationId`, whose `epoch` is the writer's cell epoch. A new owner publishes only at its own, higher epoch, so it can never republish an id the old owner deletes. The old owner deletes only ids from its own `take_retired` cache or the record's `previous`, and only after a retirement CAS that covers them. A late delete by the old owner therefore removes an entry that the current record already retires. The new owner may publish its retirement only with a strictly higher id (`publish_retirement` raises by CAS).
- Not found: a run with two owners interleaved this way. The system DST's eager deletes in seeds 1..7 include post-move deletes of the prior epoch's ids, such as seed 3 n1 deleting `1-6` at epoch 3, and those satisfied the rule by trace.
- Conclusion: resolved. The interleaving cannot produce an unretired delete, so the check needs no excuse for it. One subtlety for the implementation: judge each delete against the record version current **when the delete applied**, not when it was issued. A record that rose in between only makes the delete more clearly retired.
