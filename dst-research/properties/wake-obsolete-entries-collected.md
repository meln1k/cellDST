# wake-obsolete-entries-collected — a wake entry its cell's retirement record retires is deleted within a few cleanup passes

Agent P3 (focuses: resource boundaries, lifecycle transitions). Owned area: wake-cleanup-and-alarm-coverage.

## What led to it

`sut-analysis.md` W1 claimed, by reading, that the system DST's bucket refuses every paginated listing, so the real wake collector never runs. I checked this by reading and confirmed it by running the system DST.

### By reading

- The sim builds every node's bucket with `Bucket::with_stores` (`crates/celld/sim/io/store.rs:786-795`; it is the only use of `with_stores` under `sim/`). `with_stores` installs `paginated: Arc::new(UnpaginatedStore)` (`crates/celld/bucket.rs:560-579`). `UnpaginatedStore::list_paginated` always returns `NotSupported` (`bucket.rs:536-558`). Its doc comment says "no injected store reaches one", which is wrong for the wake collector.
- `wake::Collector::pass` starts with `bucket.objects_page(ENTRY_PREFIX, cursor, 128)` (`crates/celld/wake.rs:566-586`), and `objects_page` calls `self.paginated.list_paginated` (`bucket.rs:1166-1190`). So every pass returns `Err`.
- `run_cleanup` logs `wake cleanup page failed` and `continue`s (`wake.rs:188-205`). Everything after the pass in that loop therefore never runs in the sim: `try_hold_waker` from cleanup, `probe_entries`, `MaintainWake` and the `WakeHint{scope: Fleet}` refreshes (`wake.rs:206-240`).
- The sim's waker does run the shipped `wake::run_periodic` (`crates/celld/sim/fleet/node.rs:42-55`), so only the collector half is dead. The due scans (`run_due_scans`, `wake.rs:252-282`) use the unpaginated `bucket.list` and work.
- The design relies on the collector. `WakeCore`'s comment says "LIST remains the complete inventory after overflow, cancellation, lost responses, or restart" (`crates/logic/wake.rs:106-108`). `maintain`'s eager delete is "advisory … can be lost or cancelled" (`wake.rs:451-470`). It deletes only the bounded `take_retired` cache of this process plus the one `previous` record.

### By probe (system DST, `alarms` extra, seeds 1..8, one seed per run with `CELLD_SIM_TRACE=1`)

Traces are in `/tmp/dst-research-probes/p3/alarms-trace-s{1..7}.txt`. The script `.amp/in/orb-backup/p3-wake-live.sh` replays the bucket lines and lists the `wake/entries/…` keys alive at the end of the run.

| seed | entries alive at end | wake-entry deletes |
|---|---|---|
| 1 | 3 (c0 `2-2`, c1 `1-c`, c5 `1-7`) | 37 |
| 2 | 2 | 33 |
| 3 | 1 | 43 |
| 4 | 0 | 24 |
| 5 | 0 | 125 |
| 6 | 1 | 20 |
| 7 | 1 | 34 |

- **Every surviving entry is obsolete.** For each one, the cell's last `AlarmObserved` in the core history has `at_ms: None` with a strictly higher `PublicationId`. For example, seed 1's c5 entry `(1,7)` was put at 4997 ms, and the last observation is `(3,9)` with no alarm.
- **The retirement record retires it.** The cell's `wake/retired/do:c5.json` was rewritten at 49280 ms. By `Retirement::retires`, `candidate < self.id || (== && at_ms.is_none())` (`logic/wake.rs:101-103`), an entry `(1,7)` is retired by any record at `(3,8)` or later. I did not decode the record bodies: the trace prints only sizes. That (1,7) is retired is therefore inferred from the id order and the 72-byte records with no `at_ms`.
- **Nobody collects them.** About 50 s of run, 10 cleanup ticks at `WAKER_TICK_MS = 5 s`, follow the last retirement, and no delete of these keys appears.
- **They are a recurring load, not just storage.** In seed 1, n0, n1 and n2 send `WakeHintAt` for exactly c0, c1 and c5, every 5 s on each node, through the end of the run (104 `WakeHintAt` events). The due scan lists the obsolete entries because their minute has passed. The core answers `[]` each time, because the cells are not dormant here. In production, the same hint for a dormant cell makes the node read its SQLite (`wake.rs:240-241`).
- No check fired: there was no `WATCH` and no violation, so `alarm-lost` and the alarms suite stay clean. The `alarms` suite test's reach requirements (`ReconcileWakeEntry > 0`, ≥ 20 `FireAlarm`) do not see the collector.

## SUT and simulator code

- SUT: `crates/celld/wake.rs` `run_cleanup` (`:188-245`), `Collector::pass` (`:566-640`), `maintain` (`:407-479`), `publish_retirement`; `crates/logic/wake.rs` `Retirement::retires`, `WakeCore`.
- Harness: `crates/celld/bucket.rs` `UnpaginatedStore` and `with_stores`; `crates/celld/sim/io/store.rs` `SimStore` (`list` is complete and sorted, with no pagination, `:521-556`).
- Check home: `crates/celld/sim/fleet/props.rs` (bucket history with bodies, `mutations_with_bodies`), judged at the end of the run.

## Check

- **Kind:** eventually. It runs as a simulator monitor in the system DST, at the end of the healed phase.
- For each cell, take the last version of `wake/retired/<cell>.json` that landed at least `K × WAKER_TICK_MS` before the end of the run, with `K = ceil(N_max / PAGE_SIZE) + 2` and `N_max` the largest `wake/entries/` count in the run. That is 3 in today's sim (6 cells, fewer than 128 entries, `PAGE_SIZE` 128), so the earlier choice of 4 is safe there; it grows with the per-seed page size the paginated `SimStore` would draw. The bound is derived under Caveats. Every `wake/entries/<minute>/<cell>/<id>` alive at the end whose id that record retires is a finding, `wake-entry-uncollected`.
- **Excuses:**
  - an unhealed bucket partition of every node;
  - the `hang` extra while its stall is still in effect.
- **Why this kind:** the collector is a backstop with no deadline of its own, so the guarantee is "eventually gone", not "gone at once".

## Scenario

- **Today:** the property fails on 5 of 7 `alarms` seeds, because of the harness stub, not because of the SUT.
- **To make it meaningful:**
  - **Simulator gap: a paginated `SimStore` listing.** Implement `PaginatedListStore` over the `BTreeMap` with opaque page tokens, and give it a small page size (for example 2 to 4, drawn per seed) so that the cursor and its wrap are exercised. It must draw nothing from the run's stream while the `alarms` extra is off.
  - **`wake_format::ensure_ready`.** The boot migration check pages too. Today the sim's boot skips it, and it should run once listing works.
  - **Optionally, a fault that drops eager deletes.** For example, a buggify site on `wake/entries` deletes. Restarts already orphan more entries than lost deletes do (7 to 1 in seeds 1..7), so this is optional.
- Coverage: an obsolete entry exists for at least 2 cleanup ticks before a collector delete removes it, in at least 10 of 50 `alarms` seeds.
- **What produces the obsolete entries (I3, traced, seeds 1..7).** 7 of the 8 surviving entries were orphaned by an **epoch change**: the process that put the entry was crashed or killed before its own retirement record covered it. The next epoch's `maintain` deletes only its own process's `take_retired` cache plus the single `previous` id named in the prior retirement record (`crates/celld/wake.rs:452-472`), so it never names the orphan. One entry (seed 1, do:c5 `1-7`) was a **lost eager delete**. Its retirement landed at 6 775 ms; the delete it authorised never applied while n0 was partitioned (6 142 ms partition), and n0 was crashed at 11 226 ms. No entry came from cache overflow (`RECENT_PUBLICATIONS` = 32, `crates/logic/wake.rs:137`). Coverage should therefore count **an entry put by a process that ended before its retirement**, which crashes, kills and stops make common, plus eager deletes lost to a partition.

## Planted bug

The collector keeps a cursor past the end and never wraps. On a short last page it sets `self.cursor = page.next_token` even when that is `None`, then treats `None` as "done" for the process. Entries published behind the cursor are then never collected. A second option is a comparator flip in the collector's `record.retires(entry.id)` condition, so that only the exact id is collected.

## Relation to existing checks

- **New.** No system-DST check looks at wake garbage. The core DST re-implements the collector (`crates/sim/src/world/waker.rs`). Its `alarm-undiscoverable` (watched; `RetireUnproven`, `CollectUnretired`) judges the safety side of the model's collector, not the real one.
- Inventory names: P2 `alarm-lost` (watched) judges only the consequence for a live alarm.

## Caveats

- In production the waker tick is 60 s, not 5 s, so the bound scales.
- **A production bound (I3, by reading).** `Collector::pass` lists one page of at most 128 keys per tick (`wake.rs:572-577`), deletes what that page's cells' records retire (8 cells concurrently), and wraps to the start after the last page (`self.cursor = page.page_token`, `:640`). An obsolete entry is therefore collected within `ceil(N / 128) + 1` ticks, where N is the number of `wake/entries/` keys. Only an entry put behind the cursor waits a full extra lap, hence the `+ 1`. A page or record read that fails resets the cursor or skips that cell, and the next lap retries. With the 60 s production tick, 100k live entries take about 13 hours per lap. The sim has 6 cells and few entries, so 4 ticks is generous there. The property should state the bound as `ceil(N_max / PAGE_SIZE) + 2` ticks, with N_max the largest entry count during the run, not as a constant. No production bound is documented, which is the `(needs human input)` part.
- The resource cost depends on `due_scan` re-hinting obsolete entries every tick. That loop is the larger harm, and the bound could also be judged as "no cell is hinted for more than K ticks by an entry its record retires".

## Open questions

- What collection delay is acceptable in production, where one lap takes `ceil(N / 128)` ticks of 60 s? No document states a bound. The property's bound is derived from the collector's own pace (see Caveats), but whether a lap of hours meets the operators' expectations is for the owner to say. `(needs human input)`

### Investigation Log

#### Is `UnpaginatedStore` in `with_stores` deliberate for every sim user, or never revisited since the collector moved to `objects_page`?

- Examined: `crates/celld/bucket.rs:536-579` (`UnpaginatedStore`, `with_stores`, their doc comments). Every caller of `with_stores` (`rg 'with_stores\('` finds only `crates/celld/sim/io/store.rs:788`). Every caller of `objects_page` and `list_paginated` in `crates/celld`. `git log -S UnpaginatedStore` (introduced in v0.4.0, `a52f990`, 2026-08-28) and `git log -S 'objects_page(ENTRY_PREFIX'` (v0.5.0, `12d5b63`, 2026-09-14).
- Found: the stub's justification is "a paginated listing serves an operator command rather than a node decision, so no injected store reaches one". That was written before the collector moved to `objects_page`, two weeks later. Today four node-side paths page: `wake::Collector::pass` (`wake.rs:577`), `wake_format::ensure_ready` and its legacy-layout check (`wake_format.rs:58, 186`), and the telemetry retention sweep (`telemetry.rs:974`). `with_stores` has one caller, the system DST, which arrived on 2026-12-18 (`a786d81`).
- Conclusion: resolved. Not deliberate for the collector: the comment's premise went stale in v0.5.0. Because the sim is `with_stores`' only user, the fix can live in `with_stores` (accept a `PaginatedListStore`, or make `SimStore` implement it) without affecting any other test.

#### Do the obsolete entries come from lost eager deletes, from restarts, or from cache overflow?

- Examined: P3's traces `/tmp/dst-research-probes/p3/alarms-trace-s{1..7}.txt`. For each live entry, `.amp/in/orb-backup/i3-wake-origin.py` prints the cell's wake and owner history after the entry's put, plus the putting node's kills (output `/tmp/dst-research-probes/i3/wake-origin.txt`). Also `crates/celld/wake.rs:407-479` (`maintain`) and `crates/logic/wake.rs:105-160` (`WakeCore`, `RECENT_PUBLICATIONS`).
- Found: 7 of 8 are epoch-change orphans: seed 1 c1 and c0, seed 2 c0 and c2, seed 3 c5, seed 6 c2, seed 7 c5. In each, the putting process never published a retirement covering the entry before it was killed (`crash_and_wipe`, `crash` or `kill_keep_cache`), and the next epoch deleted only its own ids and the prior record's single `previous`. The eighth is a lost eager delete (seed 1 c5, during a partition, followed by a crash). None is a cache overflow. The trace prints only applied mutations, so the lost delete is inferred from the missing delete and the partition and crash around it.
- Conclusion: resolved. Count epoch-change orphans in the coverage requirement. They need no new fault.

#### What collection bound fits production: 128 objects and 8 cells per 60 s pass, against the fleet's wake churn?

- Examined: `crates/celld/wake.rs:188-245` (`run_cleanup`) and `:562-641` (`Collector::pass`), `crates/logic/wake.rs:106-108`, and `docs/guarantees.md:445-457`.
- Found: the collector's pace is one 128-key page per tick, with wrap-around, so the worst case is about `ceil(N / 128) + 1` ticks (see Caveats). No document gives a target bound or an expected N.
- Conclusion: `(partial: the collector's own worst-case pace is derived and the property's bound is restated from it; no production target exists, so whether that pace is acceptable needs the owner)`. It remains as the open question above.
