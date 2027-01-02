# paged-restore-matches-full

Gap agent G1 (coverage-balance F2.1). Discovery-phase evidence.

## What led to it

Production can serve a cell through the paged VFS (`crates/ltx/src/paged.rs`, `paged_vfs.rs`) instead of a full restore. Neither DST runs paged restore:

- The system DST turns it off: `paged_restore: false` at `crates/celld/sim/io/cell_host.rs:208-212`, because "a paged restore needs a chain far larger than any scripted cell writes".
- The core DST gives a paged cell its whole database.
- The only test is `crates/ltx/tests/paged_vfs.rs`, a fetch-failure test.

`build_page_map` (`paged.rs:132-182`) rebuilds last-writer-wins over a restore plan without downloading objects. Two details carry its correctness:

- plan-ordered insertion through `buffered`, never `buffer_unordered` (the comment at `:143-145`);
- the filter `p <= header.commit` (`:166`).

A paged reader that returns a different page than a full restore of the same plan corrupts reads silently.

## Check (offline, no paged runtime)

At the end of a system DST run, over an in-memory copy of the final `SimStore` objects, as in `bucket-restore-holds-acks`:

1. For each cell, compute the plan that production computes (`replica::calc_restore_plan` / `EpochChain::build`, `crates/celld/ltx_repl.rs:2300-2339`).
2. Do a full `replica::restore` into a file.
3. Build `PageMap` and `PagedReader::read_page_blocking(p)` for every `p` in `1..=commit`.
4. Compare the bytes with page `p` of the restored file. Also compare `commit` and `page_size`.

Any difference is **paged-diverged**. This draws nothing from moonpool's stream, so trace hashes are unchanged.

## Scenario

The system DST runs with `compaction` and epoch GC, so plans contain L0 and L1 objects that overlap. Plans with a shrinking database (pages above the newest commit) need a workload that truncates or vacuums. None exists today: the scripted host only appends, by reading `cell_host.rs`. Multi-page objects also need payloads larger than one page (coverage-balance F5).

## Planted bug

- Replace `buffered(INDEX_FETCH_CONCURRENCY)` with `buffer_unordered` at `paged.rs:157`. The insertion order then no longer follows the plan, an older object can override a newer one, and the check fires whenever two plan objects hold the same page.
- Second plant: `p < header.commit` at `:166` drops the last page.

## Relation to existing checks

New. `bucket-restore-holds-acks` uses only the full path, and `ltx-chain-links` judges objects, not readers.

## Caveats

- The comparison is between the two readers over the same plan. It does not judge whether the plan is right; `ltx-chain-links` does that.
- A cross-epoch paged base (a paged marker naming a source epoch, `crates/ltx/src/db.rs:1029-1053`) is not covered unless step 1 follows the same epoch chain the paged runtime would. By reading, production's paged path builds the page map per plan, so the per-plan comparison is the faithful one.

## Open questions

- Does the paged runtime in production use exactly `calc_restore_plan`'s plan, or a plan of its own (for example, one that stops at a paged marker)? If it uses its own, the differential must build that plan to judge production's reader.
- Can the scripted host produce a shrinking database (a commit below an earlier object's pages)? Without one, the `<= commit` filter is never exercised.
