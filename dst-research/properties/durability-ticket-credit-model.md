# durability-ticket-credit-model — a credited durability ticket's write was captured by the upload that credits it

Agent P4 (owner: shell-concurrency-atomics; focus: determinism and model fidelity).

## What led to it

- The output gate's RPO=0 claim (S2, S19) ends in `CellHandle` (`crates/celld/ltx_repl.rs:853-930`):
  - a writer commits, then takes `ticket = req_seq.fetch_add(1) + 1` and waits for `synced_seq >= ticket` or `shipped_seq >= ticket` (`:2966-2972`);
  - `sync_cell` reads `captured = req_seq.load()` inside `blocking`, **before** `capture(...)` reads the WAL (`:4198-4204`), uploads off the lock (`:4182-4188`), and finally `synced_seq.fetch_max(captured)` (`:4292`).
  - The struct doc states the invariant: "a sync credits only tickets whose writes committed before it started (which the sync's `db.sync` captures), never one it did not upload."
  - The bundle path credits `shipped_seq` from a different capture (`:4815-4866`).
- Correctness rests on "ticket read before capture ⇒ commit captured". Commits run on isolate threads and the sync on a blocking thread, so this is cross-thread ordering (SUT analysis §3.1).
- **Neither DST can see a regression.** The core DST models durability (`world/replicator.rs`). The system DST runs `sync_cell` for real, but on one thread, with no await inside the `blocking` closure, so a `load` moved after `capture` in the same closure never interleaves with a commit plus `fetch_add`.

## The property

For every ticket k at or below the value that a sync (or a bundle round) credits, the commit that took ticket k is contained in what that sync captured. The commit's WAL frames end at or before the end of the capture, in the same WAL generation, or the capture is a snapshot.

**Correction:** an LTX TXID is assigned per *capture*, not per SQLite commit (`crates/ltx/src/db.rs:1583`, `sync_inner`: `let tx_id = TXID(pos.txid.0 + 1)` with `min_txid = max_txid = tx_id`). A commit has no txid when it takes its ticket, so the earlier wording ("txid ≤ the uploaded range's max txid") was ill-defined. The comparable quantity is the WAL index end (`mxFrame` plus the salts) that the capture reads before it reads the WAL (`db.rs:1119-1170`, `owed = self.wal_index()` in `sync_inner`).

## Where the check goes

Two homes, both cheap:

1. **SUT assertion**, `debug_assert!` under `celld_internal_tests`. `await_durable` records (ticket → the WAL index end and salts read through the handle's database, the same `wal_index()` the capture uses) in a per-handle debug map. `sync_cell` records the `owed` index the capture read. At `synced_seq.fetch_max(captured)` and at the bundle credit, assert that every ticket ≤ `captured` has an end ≤ the capture's `owed` end in the same generation, or that the capture snapshotted. In the system DST this catches *logical* reorders that cross an await, for example a refactor that moves the load into a second `on_disk` step after capture. P2's `on_disk` is its own task (`asyncrt/provider_exec.rs:163-186`), so such a split interleaves there.
2. **Small-model check** (`loom`) of the three operations, commit + `fetch_add` on one thread and `load` + capture on another, to catch reorders within one closure, which only real threads expose.

Kind: always. Coverage: the assertion must be evaluated on at least 1000 credits per system seed. The model check is exhaustive.

## Planted bug

Move `let captured = handle_.req_seq.load(Ordering::SeqCst);` (`:4199`) to after `capture(&handle_, db)`. A ticket taken between the capture and the load is then credited without its write uploaded. If the node crashes before the next sync, `ack-before-durable` (core) and `lost-write` (system) are the eventual consequences, but no simulator produces the interleaving. A second plant for the assertion: split the capture into its own `on_disk` step before the `load`.

## Relation to existing checks

New. `ack-before-durable` (core) judges the *model's* uploads. `lost-write` (system) would catch a consequence only if the interleaving occurred and a crash followed, which a single thread never produces.

## Related watermarks (out of scope here)

`durable_txid` and `percell_txid` are per-capture TXID watermarks credited after an upload succeeds (`credit_percell_upload`, `ltx_repl.rs:999-1008`, called at `:4290` and `:3380`). Their claim ("the per-cell prefix holds every txid ≤ `percell_txid`") can be checked directly against the `SimStore` in the system DST, because each credit follows an await. The ordering inside `credit_percell_upload` (percell first, then durable) against `note_undrained_tail` (durable first, then percell, `:3665-3670`) is a message-passing pair. Its failure invents an undrained tail (a restore that refuses), not an acknowledgement without data. It is a candidate third litmus for the same `loom` harness. It is not part of this property.

## From evaluation (synthesis, 2026-12-28)

- Implementability: the loom home needs the commit/credit handshake extracted first. dst-fit: whether home (1) can catch the plant is open (added below).

## Open questions


- Can the SUT assertion (home 1) catch the planted bug? `capture` runs under `handle_.replica.lock()` (`ltx_repl.rs:4201`); the assertion sees the plant only if a cell-host commit and its ticket can complete while `capture` is suspended holding that lock (dst-fit, by reading, unconfirmed). If not, only the loom model catches it.

### Investigation Log

#### Does the WAL capture see another connection's commit the instant the committing thread returns?

- Examined: `crates/ltx/src/db.rs:1073-1113` (`sync`), `:1119-1170` (`wal_index`: maps SQLite's shared-memory WAL index through the database connection's VFS, reads both header copies with an `Acquire` fence and requires them to agree, as `walIndexTryHdr` does), `:1556-1560` (`owed` read before the WAL: "every frame it counts was written before the read, and a commit after it is owed to the next capture"), the per-capture TXID (`db.rs:1583`), `crates/celld/ltx_repl.rs:2951-2972` (`await_durable` takes the ticket with a `SeqCst` `fetch_add`), `:4188-4204` (the `req_seq` `SeqCst` load before `capture`), and `crates/celld/engine_api.rs:120-137` (`write_position` reported after the handler ran).
- Found: SQLite updates the WAL index header as part of the commit, before COMMIT returns. The ticket is taken after the commit through a chain of channel and spawn hand-offs (isolate → shell → core → effect task), each a synchronization point. The ticket's `SeqCst` RMW and the capture's `SeqCst` load then order the commit's shared-memory and file writes before the capture's index read. So, by reading, the capture sees the commit. Two caveats. First, the commit-to-ticket hand-off chain was not traced hop by hop. Second, with a VFS whose `xShmMap` is unavailable, `wal_index()` returns `None`, and the capture then relies on reading the WAL file alone (`db.rs:1126-1140`). Separately, the TXID is per capture, so the property's "commit txid" was ill-defined.
- Conclusion: resolved. Visibility holds by reading. The property and the assertion were reworded to compare WAL index ends instead of txids.

#### Is the `durable_txid`/`percell_txid` bookkeeping (#473) in scope?

- Examined: `ltx_repl.rs:895-905, 999-1008, 3665-3690, 4280-4292`.
- Found: those are TXID watermarks credited after uploads, with a different invariant and a different consequence (an invented or missed undrained tail at drain), and their ordering pair is message passing, not ticket crediting.
- Conclusion: resolved. Out of scope for this property, recorded above as a separate system DST check and an optional third litmus.
