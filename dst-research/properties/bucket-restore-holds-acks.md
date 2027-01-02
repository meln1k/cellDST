# bucket-restore-holds-acks — at the end of a run, the bucket alone restores every acknowledged write

Agent P1 (focus: data integrity). Owned area: gc-deletes (L0 GC and compaction; epoch GC only trivially, see below).

## What led to it

- **The guarantee.** RPO=0 (S2, G:4-5) means a write acknowledged on a bucket proof survives the loss of every node's disk. In the bucket posture the proof is the per-cell LTX in the bucket (`ltx_repl::sync_cell`, `ltx_repl.rs:4192-4300`).
- **What the system DST judges today.**
  - `lost-write` (enforced): a read that began after an ack must contain the write. It judges only reads that happen during the run, and they are mostly served from the owner's **local** database, not from a bucket restore.
  - `liveness` reads every cell from every node after heal. Those reads also go to the owner.

  So bucket damage after a cell's last restore goes unseen:
  - an epoch-GC delete of the restore base;
  - an L0-GC delete of an uncovered L0;
  - a compaction L1 that drops a transaction and is then used instead of the L0s;
  - a late upload from a fenced owner over the chain.
- **GC is not covered.**
  - `gc-kept-epoch` (watched) is a heuristic: "a delete in the deleter's newest claimed epoch or the one before" (`props.rs:237-264`).
  - The three `l0-*` checks (watched, compaction extra only) judge only L0 GC (`props/l0.rs`).
  - Neither judges the epoch-GC plan against what a restore actually needs.
- **The core DST** has the equivalent through its audit node `n3`, which restores fresh after the run (`liveness.rs`), plus `unrestorable` (watched). The system DST has no fresh-restore audit.
- **Run** (`CELLD_SIM_EXTRAS=compaction CELLD_SIM_EPOCH_GC=1`, seed 0, trace in `/tmp/dst-research-probes/p1-integrity/trace-compaction-0.txt`). The data such a check judges exists:
  - 780 L0 and 133 L1 puts;
  - 361 LTX deletes, including epoch-GC deletes of whole epochs (c2 e1..e4, c5 e1..e3) and L0-GC deletes in the owner's own newest epoch (`delete cells/do:c5/ltx/e6/0000/…1-…3.ltx` at @60727, after the L1 `…1-…5` at @33416);
  - every epoch prefix opening at TXID 1 (no paging), which keeps a restore chain short.

## Check

- **Kind:** always, evaluated once at the end of the run, after the healed phase and the liveness probe. The home is the simulator monitor `judge.rs` (system DST).
- **Computation:** for each cell, take the final `SimStore` objects under `cells/<c>/ltx/`. Run the shipped restore code (`celld_ltx` client: `chain_txid_all_levels`, `ltx_files` at `crates/ltx/src/client/object_store.rs:750-830`, applied into a scratch SQLite file) over the chain production would restore: `EpochChain::build` over every non-empty epoch (`ltx_repl.rs:2300-2339`), restored with `replica::restore_with_host_and_download_slots` at `TXID(0)` (see Investigation Log Q1 for how this runs outside a node).
- **Rule:** read the cell host's append log from the restored database. It must contain every value whose write some client saw acknowledged. Otherwise **bucket-lost-ack**. A broken chain, or a restore error, is **bucket-unrestorable**.
- **Excuses:**
  - a write covered by a `*.loss.json` declared after the ack, as `declared-loss` does (`judge.rs:114-122`);
  - a write whose rows are still only in bundles. That is possible in either posture, but only with the `bundles` extra. **Judge runs without `bundles` at first, in both postures** (corrected by I2; see below).
- **Why always-at-end:** it is the strongest statement ("the bucket alone is enough") and the only point where nothing is in flight.

## Planted bug

`Mutation::CompactionDropsLast`: the L1 compactor (`crates/ltx/src/compactor.rs:155-180`) writes the pages of every input but the last, while keeping the last input's `max_txid` and post-apply checksum in the header and trailer. This is a realistic off-by-one over the input list. L0 GC then deletes the covered L0s, so the bucket alone can no longer produce txid N.

- The `l0-*` checks judge key ranges only, so they pass.
- `ltx-chain-links` as first written judged header and trailer checksums only, and those are zero in every object celld writes (see its Investigation Log). As revised by I2, its cross-level clause compares an L1's decoded pages with the merge of the L0s it covers. That revised clause would catch this bug too, at the L1 put, if the covered L0 bodies are still in the history.
- `lost-write` fires only if a restore and a read happen later in the run.
- This audit restores the chain and finds the value missing: **bucket-lost-ack**. The restore verifies no checksum on a no-checksum chain. It fails, giving **bucket-unrestorable**, only when a dropped page was newly committed by the dropped transaction (`crates/ltx/src/replica.rs:959-973`).

The existing `DeleteUncoveredL0` (`options.rs:53-58`) is a second pin, and this check would catch it as an enforced kind.

**Not a usable pin here: an off-by-one in `epoch_gc::plan`** (`l.epoch < base` → `<=`, `epoch_gc.rs:79-85`). Without paged restore every epoch opens with a TXID-1 snapshot. The run trace shows each `e<N>` starting at `…0001-…`. The chain is therefore just `[own_epoch]`, and the `epoch + 1 < own_epoch` filter already keeps the base. Epoch GC's hard decisions need paged chains, which only the core DST runs (`base-deleted`, using the real `epoch_gc::plan` in `crates/sim/src/world/gc.rs:107`).

## Relation to existing checks

- **Extends `lost-write`** (system DST, enforced). It adds the bucket as the judged copy, covering every cell including those not read after the damage.
- **Extends `gc-kept-epoch`** (watched). It judges the epoch-GC result against the restore, not against a two-epoch heuristic.
- Close to P2's `opened-db-holds-acked`, which judges at a runtime start, and to `ltx-chain-links`, which judges the chain's structure.

## Caveats

- Run it only after heal, with no requests in flight. A write acknowledged in the last milliseconds is in the bucket already, because the proof precedes the ack.
- Keep the restore out of moonpool's process context (the judge runs after the run) and away from SQLite's shared PRNG (`node.rs:107-123`). The judgment does not draw from the run's stream, so trace hashes are unchanged.
- Paged restore is off in the system DST, so the audit judges only non-paged chains.

## Corrections from the open-question investigation (I2)

- **Which chain to restore.** Production does not restore "the epoch the final `own.json` names". It restores the chain that starts at the newest **non-empty** epoch: `nonempty_epochs` lists `cells/<c>/ltx/` with a delimiter, then `EpochChain::build` walks down to an epoch that opens with a snapshot (`crates/celld/ltx_repl.rs:2300-2339`, `crates/ltx/src/client/epochs.rs:55-101`). The record's epoch can be empty, because an owner that has not written since its claim has uploaded nothing there. The judge should build the same `EpochChain` over every non-empty epoch.
- **Bundles, not the fleet posture, decide where acked rows live.** The bundle loop credits `durable_txid` and the waiting tickets when a bundle PUT lands (`ltx_repl.rs:4767-4775`, `:4862-4866`). The per-cell prefix stays untouched until a drain point folds it. This happens in **either** posture. The bucket posture rides bundles too (`node_log.rs:6340-6351`: "57 s of bucket-posture acks" when it did not). In the system DST, bundles run only with the `bundles` extra (`sim/io/cell_host.rs:206`, `flush_ms = 0` otherwise, and `bundle_loop` returns at once, `ltx_repl.rs:4782-4784`). So the first scope is "no `bundles` extra, either posture", not "bucket posture only".
- **The fleet posture without `bundles` needs no fleet-proof excuse.** With `flush_ms == 0`, `sync_loop` never paces (`paced = flush_ms > 0 && …`, `ltx_repl.rs:4676-4680`), so a live owner uploads each dirty cell within a 25 ms tick even when a fleet proof answered first. A dead owner's tail is uploaded by its recoverer before the takeover restores. In 6 of 8 fleet+swarm seeds the trace shows a foreign-domain LTX put into the dead leader's epoch (see `ltx-chain-links`, Investigation Log). What stays unrecovered is declared in a `*.loss.json`, which is already an excuse.

## From evaluation (synthesis, 2026-12-28)

- Implementability: open question added on running the restore outside moonpool. dst-fit and wildcard: the core DST's audit is this property's core-model precedent.

## Open questions


- With the `bundles` extra, which bundle rows count as the bucket's copy at the end of a run? `crates/ltx/src/client/bundle.rs` (`BundleOverlayClient` with a `BundleFetcher`) and `crates/ltx/src/bundle.rs` (`decode_rows`, `slice`) can expose bundle rows to a restore. But a judge must choose rows the way a fold does: by session, fenced generation and sealed epoch. Until that is settled, the check runs without `bundles`. `(partial: no per-answer proof kind exists (judge.rs:27,41: an answer records only node and epoch); without bundles no excuse is needed; with bundles the overlay exists, but the row-selection rule is unsettled)`
- Does `restore_with_host_and_download_slots` (`crates/ltx/src/replica.rs:481-493`) run outside moonpool's runtime: no `asyncrt` spawn, no provider clock, a tokio executor and a temp dir, and the host's `sim_log` read with plain rusqlite? Implementability could not determine it; if it cannot, the audit must run inside the last simulated step or on a copy of the restore code.

### Investigation Log

#### Can the judge run the real restore outside a node process?

- Examined: `crates/ltx/src/replica.rs:420-470` (`restore`, `restore_with_host_and_download_slots`, generic over `ReplicaClient`), `:575-660` (`restore_from_plan_inner`: downloads, `build_database_image`, then `host.on_disk` writes the file); `crates/ltx/src/client/object_store.rs:595-608` (`ObjectStoreClient::with_store(config, Arc<dyn ObjectStore>)`); `crates/celld/cell_cli.rs:466-480` (an offline CLI path builds per-epoch clients the same way); `crates/ltx/src/host.rs:266-290, 421-440` (`LtxHost::new` takes injected clock, read and blocking-job closures); `crates/ltx/src/client/epochs.rs:55-101` (`EpochChain::build`); `crates/celld/sim/io/store.rs:238-256` (`SimStore::object`, `keys`), `:370-433` (a `StoreClient` request sleeps on moonpool time and draws moonpool randomness); the `object_store` 0.12.5 crate source (`pub mod memory` at `src/lib.rs:524`, not feature-gated).
- Found:
  - The restore is a library call over any `ReplicaClient`.
  - An `ObjectStoreClient` can wrap any `Arc<dyn ObjectStore>`.
  - The final bucket can be copied out of `SimStore` (`keys` and `object`) into an `object_store::memory::InMemory`. Its futures need no timer, so the judge can drive them with `futures::executor::block_on` inside the synchronous `judge` (`clients.rs:151-155` → `judge.rs`).
  - An `LtxHost::new` with an inline blocking runner and the host filesystem writes the image into a host temp dir.
  - `build_database_image` decodes LTX in Rust and does not touch SQLite. Only reading the append log back opens SQLite. That happens after the run's last draw, and the per-boot PRNG reseed (`node.rs:107-123`) is unaffected.
  - Using the `SimStore`'s own `StoreClient` instead would sleep on moonpool time and draw from the run's stream (`trip`, `store.rs:338-366`), so the copy is the right route.
- Not found: no existing use of `InMemory` with `restore` in the repo (no precedent test). Nothing was built or run.
- Conclusion: resolved (by reading). The real restore runs outside a node over an `InMemory` copy of the final objects, with the chain built as `epoch_chain` does (`ltx_repl.rs:2322-2339`). It draws nothing from the run.

#### How should fleet-posture acknowledgements whose proof was a fleet proof be excused, or folded first?

- Examined: `crates/celld/sim/fleet/judge.rs:20-50, 128-146` (what an answer records); `crates/celld/main.rs:3866-3874` and `main/cli.rs:378-383` (fleet acks "when every follower holds the write on disk, or when the bucket upload wins, and uploads behind either way"); `ltx_repl.rs:4646-4700` (`sync_loop` pacing), `:4767-4866` (`bundle_loop` credits `durable_txid` on a bundle PUT), `:2431-2457` (an activation folds dirty bundle tails before restoring); `node_log.rs:6340-6351` (`bundle_active`, used in the bucket posture too); `sim/io/cell_host.rs:182-220` (`flush_ms` is `BUNDLE_FLUSH_MS` only with the `bundles` extra); `crates/ltx/src/client/bundle.rs:1-70`, `crates/ltx/src/bundle.rs:1-150`. Run: 8 traced fleet+epoch-GC+swarm seeds (`/tmp/dst-research-probes/I2/fleet-trace-{0..7}.txt`).
- Found:
  - An answer records only `(node, epoch)`, so there is no per-answer proof kind.
  - Without `bundles`, uploads are never paced (`paced` needs `flush_ms > 0`), so a live owner's tail reaches the per-cell prefix within ticks in either posture.
  - A dead owner's tail is uploaded by its recoverer. Seeds 0..8 show foreign-domain LTX puts into the dead leader's epoch in 6 of 8 seeds.
  - With `bundles` (drawn by swarm: bundle puts in 5 of the 8 traced seeds), acked rows can stay only in `log/<session>/bundle/`, in **either** posture.
  - The overlay client exists, but which rows a judge may take (session generation, fenced, sealed) is the fold's rule (`node_log.rs:6460`, `fold_cell`), which needs a live durability manager.
- Not found: a pure function that folds a session's bundles from the bucket alone.
- Conclusion: `(partial: without bundles, no excuse beyond loss records is needed in either posture; with bundles, the judge must overlay bundle rows by the fold's selection rule, which is not settled)`. The scope was corrected from "bucket posture only" to "no `bundles` extra".

#### Does the final healed phase leave every acknowledged write in the bucket in a bucket-posture run?

- Examined: `ltx_repl.rs:4192-4300` (`sync_cell`: `write_ltx_file` must return before `credit_percell_upload` and `note_proof`; the hint "ltx sync: uploaded, not credited" marks the window); `ltx_repl.rs:1005-1008`; `crates/celld/sim/fleet/clients.rs:118-147` (clients stop at `RUN_MS`, the fleet then runs healed until `RUN_MS + heal_ms()`, and liveness issues only GETs); `fleet.rs:53-66` (`RUN_MS` 40 s, `HEAL_MS` 60 s).
- Found:
  - In the bucket posture without bundles, a ticket is credited, and so an ack is released, only after its LTX PUT answered. Every acknowledged write was therefore in the bucket at its ack, and no proof is "pending" at the end.
  - The question reduces to "did anything remove or supersede it after the ack": GC, compaction, or a late fenced upload. That is the property itself.
  - The last write starts before `RUN_MS` and ends tens of seconds before the judge.
- Not found: nothing that credits a bucket-posture ack without an upload, except bundle credits, which apply only with `bundles`.
- Conclusion: resolved (by reading). The end-of-run point is safe in the bucket posture without `bundles`. With `bundles`, see the previous question.
