# ltx-chain-links — every LTX chain in the bucket is one lineage

Agent P2 (focuses: ordering and atomicity, distributed coordination, failure recovery). Owned area: node-log-recovery-fold.

## What led to it

- The node-log recovery history (sut-analysis §4.4): `60092cd`, `a80567f`, `34b16da`, `99cf06b`, `efea4f5`, `d905896`, `c93b506`. The same mechanism keeps coming back: recovery uploaded or certified a tail that was not contiguous, and each fix handled one hole shape. Historical wedges are at docs/testing.md:2913-3025.
- Today a hole or fork in the bucket is caught only *indirectly* in the system DST:
  - when a later client read disagrees (`fork`, `lost-write`, both enforced);
  - or when a restore fails and liveness breaks.

  A broken chain that no client reads before the run ends, or that a declared loss excuses (`declared-fork`, `declared-loss`, both watched), goes unseen.
- The LTX format carries what such a check needs. The header has `pre_apply_checksum` (`crates/ltx/src/ltx.rs:117,152`) and the trailer has `post_apply_checksum` (`crates/ltx/src/codec.rs:170,293-314`). The compactor keeps the first input's pre-apply checksum and the last input's post-apply checksum (`crates/ltx/src/compactor.rs:155-180`). The bucket can therefore be judged as a chain without decoding pages.
- The core DST cannot hold this check. Its bucket stores `Vec<WriteId>` uploads, not LTX (`crates/sim/src/store.rs:78-80`).

## SUT code involved

- `crates/celld/ltx_repl.rs`, `sync_cell` `:4180-4300` (the owner's L0 puts).
- `crates/celld/node_log.rs`, recovery `recover_as`/`recover_serial` `:4668-4730`, and the hole discard at `:6429-6440` (hint "recovery: rows past a hole discarded", reached in **0 of 100** fleet+swarm seeds; run, `/tmp/dst-research-probes/sys/fleet-swarm-0-100.txt`).
- Compaction (`compaction` extra) and L0 GC (`ltx_repl/l0_gc.rs`).

## Simulator code involved

- The oracle is `SimStore::mutations_with_bodies` (`crates/celld/sim/io/store.rs:221`). The check goes in `crates/celld/sim/fleet/props.rs::check`, next to `ltx-without-claim`, or in its own `props/ltx_chain.rs`.

## Check

For each `cells/<c>/ltx/e<E>/<level>/` prefix, judge each LTX put as it is applied, against the objects live at that instant:
- parse the header's `min_txid`, `max_txid` and `pre_apply_checksum`, and the trailer's `post_apply_checksum`;
- if another live object at the same level covers the same range, both must have the same post-apply checksum (otherwise **fork**);
- if the new file starts at `max_txid + 1` of a live predecessor, its pre-apply checksum must equal that predecessor's post-apply checksum (otherwise **link-broken**);
- a snapshot (`min_txid == 1`) is exempt from the link.

At the end of the run, the L0 files of each live epoch must also form one contiguous run from the lowest to the tip (otherwise **hole**), unless a loss record covers that epoch. Holes that GC created by design do not count: judge only above the lowest live file. Start the check as watched, as AGENTS.md requires.

## Failure scenario

The leader dies with tail batches on its followers. A recoverer uploads batches 5..7 while batch 4 is missing on the follower it read. Its file starts at txid 5 over a predecessor that ends at 3, so the bucket holds a hole. A restore then either fails, which is a liveness wedge, or applies batches past the hole onto the wrong base, which is a silent fork. A client sees nothing unless it reads that cell later. A second shape: two recoverers, or an owner and a recoverer, upload the same range with different contents.

## Relation to existing checks

New. `fork` and `lost-write` (system DST, enforced) see a chain break only through a client read. `ltx-without-claim` judges *who* wrote, not *what*. `l0-deleted-uncovered` judges L0 GC deletes. Core DST `torn-restore` judges a modelled lineage, not LTX bytes.

## Planted bug

In recovery, start the uploaded tail one batch late: an off-by-one on the follower range, for example `first + 1` when the recoverer computes the start after the bucket's tip. This mirrors the history of hole-shape fixes. A second option is to skip the hole discard at `node_log.rs:6429`, so that rows past a hole are uploaded anyway.

## Caveats

- Epoch GC and L0 GC delete objects, so judge only against live objects.
- An L1 file replaces a run of L0 files by design.
- A fenced tail may reappear (G:389-394). Its bytes would still have to link, so the check stays valid.
- ~~Whether bodies are byte-identical across processes does not matter here, because only checksums are compared~~ (I2: the checksums are all zero, so the check must compare decoded pages; WAL salts and timestamps in the header vary, `store.rs:87-91`, so it must not compare raw bytes).

## Correction from the open-question investigation (I2): celld's LTX carry no checksums

By reading, every LTX object celld writes, except the handoff snapshot, has `HEADER_FLAG_NO_CHECKSUM`, `pre_apply_checksum: 0` and a post-apply checksum of 0:
- L0 captures, including the TXID-1 opener of an epoch (`crates/ltx/src/db.rs:1725-1747`: "with HeaderFlagNoChecksum, so post-apply is 0");
- paged markers (`db.rs:1029-1053`);
- recovery and drain folds (`crates/celld/ltx_repl.rs:2228-2234`);
- L1 compactions (`crates/ltx/src/replica_compactor.rs:245, 345`).

The header validator forbids a non-zero pre-apply checksum on a no-checksum file (`crates/ltx/src/ltx.rs:216-218`), and the trailer validator forbids a non-zero post-apply one (`ltx.rs:282-283`). Only `snapshot_to_writer` (`db.rs:2297-2326`, called once at `ltx_repl.rs:3852` for the handoff snapshot) carries a rolling checksum.

So the **fork, link-broken and cross-level clauses as written compare 0 with 0 and can never fire**. Both planted bugs that relied on them (P1's header-vs-trailer input mismatch, and P2's same-range fork detection by checksum) are vacuous. The clauses keep their meaning only if they compare content:

- **fork**: two objects at the same level and range must have equal decoded pages and the same `commit` (`ltx::decode_file_with_pages`). The header's timestamp and WAL fields are ignored.
- **cross-level**: an L1 `[a,b]` must equal the page merge of the L0s `[a..b]` in the history. `mutations_with_bodies` keeps the bodies of deleted objects (`store.rs:221`), so the merge can be computed with `replica::build_database_image`'s merge rule. This clause would also catch `CompactionDropsLast` at the L1 put, the bug that previously only `bucket-restore-holds-acks` caught.
- **link-broken**: there is no checksum to link. What remains is txid adjacency, which the hole and delete-cover clauses already judge.

The restore does not detect a fork either: it checks file checksums and txid contiguity only (Investigation Log Q1). A same-range fork or a content-broken L1 is therefore a **silent** fork, which keeps this property at P1.

## From evaluation (synthesis, 2026-12-28)

- Implementability: use the public decode functions; open question added on L1 inputs. The evidence file's title still says "links by checksum"; the catalog heading is "is one lineage" since the investigation.

## Open questions


- Are two same-range L0 objects from the owner and from a recoverer (or from a retry) always equal page for page? The content-based fork clause needs that, and also needs to know whether a recovery merge (`merge_l0_rows`) and per-row uploads can produce one range in two encodings. `(partial: by reading, the owner and the recoverer upload the same shipped L0 bytes, merged by the same function; not checked against run data)`
- Does the L1 compactor (`replica_compactor.rs`) ever take an older L1 as an input? If it does, `l1-mismatch`'s reference merge over the history's L0 bodies must include that L1, or it reports false mismatches.

## From P1 (focuses: data integrity, idempotency and replay; owned area gc-deletes)

P1 found the same guarantee independently, as "one lineage per epoch prefix", and adds three things.

- **Cross-level agreement.** The check above compares objects "at the same level". Compaction writes an L1 over a run of L0s, so also require that an L1 `[a,b]` has the post-apply checksum of the live (or last-seen) L0 ending at `b`, and the pre-apply checksum of the L0 starting at `a`. Header/trailer agreement is necessary but not sufficient:
  - the compactor copies `first.pre_apply_checksum` and the last input's `post_apply_checksum` (`crates/ltx/src/compactor.rs:150-180`);
  - so an L1 that drops one input's pages still links by metadata;
  - only a restore sees that. See `bucket-restore-holds-acks`, whose planted bug `CompactionDropsLast` this check does **not** catch.
- **Judge deletes too (the GC angle).** After each LTX delete, the live objects of the cell's newest epoch that has a TXID-1 opener must still cover `[1, tip]` contiguously, by txid range **and** linking checksums. This extends `l0-deleted-uncovered`, which covers ranges only, by key, and only with the compaction extra. It also extends `gc-kept-epoch`, a two-epoch heuristic, by grounding "kept" in the lineage rather than in epoch numbers.
- **Run evidence** (system DST, `CELLD_SIM_EXTRAS=compaction CELLD_SIM_EPOCH_GC=1`, seed 0; `/tmp/dst-research-probes/p1-integrity/trace-compaction-0.txt`). This answers part of the second open question above:
  - 780 L0 puts and 133 L1 puts, 361 LTX deletes;
  - **every epoch prefix's first object starts at TXID 1** (`e2/0000/…0001-…0002.ltx`, `e3/0000/…0001-…0003.ltx`, and so on), so without paging there is no cross-epoch continuation to link. The chain for a non-paged restore is the newest epoch alone;
  - L0 GC deletes in the owner's live epoch after the covering L1 (`put …/e6/0001/…1-…5.ltx` @33416, `delete …/e6/0000/…1-…3.ltx` @60727), so the delete clause has data.
- **Idempotency angle.** A late duplicate of an L0 PUT (object_store retries an unconditional put up to 2 to 3 times within 30 s, `bucket.rs:660-678`) can re-create an L0 that L0 GC already deleted. Two recoverers can upload the same range. Both are legal only if the bytes link identically, which is exactly this check. It becomes testable once the simulator gap "late duplicate of an unconditional mutation" exists (proposed under "From P1" in `lease-delete-only-tombstone.md`).

Planted bug (P1's, alongside P2's): the compactor takes the header's `max_txid` from one input and the trailer's `post_apply_checksum` from another. The header reads `last.max_txid` (`compactor.rs:153`) and the trailer reads `self.inputs[len-1]` (`:176-179`); these are two separate expressions, and a change that makes them name different inputs is a plausible off-by-one. The result is an L1 `[a,b]` whose post-apply checksum belongs to a different txid than `b`, so it disagrees with the L0 ending at `b`. Only the cross-level clause fires.

A compaction that skips an input in the middle still links by metadata, because the header takes the first input's pre-apply checksum and the trailer the last input's post-apply checksum. Neither clause catches that. Only a restore does (`bucket-restore-holds-acks`).

## Synthesis (merge of P1 and P2)

- Found independently by P2 (ordering, coordination and recovery; owner of node-log-recovery-fold) and P1 (data integrity, idempotency; owner of gc-deletes). Both proposals are kept under this slug; P1's same-level, cross-level and delete clauses are all part of the catalog entry.
- Priority conflict: P2 proposed P1, P1 proposed P2. Resolved as **P1**: the node-log recovery history is a run of seven hole-shape fixes, and a broken chain is a fork or a lost write that today surfaces only when a later client read happens to cover it. P1's point that content damage which still links by metadata needs `bucket-restore-holds-acks` is recorded as a dependency, not as a reason to lower the priority.
- Status conflict: P2 proposed New, P1 proposed Extends. Resolved as **Extends `l0-deleted-uncovered` and `gc-kept-epoch`** (both watched, system DST) because the delete clause judges the same deletes with a lineage instead of key ranges or a two-epoch heuristic; the put clauses are new.
- P1's compaction run (seed 0) partly answers the cross-epoch question: without paged restore every epoch opens at TXID 1, so there is no cross-epoch link to judge in the system DST today. The question stays open for paged restore.

### Investigation Log

#### Does restore verify `pre_apply_checksum` against the previous file?

- Examined: `crates/ltx/src/replica.rs:575-660` (`restore_from_plan_inner`), `:672-800` (`calc_restore_plan_with_slots`: contiguity by txid, and for a latest restore an error "non-contiguous ltx files" when a later file starts past the reached txid), `:938-1000` (`build_database_image`: merges pages oldest to newest and checks only page size, newly committed pages and missing pages); `crates/ltx/src/codec.rs:155-175` (the decoder verifies the file checksum, and a snapshot's rolling post-apply checksum only when the snapshot is checksummed); every `Header` literal in `crates/ltx/src` (`db.rs:1036, 1733, 2308`; `compactor.rs:146-157` with `header_flags`); `ltx_repl.rs:2234`, `replica_compactor.rs:245, 345` (no-checksum flag on folds and L1s); `ltx.rs:205-228, 280-290` (validators).
- Found:
  - No restore path compares a file's pre-apply checksum with its predecessor's post-apply checksum.
  - It could not, because celld writes every L0, marker, fold and L1 with `HEADER_FLAG_NO_CHECKSUM` and both checksums at 0. The handoff snapshot from `snapshot_to_writer` is the only exception.
  - A txid hole followed by a visible later file fails a latest restore, which is a liveness wedge.
  - A hole at the tail, where the last file is missing, restores short **silently**.
  - Two same-range objects with different content restore whichever `restore_candidate_better` prefers (`replica.rs:899-912`), also silently.
- Not found: any content verification of an incremental chain.
- Conclusion: resolved (by reading). A broken lineage is a silent fork or a silent short restore. The checksum clauses of the original check are vacuous and are replaced by content comparisons (see the correction above). Priority stays P1.

#### How do the first file of epoch E+1 and the last file of epoch E relate, and can a cross-epoch link be judged?

- Examined: `db.rs:1010-1053` (`seed_continuation`), `db.rs:2755-2763` (`continued_epoch`), `crates/ltx/src/client/epochs.rs:1-101` (`EpochChain::build` and `celld_logic::epoch_chain::Walk`), `ltx_repl.rs:2398-2560` (activation: paged versus clone restore), `sim/io/cell_host.rs:206-210` (`paged_restore: false`); P1's compaction trace (every `e<N>` opens at `…0001-…`).
- Found:
  - A non-paged epoch opens with a TXID-1 L0 that holds the whole database. It is itself no-checksum, so no link to E is needed or possible.
  - A paged epoch opens with a zero-page L0 marker at `cut+1` whose header `node_id` names the source epoch. It has `pre_apply_checksum: 0`.
  - A cross-epoch link is judgeable only as txid adjacency: the marker's txid equals the source chain's `max_txid + 1`, and `node_id` equals the epoch the walk linked. It cannot be judged by checksum.
  - The system DST runs no paged restore, so no marker exists there.
- Not found: a checksum on either side of an epoch boundary.
- Conclusion: resolved (by reading). In the system DST today, the newest epoch alone is the chain. A cross-epoch clause (marker txid = source max + 1, `node_id` = linked epoch) belongs with paged restore, which the simulator gap row already lists.

#### How often does a sweep reach recovery uploads into a dead leader's epoch?

- Examined: run of seeds 0..8 with `CELLD_SIM_POSTURE=fleet CELLD_SIM_EPOCH_GC=1 CELLD_SIM_EXTRAS=swarm CELLD_SIM_TRACE=1`, one seed per run (`/tmp/dst-research-probes/I2/fleet-trace-{0..7}.txt`). Script `.amp/in/orb-backup/i2-foreign-ltx.py` counts LTX puts into `cells/<c>/ltx/e<E>/` by a domain other than the node the latest `own.json` put names at epoch E.
- Found:
  - 6 of 8 seeds have at least one such put; there are 16 puts over 16 (cell, epoch) pairs.
  - Per seed: 1, 6, 1, 0, 1, 2, 0, 5.
  - Seed 1 shows the recovery shape directly. At @19382 n1 writes `nodes/n0.json` with `"state":"recovering","claimant":"n1"`. At @19653 n1 declares `log/n0/….e1.loss.json`. At @19780 and @19790 n1 puts `cells/do:c2/ltx/e1/…1-…d.ltx` and `cells/do:c1/ltx/e1/…1-…9.ltx` into n0's epoch 1. At @19819 n1 seals n0's log.
- Not found: a coverage counter that names this event. The bucket `COVER` lines count key shapes, not writer versus owner.
- Conclusion: resolved (run). The event is common, at about 75% of fleet+swarm seeds. The coverage requirement is raised from "at least 10 per 100 fleet seeds" to "in at least 50 of 100 fleet+swarm seeds". A per-domain bucket coverage class (put into a foreign epoch) is needed to count it in a sweep.

#### Are two same-range L0 objects from the owner and from a recoverer (or from a retry) always equal page for page?

- Examined: no separate pass for this property. It relies on the investigation recorded in `recovery-claim-exclusive.md` ("Are two recoverers' uploads and loss records idempotent?"): `crates/celld/node_log.rs:4559-4660` (`upload_gathered`, rows merged by `merge_l0_rows` and put under `upload_raw_l0(cell, epoch, owner, min_txid, max_txid)`) and `:5120-5175` ("the same bytes under the same key wherever a row is held").
- Found (by reading): per txid the content is unique, because one leader writes each epoch, so uploads agree per txid. Recoverers whose gathers differ write different `[min, max]` keys, so overlapping ranges can exist under different keys.
- Not found: a comparison between the owner's `sync_cell` L0 encoding and a recovery `merge_l0_rows` encoding of the same range, and any run data on same-range pairs.
- Conclusion: `(partial: by reading, the owner and the recoverer upload the same shipped L0 bytes, merged by the same function; not checked against run data)`.
