# cell-op-reply-consumed — no applied bucket effect has its reply dropped

Agent P2 (focus: ordering and atomicity). Owned area: core-cell-op-slots.

## What led to it

- The orphaned-op bug, confirmed by trace in swarm 133 (sut-analysis §4.1):
  1. `ReleaseOwner{op:182}` is in flight.
  2. The same cell's slot is overwritten at `lib.rs:5365`.
  3. `take_cell_op` (`lib.rs:1817-1824`) silently ignores the late reply, because its predicate no longer matches.
- The same unconditional `cell.releasing = Some(op)` exists at `lib.rs:6090` and `lib.rs:6212`.
- Today only `State::validate`'s "indexed cell op N has no owning slot" sees this (55 validated lines plus 3 chaos; the fix `ea471ee` is not in this tree). In the unvalidated mode nothing sees it.
- The real hazard is not the leaked index entry. It is a bucket effect that **applied** (a record blanked, or a claim installed) while the core discarded the reply that says so. The core's view of ownership then diverges from the bucket.
- **(I1) Correction.** In all five known seeds, the dropped reply was for an epoch the core had already replaced through its own fresh read and claim, so it decided nothing. Chaos 8's release had applied, and the other four had not. The traced harm is the leaked index entry. See "From I1".

## Check

- **Kind:** never, run after every core step. It is a **contract check** in the core DST, in `crates/sim/src/checks/contract.rs`, next to `stale-op` (`contract.rs:694-723`), watched.
- The world knows, for each `ReleaseOwner`, `CasOwner` and `RepairOwner` op, whether the bucket applied it (`world/bucket.rs:473`, the apply site). Before the shell delivers the completion, record `applied(op)`. After `on_event` returns, if the core's ledger still indexes the op, or no cell's slot or phase holds it, and `applied(op)` is true, report **applied-reply-dropped**.
- **(I1) Narrowed.** Judge only the step that delivers the op's completion, and fail when the op is indexed in `cell_ops` both before and after that step: the slot was overwritten. The `applied(op)` filter is dropped, because it does not separate harm (chaos 8 applied, harmlessly). Ops that a deadline consumed are excluded, because they are no longer indexed (`lib.rs:2971-2988`, `1818`).
- The ledger needs a read-only `cell_ops` view, or a predicate exported from `State::ledger()`. That is a small core-side accessor, not a behaviour change.
- **Excuse:** a fenced core (`ledger.rs:28`), or a process that has died.

## Failure scenario

As in swarm 133: an applied release whose reply was dropped leaves the record blank while the core holds the cell at a newer epoch via a new claim. Or, in the claim variant, an applied `CasOwner` whose reply was dropped leaves the record naming this node at E+1 while the core shows `Inactive`. The cell then belongs to nobody until the lease expires and another node takes over, which costs at least one TTL of unavailability with no fault in the world.

## Relation to existing checks

Extends `State::validate` ("indexed cell op … has no owning slot") and `stale-op`. What it adds:
- it runs in both modes;
- it reports only the harmful subset, an *applied* effect;
- it does not stop the run, so later consequences are still judged.

## Planted bug

Reintroduce the shape at a new site. For example, in `release_dormant` (`lib.rs:6200-6212`), drop the `may_release()` guard, so that a cell with a release already in flight gets a second `ReleaseOwner` that overwrites the slot. This is a core change, so per AGENTS.md it is pinned with a unit test in `contract.rs` (the `each_broken_effect_is_watched` style) rather than a `Mutation`. The existing known seeds (swarm 133, 255; chaos 8, 13, 19) act as natural positives until the fix is ported.

## From I1 (open-question investigation)

**The five known `no owning slot` seeds share one shape** (run, validated core binary, `--trace`; traces in `/tmp/dst-research-probes/i1/`: `t133`, `t255`, `c8`, `c13`, `c19`; per-cell op extraction with `.amp/in/orb-backup/i1_cellops.py`):

1. A `ReleaseOwner{E}` is in flight.
2. A request wakes the cell. `ReadOwner` returns, and a guarded `CasOwner{E+1}` applies.
3. A rebalance stop of E+1 sets `cell.releasing` again (`lib.rs:5365`), and validate panics there.

| Seed | Release in flight | Fresh read and claim | Did the release apply? |
|---|---|---|---|
| swarm 133 | n1 `ReleaseOwner{op:182, c1, e2}`, t=8932 | t=9068 read (n1, e2, etag 78); CAS e3 guard `Match("78")`, Applied at t=9250 | No. The record was unchanged when e3 replaced it, and afterwards `store.release_owner` can only reject (`crates/sim/src/store.rs:531-537`). |
| swarm 255 | n0 `ReleaseOwner{op:93, c4, e1}`, t=6236 | t=7054 read (n0, e1, etag 18); CAS e2 guard `Match("18")`, Applied at t=7202 | No. |
| chaos 13 | n2 `ReleaseOwner{op:140, c3, e2}`, t=8207 | t=8409 read (n2, e2, etag 28); CAS e3 Applied at t=8484 | No. |
| chaos 19 | n2 `ReleaseOwner{op:415, c4, e3}`, t=17218 | t=18042 read (n2, e3, etag 61); CAS e4 Applied at t=18062 | No. |
| chaos 8 | n0 `ReleaseOwner{op:297, c1, e3}`, t=14726 | t=14851 read **(None, e3, etag 53)**; CAS e4 guard `Match("53")`, Applied at t=16042 | **Yes.** Op 297 was the only release of c1 at e3 after n0's claim of e3 at t=14330. |

**In every case the dropped reply describes an epoch the core had already replaced, through its own fresh read and claim.** Consuming it would change nothing: `owner_released` on a cell that is no longer `Dormant` only clears `releasing` (`lib.rs:5219-5234`). What the drop does leave is the `cell_ops` index entry. `take_cell_op` returns before removing it when the predicate fails (`lib.rs:1817-1824`).

So **the harm in the known seeds is a bookkeeping leak, P3**. The check as worded would also fire on chaos 8, where the applied effect was harmless. An `applied(op)` filter does not separate harm from no harm. The ownership consequences this property worries about are judged directly by `held-cell-record-agrees`.

**Deadline abandonment is legitimate.** `expire_operation` (`lib.rs:2962-2990`) re-enters the op's own completion handler, which consumes the index entry. A release deadline delivers `Err(Definite)` on purpose, and the comment says "A release can have committed before its response disappeared" (`:2980-2988`). A CAS deadline delivers `Err(Ambiguous)` and starts a reconcile read (`:3068-3070`, `:4926-4942`). A late reply then finds no index entry and returns at `lib.rs:1818`. The core DST's store timeout (`STORE_TIMEOUT_MS` = 15 000, `crates/sim/src/world/bucket.rs:22`) equals the core's operation deadline, and a slow call applies at `request_ms`, possibly after the timeout (`bucket.rs:270-272`). So "applied after the core gave up" happens by design.

**Narrowed check.** At the step that delivers an op's completion, fail when **the op was still indexed in `cell_ops` before the step and still is after it**. That means `take_cell_op` found the entry but its slot predicate failed, which is the overwrite. Do not key on `applied(op)`, and do not fail on ops already removed by a deadline. This is the unvalidated-mode twin of validate's invariant, judged when the reply arrives rather than at the overwrite. It needs only the read-only `cell_ops` view.

## From evaluation (synthesis, 2026-12-28)

- Re-derived (`/tmp/dstr/rederive-eval.md`, claim 1): in validated mode the run panics at the overwriting event, so the check is meaningful only unvalidated. The overwrite site in swarm 133 is the eviction-stop release at `lib.rs:5363-5365` (guard `:5362` does not check `releasing`), not `release_dormant`, which `may_release` guards.
- Implementability: judge only completion events, and snapshot `cell_ops` before the step.
- Wildcard W4 (run, swarm 0..299, validated against unvalidated): the 10 validated failures trip nothing new unvalidated. That does not show the bug harmless; it shows no check looks there. Priority stays P3.

## Open questions


- Is the overwritten op's completion (for example op 182 in swarm 133) ever delivered in the unvalidated mode? dst-fit could not determine it, and wildcard W4 found that the unvalidated build trips no new check on swarm 0..299. If it is never delivered, the check needs keying on the overwriting step instead.

### Investigation Log

#### Q1: In the known `no owning slot` seeds, did the dropped op's bucket effect actually apply?
- **Examined:** traces of swarm 133 and 255 and chaos 8, 13 and 19 (validated binary, `--trace`); `crates/sim/src/store.rs:531-542`; `crates/logic/lib.rs:1817-1824, 5171-5240, 5355-5370`.
- **Found:**
  - 4 of 5 releases had not applied before the core's own fresh claim of E+1, and could only be rejected after it.
  - Chaos 8's release applied: the record read blank at e3 before n0 claimed e4.
  - In all 5, the core had already re-read the record and claimed past the released epoch, so the dropped reply decides nothing.
- **Not found:** an unvalidated-mode run of these seeds. No `sweep-nodebug` binary exists, and the brief forbids building one. Validated runs stop at the overwrite, so none of the late replies was observed arriving.
- **Conclusion:** resolved. The known seeds are a bookkeeping leak (P3), and the `applied` filter does not isolate harm. Priority P2 → P3; check narrowed to overwrites.

#### Q2: Can a completion legitimately arrive for an op the core abandoned on purpose?
- **Examined:** `expire_operation` (`lib.rs:2962-3095`), `owner_cas_completed` (`:4841-4955`), `World::fate` (`crates/sim/src/world/bucket.rs:241-286`).
- **Found:** yes. Release and CAS deadlines consume the op through its own handler. A later real reply, including an applied one, is dropped at `take_cell_op`'s first line, with no index left behind.
- **Not found:** nothing missing.
- **Conclusion:** resolved. Excuse "abandoned by deadline" by judging only ops still indexed after their completion's step, which means overwrites only.
