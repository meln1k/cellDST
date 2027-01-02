---
sut_path: /home/user/workspace/repo
commit: 5a29764cc77560858d60b97bfd181242f847fd05
updated: 2026-12-28
external_references:
  - path: https://ampcode.com/threads/T-01a2b8da-b569-7159-b94f-2456b8ef27d2
    why: parallel dst-research run at the same commit; list-lag probe and its three properties
---

# Property Catalog: celld

## Summary

This catalog holds 51 properties: 33 new and 18 that extend an existing check. By priority, 8 are P1, 27 are P2 and 16 are P3. By type, 33 are safety, 13 liveness, 2 differential and 3 reachability. Five fail today. One more, `runtime-stop-failed-contract`, was invalidated at the second evaluation and is listed under `Invalidated`. The counts come from the skill's checker script (`scripts/check-catalog.py` in the dst-research skill, not a repository path).

**How it was built.**

- **Discovery.** Four discovery agents produced the first 29 properties (P1: data integrity, idempotency, interface contracts; P2: ordering, coordination, recovery; P3: resources, lifecycle, security; P4: time and determinism, model fidelity, wildcard). Two guarantees were found twice and merged: `ltx-chain-links` (P1, P2) and `drain-left-record-taken-over` (P2, P3).
- **Investigation.** Four agents (I1 to I4) worked every open question; each evidence file has an Investigation Log.
- **Evaluation.** Four lenses evaluated the catalog (`evaluation/dst-fit.md`, `coverage-balance.md`, `implementability.md`, `wildcard.md`). `evaluation/synthesis.md` records every finding, its category and what was done with it.
- **Re-derivation and gap fill.** Claims that changed a status were re-derived independently (`/tmp/dstr/rederive-forward.md`, `rederive-eval.md`). Two gap-fill agents (G1, G2) added 20 properties. Both proposed `maintenance-phases-return`, which is merged.
- **Second evaluation.** `evaluation/gap-fill-review.md` reviewed the 20 gap-fill properties, and `/tmp/dstr/rederive-gap.md` re-derived its two load-bearing claims. It invalidated `runtime-stop-failed-contract`, split `recovery-surface-stale` out of `harness-copies-match-shell` (which is now a unit-level consistency test, not a differential), narrowed `mixed-ttl-fleet-safe` and `no-release-before-own-repair`, and fixed homes, excuses and planted bugs on most gap-fill entries (see `evaluation/synthesis.md`, "Second evaluation").
- **Imported from a parallel run.** With the user's approval, a parallel dst-research run at the same commit (https://ampcode.com/threads/T-01a2b8da-b569-7159-b94f-2456b8ef27d2) contributed its list-lag findings. `list-lag-contract` was split into `restore-sees-proven-tip` (P1), `no-fresh-claim-beside-ltx` (P2) and `restore-under-list-lag` (P2). Their scratch list-lag fault was rebuilt and re-run in this thread, and both safety properties fail under it (see the table below and `evaluation/synthesis.md`, "Imported from a parallel run").

**What the investigation and evaluation changed.**

- **Priorities.** `lease-delete-only-tombstone` rose to P1: fleet-posture leases start without a `log` field, which is what dead-node GC deletes (run). These fell to P3:
  - `held-cell-record-agrees` and `cell-op-reply-consumed`: every Dormant wake re-reads the record, and the traced overwrites dropped replies for epochs the core had already replaced;
  - `recovery-claim-exclusive`: the double-tail scenario is excluded by design;
  - `lease-renewal-cadence`: 870 renewals were replayed, the 7 late ones were all excused, so the check cannot fire unexcused today (run).
- **Homes that moved out of the core DST's copies of shell code.**
  - `forward-runs-once`: an integration test of `send_inner` and a system DST forwarding model, with the core DST clause kept as a model guard.
  - `preserve-keeps-clean-reload`: a unit test of `prune_stale_live` and the system DST, with the core DST keeping a counter.
  - `peer-auth-no-member-refused`: a unit test of `PeerAuth::verify`.
- **Corrected scope.**
  - `cell-op-reply-consumed` is meaningful only in the unvalidated build.
  - `core-state-bounded-by-live-work` dropped its tautological clauses; its value is per-cell map growth.
  - `takeover-within-bound` is nearly vacuous until a calm-window crash fault and per-node fault intervals exist.
  - `held-cell-record-agrees` is relabelled New.
  - `clock-envelope-enforced` gains a cheap first step that stops excusing 91 of 300 seeds (run).
- **Gap fills.** These added coverage gates and differentials, which the catalog had none of, plus properties for:
  - the maintenance ticker (#490);
  - own-log publication, the boot ladder and the all-node restart;
  - owner repair of a lost record;
  - alarm re-firing in the real shell;
  - bounded responses in the system DST;
  - the storage-failure classifier;
  - bucket request cost;
  - the ensemble copy count;
  - the real drain grace and deploy moves;
  - mixed-TTL fleets and permanent departures.

**The main themes.**

- **The bucket as the judged copy.** RPO=0 is a promise about the bucket, but both simulators judge it mostly through reads served by the owner. `bucket-restore-holds-acks`, `ltx-chain-links`, `opened-db-holds-acked`, `follower-ack-survives-crash`, `fleet-ack-backed-by-ensemble` and `paged-restore-matches-full` judge the durable copies directly.
- **Shell code that no DST runs, runs behind a stub, or runs as a hand copy.** The real peer tunnel, the preserve path, the wake collector (behind `UnpaginatedStore`), per-channel output holds, the maintenance ticker, cross-thread atomics, and the rules the core DST and the harness copy (`harness-copies-match-shell`). Many properties are blocked on a simulator gap more than on a check, so `Simulator gaps` is the most valuable section.
- **Clock excuses that are too broad.** Every leased release in a seed with any skew, step or suspend is excused, so the claimed skew < TTL/3 bound is never judged (`clock-envelope-enforced`). A VM suspend already lets a node route after its published expiry (`authority-on-current-wall`). A fleet with mixed TTLs breaks the lost-record hold by arithmetic (`mixed-ttl-fleet-safe`).
- **Listings as unproven evidence.** Restore, lost-record detection and the first-claim guard decide from a LIST with no expected answer. Under a scratch list-lag fault, restores lose acknowledged writes at 250 ms and fresh claims land beside LTX at 3 s (`restore-sees-proven-tip`, `no-fresh-claim-beside-ltx`, `restore-under-list-lag`).
- **Liveness at the scale the docs promise.** Today's liveness checks are coarse and post-heal. `takeover-within-bound`, `no-false-failure-when-quiet`, `drain-left-record-taken-over`, `memory-walkdown-terminates`, `maintenance-phases-return`, `boot-recovery-within-bound`, `client-op-bounded-response` and `departed-member-released` judge lease-scale bounds, wedges and false refusals.
- **Vacuity.** Many checks hang off branches no seed reaches, and several gap-fill checks judge the harness's own copies of shell rules. `sweep-reaches-judged-situations` turns those `NEVER` lines into a sweep gate.

### Properties that fail today

Each of these must land **watched** until its cause is fixed: `Checker::watch` in the core DST, or outside `ENFORCED` in `props.rs` in the system DST. A unit or integration test of a known bug lands as an ignored or expected-failure test. An enforced check that already fails would break every suite run. In the core DST a watched hit is recorded once per (kind, subject), so an enforced twin would bury new regressions under the known one.

| Slug | Evidence | How it should land |
|---|---|---|
| `forward-runs-once` | Traced path, re-derived independently: production `peer_tunnel::send_inner` (`crates/celld/main/peer_tunnel.rs:448-460`) re-sends a written `Bytes` request on any pooled-tunnel error (hyper's `IncompleteMessage` after the write), and the owner keeps no dedupe, so a handler can run twice. Neither DST runs this code, and it was not reproduced at runtime. | As an integration test of `send_inner`, expected to fail until the replay is limited to provably unsent requests; watched in the system DST once it forwards. The core DST clause guards only the copied policy and does not fail today. |
| `preserve-keeps-clean-reload` | Traced path in production, re-derived: `prune_stale_live` leaves an eviction snapshot listed, its `ensure!(remaining == keep)` fails, and `main.rs:5026-5030` abandons the marker. The core DST's deliberate copy of the bug abandons 34 of 178 preserve exits (29 by snapshot, 3 lease, 2 deadline; probe). | As a unit test of `prune_stale_live`, expected to fail until the fix. Fixing the shell will not clear the core DST's counts unless `Disk::prune_except` changes too. |
| `authority-on-current-wall` | Core DST trace, swarm seed 1: n1, VM-suspended for 7255 ms, grants 39 local routes on c3 at epoch 1 after its published expiry, while n0 holds c3 at epoch 2. An offline monitor over swarm 0..299 (156 seeds without steps, run) found 402 local routes past expiry in 7 seeds, 1 `FireAlarm` past expiry (seed 191) and 1 leased release past `expires − ttl/3` (seed 286). | Watched as `route-after-published-expiry` until the core or the docs change. The owner must first say whether monotonic-only authority is intended (`needs human input`). |
| `restore-sees-proven-tip` | Probe in this thread (the parallel run's scratch list-lag patch, rebuilt unvalidated outside the tree): lag 0 is identical to stock over swarm 0..200; foreign-only lag 250 ms fails 7 of 200 seeds (6 `lost-write`, 1 `stale-read`), 1000 ms 61 of 200, 3000 ms 203 of 400. Seed 152 traced: a rebalance release of c1 at epoch 4 applied at 17420, n1 claims epoch 5 (classed `took_over: true`) and restores at 17584 without 7 acknowledged writes. | As an opt-in core DST fault, off in CI sweeps, `known-failures.txt` and enforced suites, with its hits judged as watched (`restore-listing-behind` watched from the start), until a defence (an expected tip in `RestoreSpec`, or a GET past the listed tip) lands; it fails the enforced `lost-write`, `epoch-reused` and `two-writers` today. How much it matters depends on real cross-region LIST lag (`needs human input`). |
| `no-fresh-claim-beside-ltx` | Same probe, foreign-only lag 3 s over swarm 0..400: 4 seeds fail `epoch-reused` first (37, 61, 326, 370); seed 37: `t=3286 epoch-reused: n1 claimed c0 at epoch 1, but it already had epoch 1`. None at 250 ms or 1000 ms. | Under the same opt-in fault, judged as watched while it is on, until "never owned" is proven by something other than a LIST. Its planted bugs (a core `HideLtx` twin, `Mutation::OneListLostRecord` in the system DST) run without the lag, where the enforced `epoch-reused` must catch them. |

**Fails on the harness, not on celld.** `wake-obsolete-entries-collected` fails on today's system DST (alarms extra, seeds 1..7, 8 obsolete entries survive in 5 of 7 seeds, probe), but the cause is the harness stub `UnpaginatedStore`, not celld, so it is not marked `fails today`. It must land watched, after a paginated `SimStore`, and be re-swept before any hit is called a SUT bug.

**No longer `fails today`.** `core-state-bounded-by-live-work`'s evidence was the capacity-mark leak (swarm seed 11). The re-derivation showed that the existing watched `capacity-mark-leaked` already judges that leak, so the hit belongs to that check. The narrowed property's remaining value (op-keyed sets, per-cell growth) is by reading only.

**Expected to fail, not run.** These are not marked `fails today`:

- `mixed-ttl-fleet-safe`, by arithmetic over the hold and vouching windows;
- `lease-delete-only-tombstone`'s late-delete interleaving.

**Core bugs found during gap fill, outside any property.** The watched `alarm-not-due` (18 of 500 seeds) traces to two core decision bugs:

- seed 53: a staged observation overrides a newer completion (`lib.rs:3623-3625`);
- seed 49: an `Armed` timer survives a takeover restore that reported `alarm: None`.

The shell's due check masks both in production. The kind stays watched; the bugs are to be filed for the owner.

## Ownership and authority

How a node's core, its records in the bucket and the shell's conditional writes agree on who holds each cell.

### cas-outcome-matches-bucket — A conditional write the shell reports as not committed did not commit

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | New |
| **Property** | Every outcome of a claim, repair or lease CAS that the shell reports to the core as `Rejected` or not-committed was not applied in the bucket, and every outcome it reports as `Applied` was. |
| **Check** | **Always**, as a simulator monitor in the system DST (`crates/celld/sim/fleet/props.rs`, or a new `props/cas.rs`). For each completed op of process P on key K (`cells/*/own.json` or `nodes/*.json`), in the window [issue, completion], compare the core's outcome (`Fact::CasOwner` plus the `OwnerCasCompleted`, `OwnerRepaired` and `NodeLeaseCasCompleted` text in `Fact::Applied.detail`) with `SimStore`'s mutations from P's domain on K (`sim/io/store.rs:448-462`). `Rejected`/`NotCommitted` with an applied mutation, or `Applied` without one, is **cas-misreported**. `Ambiguous` is always allowed. `ReleaseOwner` is excluded (it maps every error to `Definite` by design, `actor.rs:374-385`; `held-cell-record-agrees` judges it). A simpler form is an SUT assertion in `put_cas` under `celld_internal_tests`. The core DST cannot hold it: it re-implements fates (`crates/sim/src/world/bucket.rs:242-287`). Pairing without a request id: a lease `Applied { etag }` matches the mutation with that `e_tag`; other lease outcomes match by (domain, key, [issue, completion]) restricted to the process's lifetime [boot, kill], because the store's domain is the node name and every incarnation of a node shares it (`fleet/node.rs:218`), because one lease write is in flight per process (`NodeAuthority::Writing`, `lib.rs:2638-2653`) and a conditional `SimStore` write applies only inside its own request (`store.rs:385-433`, never retried). The lease outcome is read from `Applied.detail`, the derived `Debug` of `NodeLeaseCasCompleted { op, result }` and `CasNodeLease { op, record }` (`core_audit.rs:178`); a structured `Fact` is recommended. The owner half needs a per-request tag on `Mutation` or the SUT-assertion form, because a cell's separate op slots (`lib.rs:1666-1676`) and `OperationDeadline` (`:2919-2944`) let same-domain windows on one `own.json` overlap. `drain/token.json` is out of scope: it is advisory and never reaches the core (`drain_token.rs:6-12, 121-128`). |
| **Scenario** | Reached today. `SimStore` returns `Generic` both for an unreachable store (not applied) and a lost response (applied) (`store.rs:400-445`); the shared baselines show `node-lease CAS ambiguous` 2084× unreachable and 9× response lost, `ownership CAS ambiguous` 25× and 11× (run, grep). No misreport is expected today. The lease `NotCommitted` (`Err(Definite)`) branch is unreachable without the planted bug: `SimStore` returns only `Generic`, `Precondition` or `AlreadyExists` to a conditional PUT (`store.rs:140-145, 497-510`), none of which `cas_write_did_not_commit` matches; "did not commit" appears 0 times in the baselines (grep). `SimStore` returns only `Generic`, `Precondition`, `AlreadyExists` and `NotFound`, so misclassifications of other backend error kinds cannot arise in the DST. Coverage: lost-response conditional writes that applied and were then classified, at least 5 per 100 fleet seeds. |
| **Planted bug** | A plumbing plant: after a lost-response lease write that applied, the readback reports `Rejected` when it finds the new etag instead of adopting it (`ownership_store.rs:1072-1081`). The classifier plants (`Error::Generic` added to `cas_write_did_not_commit`, `crates/celld/bucket.rs:244-262`, or to `is_clean_cas_rejection`, `:217`) are pure `matches!` functions and belong in a unit test. |
| **Why It Matters** | S42. The lease path skips its read-back on `NotCommitted` (`ownership_store.rs:1072-1081`), so a misreport desynchronises the core's etag: a fence on the next renewal, or authority believed lost while the record says held. `one-writer` and `epoch-reuse` catch only the consequence where a second writer appears. Found by P1. |

**Open Questions:**

- None.

### held-cell-record-agrees — A cell the core holds is named by its record

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New (shares the load-sample hook of `dormant-replica-open`): the checks it was said to extend compare the core's phase with open local databases (`released-open`, `dormant-replica-open`, `world/judges.rs:81-115`) or internal consistency (`State::validate`), and none compares holdings with the bucket's `owners`. |
| **Property** | While a node is authoritative and has no ownership op in flight for a cell, its core holds the cell Resident or Dormant at epoch E only if the bucket record names (this node, E); in a quiet fleet, a record that names an authoritative node is known to that node's core. |
| **Check** | **Always**, with a persistence filter, as a core DST monitor: a new `judge_holdings` in `crates/sim/src/world/judges.rs` on the 1 s load sample, comparing `State::ledger()` with the store's ghost `owners`. It needs the per-cell op kinds in the ledger (only `releasing` is exposed today). It fails when a mismatch lasts more than 2 samples with no `ReleaseOwner`/`CasOwner`/`RepairOwner`/`AdoptReleased` pending for the cell. Excused: a fenced or non-authoritative core, a lost-record fault on the cell, a declared loss. A weaker end-of-run form is possible in the system DST through `CoreView` handoff phases. |
| **Scenario** | Produced today: bucket lost responses (0.03 in half the core swarm seeds), rebalances, evictions and drains. An applied release whose reply fails arrives as `Err(Ambiguous)`, because the core DST never applies a `Definite` failure (`world/bucket.rs:255-256`). In swarm 70 (run), n2's `ReleaseOwner{c1, e1}` applied: n0 read the record blank and claimed e2, and n2 heard `Err(Ambiguous)` 15 s later, on a draining node. Swarm 30's `Err(Definite)` release did not apply (later reads show the record unchanged). Swarm 133 has the slot overwrite. Missing: the production pairing of a `Definite` failure with an applied release. Coverage: a non-draining Dormant cell over a record that no longer names it, at least 1 per 500 seeds with the `Err(Definite)`-after-apply driver. |
| **Planted bug** | `owner_released` keeps a cell Dormant on `Rejected` even while handing off (a core change, pinned by a unit test in `checks/`). A shell `Mutation` that always applies the release but answers `Err(Definite)` drives coverage. |
| **Why It Matters** | 317 of 346 known validated failures come from the per-cell slots, and the unvalidated mode judges none of their consequences. A Dormant cell over a blank record overcounts `owned_cells` and skews placement. Every wake path re-reads the record (by reading, `admit_or_queue_activation` → `begin_cold_route` → `ReadOwner`, `lib.rs:2080-2106`), so it does not serve a stale epoch. Production maps every release error to `Definite`, applied ones included (`crates/celld/actor.rs:376-384`), a pairing the core DST never generates; the `Err(Definite)`-after-apply coverage driver supplies it. Found by P2. Wildcard W4 (run): the unvalidated build trips no new check on the validated failures of swarm 0..299, so this is the first monitor to run unvalidated. |

**Open Questions:**

- Does a 500-seed core sweep reach a non-draining Dormant cell over a record that no longer names it, after an `Err(Ambiguous)` release? `(partial: reachable by reading through crates/sim/src/world/bucket.rs:258-262 and crates/logic/lib.rs:5193-5195; swarm 0..80 shows it only on a draining node, seed 70)`

### cell-op-reply-consumed — No indexed cell op has its reply dropped

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | Extends `State::validate` "indexed cell op … has no owning slot" and the watched `stale-op` (core DST): meaningful in the unvalidated mode only. In validated mode `State::validate` panics at the overwriting step, before any completion (swarm 133: `ReleaseOwner{op:182}` at t=8932, panic at t=9548 on `RuntimeStopped{op:223}`, re-derived), so there it dominates the check. Today's overwrite site is the eviction-stop release at `lib.rs:5363-5365`, whose guard (`:5362`) does not check `releasing`; `release_dormant` (`:6200-6212`) is guarded by `may_release`. |
| **Property** | When the shell delivers the completion of a `ReleaseOwner`, `CasOwner` or `RepairOwner` that the core still indexes, the core consumes it into the cell that issued it and never leaves the op orphaned. |
| **Check** | **Never**, as a contract check in the core DST, in `crates/sim/src/checks/contract.rs` next to `stale-op`, run in the unvalidated build (`cargo test --release`). At a step that delivers an op's completion (`OwnerReleased`, `OwnerCasCompleted`, `OwnerRepaired` only, never `TimerFired`, because `take_cell_op` deliberately leaves an entry when an expiry probes the wrong handler, `lib.rs:1812-1824`), it fails when the op is indexed in `cell_ops` both before and after the step. Ops a deadline consumed are no longer indexed (`expire_operation`, `lib.rs:2962-2990`). It needs a read-only `cell_ops` accessor in `State::ledger()` and a before-step snapshot (`core_asked`, `world.rs:853`, gets no ledger today). Excused: a fenced core, a dead process. Starts watched. |
| **Scenario** | Produced today: rebalance stops overlapping in-flight releases during store latency spikes, in the known `no owning slot` seeds (swarm 133 and 255, chaos 8, 13 and 19). The `cell_ops` ledger view is missing. Coverage: `ReleaseOwner`/`CasOwner`/`RepairOwner` completions delivered while another op holds the same cell's slot, at least 5 per 500 seeds. |
| **Planted bug** | Drop the `may_release()` guard from `release_dormant`'s callers (`lib.rs:6172, 6264`), so a second `ReleaseOwner` overwrites an in-flight slot; a core change, pinned by a unit test in `contract.rs` built without debug assertions. Today's real overwrite (`lib.rs:5363-5365`) already pins it in the unvalidated build. |
| **Why It Matters** | The overwrite leaks a `cell_ops` entry per occurrence, seen only by `State::validate`, which release builds compile out. In the five traced seeds the dropped reply concerned an epoch the core had already replaced through its own fresh read and claim (4 releases had not applied; chaos 8's had, harmlessly), so ownership did not diverge. Any divergence it could cause is judged by `held-cell-record-agrees`. The upstream fix `ea471ee` is not in this tree. Found by P2. |

**Open Questions:**

- Is the overwritten op's completion ever delivered in the unvalidated mode, so that the check has any hit at all?

### owner-repairs-lost-record — A live owner writes its lost record back within a third of a lease

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | New |
| **Property** | When a cell's ownership record is deleted while its owner is alive, holds the cell resident, and its lease vouches, the record names that owner at its held epoch again within ttl/3 + K. This is claimed at `docs/guarantees.md:112-121` and `:176-180` (V6); the path is `crates/logic/lost_record.rs:215-237`. |
| **Check** | **Eventually**, with two homes. The system DST: `sim/fleet/props.rs` lost-record branch (~146-190), from the `own.json` history and the lost-record fault time. The core DST: `world/judges.rs`, from the world bucket record history and the `lost_records` fault. Excused by an owner pause, a bucket partition or fault in the window, a lease that does not vouch, a release in flight, and no `ownership_proof` at the loss (or a proof dropped by a failed refresh) with no output since: the refresh covers every Resident cell that has a proof, idle or not, and skips only cells with none (`output_gate.rs:390-399, 442`). Eventually fits because the claim is a time bound. |
| **Scenario** | Produced: `LostRecordRepairedByOwner` in 21 of 100 system fleet-swarm seeds (run, coverage-balance); core `LostRecordRepairedByOwner` in 72 of 300 swarm seeds (run, gap review). No new fault is needed. Coverage: lost-record deletes under a live, vouching owner, judged without excuse, at least 1 per 10 seeds. |
| **Planted bug** | The ttl/12 background-read skip compares against the wrong timestamp, so a busy cell is never re-read. Or `own_record_lost` is skipped when `restoring` was set by a stale op. Peers then hold requests for a whole lease and repair past the gap. Safety checks stay green. (The earlier "`owner_repaired` never re-arms the read" plant had no code to change: nothing re-arms a read there, `lost_record.rs:251-253`.) |
| **Why It Matters** | A lost record on a healthy owner should cost at most a third of a lease. Without the owner's repair it becomes a full-lease outage for every peer-routed request. Gap fill: found by G2. |

**Open Questions:**

- Which K fits? Calibrate it from the probe-reaching seeds.

### no-release-before-own-repair — An owner that saw its record lost starts no release before its repair lands

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | While an owner's own repair of a record it saw lost is in flight, the owner issues no `ReleaseOwner` or handoff CAS for that cell (`docs/guarantees.md:119-121`). A release after the repair definitely failed is the designed behaviour: `owner_repaired` clears `restoring` "landed or not" (`lost_record.rs:240-253`), and `may_release`'s stated hazard is a restore that lands after a release (`lib.rs:535-541`). |
| **Check** | **Always**, as a core DST contract check in `checks/contract.rs`. Per (node, cell), set "repair in flight" at the owner's `RepairOwner`/restore effect and clear it at that op's completion; a release effect in between is a hit. Every release site checks `restoring` today (`lib.rs:5362, 6077, 6172, 6264`). A system DST twin reads the `own.json` history beside the shell's release log. Lands watched. |
| **Scenario** | The core DST produces lost records, bucket faults on the repair (`store_definite`, lost responses), and evictions and drains that release. Whether a release is attempted during an in-flight repair is not run. Coverage: releases attempted while an owner repair is in flight, at least 1 per 50 seeds. |
| **Planted bug** | Drop `restoring.is_none()` from `Cell::may_release`. |
| **Why It Matters** | A release racing an absent record can miss the record and leave the cell neither repaired nor released, so peers hold for a lease or repair it at a stale epoch. The docs promise this cannot start. Gap fill: found by G2. |

**Open Questions:**

- Does any core seed attempt a `ReleaseOwner` while an owner repair is in flight?
- Should `docs/guarantees.md:119-121` say "while its repair is in flight", since the code releases after a definite repair failure by design? `(needs human input)`

### mixed-ttl-fleet-safe — A fleet whose nodes use different lease TTLs keeps the lost-record repair safe

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | New; expected to fail by arithmetic (not run) |
| **Property** | When nodes run with different `CELLD_TTL_MS`, no serving owner that the newest LTX does not name answers on an ownership read from before a lost record's loss after a finder's past-gap repair has replaced its epoch, no acknowledged write is lost by the wrong-owner repair that follows, and no other enforced core property breaks. |
| **Check** | **Always**, in the core DST, judged by the existing enforced `answer-after-repair` (`checks/epochs.rs:105-134`), `stale-read`, `lost-write` and `two-writers` (and in the system DST by `bucket-restore-holds-acks`), under a new per-node TTL draw (`Config.node_ttl_ms`, read at `world/process.rs:49`). The draw comes from its own stream and is off by default, so trace hashes are unchanged; the system DST could later draw the same per node at `sim/fleet/node.rs:269`. A hit in a seed whose TTLs differ is **mixed-ttl-unsafe**. Clock excuses are computed with the releasing node's own TTL. Starts watched. |
| **Scenario** | Exists: the lost-record operator and a live owner serving (core swarm 0..299: `LostRecordHeld` in 36 seeds, `LostRecordRepaired` in 40; run). Missing: the per-node TTL draw (both DSTs use one TTL per run, `crates/sim/src/lib.rs:36, 610`). Traced (gap review): the hazard needs a serving node Y that the newest LTX does not name (it claimed since the last upload, `docs/guarantees.md:133-140`) and a finder F that reads the LTX uploader's lease dead. Y vouches on a pre-loss proof for its own ttl/2 and re-reads every ttl/3 (`output_gate.rs:329-411`, `types.rs:339-354`); F holds for its own ttl (`lost_record.rs:139-156`, `types.rs:359-361`); the lease record carries no TTL (`types.rs:206-222`). So any `ttl_F < ttl_Y/2` is unsafe once Y's refresh fails, and `ttl_F < ttl_Y/3` with a healthy bucket. A second consequence: Y's absent-guarded restore (`lost_record.rs:218-237`) loses to F's repair and Y resets (`output_gate.rs:470-474`), the wrong-owner loss of `docs/guarantees.md:172-184`, so in fleet durability Y's undrained acked writes are lost and `lost-write` fires too. Not run. Coverage: a past-gap repair by a finder with `ttl_F < ttl_Y/2` while a live Y not named by the newest LTX answers that cell within its ttl/2 of the loss, at least 5 per 300 seeds with the draw. |
| **Planted bug** | With uniform TTLs, `lost_record_hold_ms` returns `ttl_ms / 3` (a core change, pinned by a unit test in `checks/`). With the draw on, no plant is needed: the existing mixed-TTL arithmetic should fire. |
| **Why It Matters** | A config roll that changes the TTL uses the same per-node drain path as an upgrade, and every rolling note promises that "a mixed fleet serves" (`docs/README.md:548-633`). The v0.7.6 to v0.7.7 note (`:615-623`) already warns about this exact shape for a fixed hold. Nothing requires a uniform TTL, and validation accepts any value per node (wildcard W2). Gap fill: found by G1. |

**Open Questions:**

- Should `CELLD_TTL_MS` be documented as fleet-uniform, or should the lease record carry `ttl_ms` so that a finder holds for max(own, owner's)? Carried from wildcard W2; a human answer is likely needed.
- Is the window reachable at the core DST's bucket latencies for the (10 s, 2 s) pair, and how often is a live Y not named by the LTX at a past-gap repair?
- Should the same draw also judge the other cross-node constants, the member-fate grace `max(3·own_ttl, 20 s)` (`node_log.rs:4877`) and `ownership_margin_ms`?

### no-fresh-claim-beside-ltx — A lost owner record beside LTX is never claimed fresh, even when the listing lags

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | Extends `epoch-reused` (adds the list-lag fault on the lost-record read and the first-claim re-list, and a core planted bug for the lost-record path; `StaleEpoch` exercises neither); fails today (probe in this thread under the scratch list-lag fault, unvalidated, foreign-only 3 s: 4 of 400 swarm seeds fail `epoch-reused` first, seeds 37, 61, 326, 370; seed 37: `t=3286 epoch-reused: n1 claimed c0 at epoch 1, but it already had epoch 1`; none at 250 ms or 1000 ms) |
| **Property** | A cell whose bucket holds LTX is never claimed at epoch 1, whether or not its record is present and however far the listing lags (S7, `docs/guarantees.md:102-106`). |
| **Check** | **Never**, at the claim's apply, core DST: the existing enforced `epoch-reused` (`Checker::claim_applied`, `crates/sim/src/checks/epochs.rs:35-72`) keeps the cell's newest epoch across a lost record, so it judges this case at full strength, and `two-writers` follows. No new check is needed; what is missing is the fault and a planted bug in `world/lost_record.rs`. Because `epoch-reused` and `two-writers` are enforced and fail under the fault, the fault stays opt-in, out of CI sweeps and enforced suites until a defence lands, with hits under it judged as watched. Second step: the system DST, the same lag in `SimStore`, judged by `claim-over-lost-record`, `epoch-reuse` and `one-writer`. |
| **Scenario** | Missing fault: the list-lag fault of `restore-sees-proven-tip` on `read_owner`'s newest-LTX lookup and `claims_over_lost_record`'s re-list, at lags of seconds, plus the lost-record fault (half the swarm seeds). The cell's whole LTX must be younger than the lag at the reading node: in the parallel run, 11 of 25 lagged lost-record reads at 3 s saw no LTX, and 0 did at 250 ms. The fault's own selection (`lose_record`) keeps the true view. Coverage: lagged lost-record reads that saw no LTX while the bucket held some, at least 10 per 400 seeds at 3 s (`restore-under-list-lag`). |
| **Planted bug** | Core DST: a twin of the system DST's `HideLtx`: `claims_over_lost_record` always false, and `read_owner` answers a missing record beside LTX as `OwnerRead { result: Ok(None) }`; `epoch-reused` and `two-writers` must catch it in lost-record seeds without the lag. System DST: `Mutation::OneListLostRecord` (from `list-lag-contract`): `read_owner_for_core` drops its confirming re-read and its owner `head_with_meta`, trusting one LIST; with lag and `lost-record`, `claim-over-lost-record` and `epoch-regress` fire. |
| **Why It Matters** | Both defences are a LIST with no expected answer (`ownership_store.rs:580-582, 599-603` via `bucket.rs:1147-1158`; `actor.rs:319-338`). A missed loss starts an empty second lineage at epoch 1 inside the old `e1/` prefix: two writers in one epoch, and every acknowledged write hidden behind an empty database. Found by the parallel run's G1; the system-DST planted bug by this run's P1. |

**Open Questions:**

- How old can a cell's newest LTX be when a cross-region LIST still misses it? If real lag never reaches that age, this half of H1 is theoretical.
- Can a lagged `ltx_epochs` name a node other than the newest epoch's uploader, and does a repair past the gap then name it? (The parallel run's probe saw 14 stale-epoch reads, all with the same uploader; 0 of 202 repairs were misnamed.)
- Which evidence should prove "never owned" instead of a LIST (a HEAD of a deterministic `e1/` key, the wake retirement certificate, a record tombstone)?

## Durability and the LTX chain

Whether the bucket and the databases opened from it hold every acknowledged write, and whether the chain of LTX objects stays one consistent lineage under GC, compaction, recovery and listing lag.

### bucket-restore-holds-acks — At the end of a run, the bucket alone restores every acknowledged write

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P1 |
| **Status** | Extends `lost-write` (system DST, enforced): makes the bucket the judged copy, for every cell, including cells no client read after the damage. Also extends `gc-kept-epoch` (system DST, watched): GC's result is judged against a real restore instead of a two-epoch heuristic. |
| **Property** | After the healed phase, a restore from the bucket alone of each cell's current record yields a database holding every write a client saw acknowledged, except writes forgiven by a declared loss. |
| **Check** | **Always**, evaluated once at the end of the run, as a system DST monitor (`judge.rs`). It restores the chain production restores: `EpochChain::build` over every non-empty epoch (`ltx_repl.rs:2300-2339`), restored by `replica::restore_with_host_and_download_slots` at `TXID(0)` over an `object_store::memory::InMemory` copy of the final `SimStore` objects, with an inline `LtxHost`, so that nothing draws from the run's stream. It reads the host's append log from the result. A missing acknowledged value is **bucket-lost-ack**; a restore error is **bucket-unrestorable**. Excused: a `*.loss.json` declared after the ack, as for `declared-loss` (`judge.rs:114-122`). Without the `bundles` extra at first, in either posture: acked rows live only in bundles only when bundles run (`cell_host.rs:206`), and without them uploads are never paced (`ltx_repl.rs:4676-4680`). Trace hashes are unchanged. |
| **Scenario** | Reached today: with `compaction` and epoch GC, seed 0 has 780 L0 and 133 L1 puts and 361 LTX deletes, with L0 GC deleting in the owner's live epoch after the covering L1 (run). Paged restore is off in the system DST, so epoch GC's base decisions are trivial there. Coverage: cells restored at the end whose chain lost at least one object to L0 GC or epoch GC after an acknowledged write, at least 20 per 100 `compaction` seeds. |
| **Planted bug** | `Mutation::CompactionDropsLast`: the L1 compactor writes the pages of every input but the last, keeping the last input's `max_txid` and post-apply checksum (`crates/ltx/src/compactor.rs:150-180`); L0 GC then deletes the covered L0s. The `l0-*` checks pass; the revised content clause of `ltx-chain-links` also catches it at the L1 put; this audit fails (**bucket-lost-ack**). The restore itself fails only when a dropped page was newly committed (`replica.rs:959-973`). `DeleteUncoveredL0` is a second pin. |
| **Why It Matters** | RPO=0 (S2) is a statement about the bucket surviving every node's disk. Today the system DST judges it only through reads served mostly from the owner's local database, so GC, compaction and late uploads that damage the bucket after the last restore go unseen; every GC check is watched. Found by P1. The core DST already ends every run with a fresh node restoring every cell from the bucket alone, judged by `lost-write` at `replica_opened`, so the gap is the system DST's. |

**Open Questions:**

- With the `bundles` extra, which bundle rows count as the bucket's copy at the end of a run (the fold's selection by session, fenced generation and sealed epoch)? `(partial: no per-answer proof kind exists (judge.rs:27,41: an answer records only node and epoch); without bundles no excuse is needed; with bundles the overlay exists (crates/ltx/src/client/bundle.rs), but the row-selection rule is unsettled)`
- Does the restore path run outside moonpool's runtime (no `asyncrt` spawn, no provider clock), so the judge can call it after the world ends?

### ltx-chain-links — Every LTX chain in the bucket is one lineage

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P1 |
| **Status** | Extends `l0-deleted-uncovered` and `gc-kept-epoch` (system DST, watched): judges each delete against a decoded lineage instead of key ranges or a two-epoch heuristic, and adds put-time fork and content cross-level (L1 against L0) clauses that no check has. |
| **Property** | Within each cell epoch prefix, the live LTX objects form one lineage across levels: no two objects at one level cover one range with different decoded pages, every L1 equals the page merge of the L0s it covers, the L0 run has no hole a loss record does not cover, and no delete leaves the newest opened epoch without a contiguous cover of `[1, tip]`. |
| **Check** | **Always**, as a system DST monitor in `props.rs` next to `ltx-without-claim` (or `props/ltx_chain.rs`), over `mutations_with_bodies` (`store.rs:221`), decoding each object (the public `ltx::decode_file` and `decode_file_pages`, `crates/ltx/src/ltx.rs:400, 440`; `decode_file_with_pages` is `pub(crate)`; header txids and `commit`). Every celld LTX except the handoff snapshot is `HEADER_FLAG_NO_CHECKSUM` with zero pre-apply and post-apply checksums (`db.rs:1733-1747, 1036-1050`; `ltx_repl.rs:2234`; `replica_compactor.rs:245, 345`; `ltx.rs:216-218, 282-283`), so checksums cannot link. At each put: two objects at one level and range with different decoded pages or `commit` is **fork**; an L1 `[a,b]` whose pages differ from the merge of the history's L0 bodies over `[a..b]` is **l1-mismatch**. At each delete: the remaining live objects of the newest epoch with a TXID-1 opener must still cover `[1, tip]`. At the end: any **hole** above the lowest live L0 of each epoch. Starts watched. |
| **Scenario** | Produced today: fleet posture with attrition crashes and wipes, node-log takeover recovery, and `compaction` with epoch GC for L1 and L0 GC deletes (seed 0, run). Recovery uploads into a dead leader's epoch were reached in 6 of 8 fleet+epoch-GC+swarm seeds (16 puts; run). The hole-discard hint was reached in 0 of 100 seeds (run). Cross-epoch links need paged restore (off in the system DST, `cell_host.rs:208`); a paged marker can be linked only by txid and its `node_id` source epoch (`db.rs:1029-1053`), never by checksum. A late duplicate of an unconditional LTX put is not produced by either DST. Coverage: recovery uploads into another node's epoch, at least 50 per 100 fleet+swarm seeds, which needs a bucket coverage class for a put into another node's epoch. |
| **Planted bug** | Recovery starts the uploaded tail one batch late, or skips the hole discard at `node_log.rs:6429` (P2). `Mutation::CompactionDropsLast` (the L1 omits the last input's pages), which the content cross-level clause catches. P1's header-versus-trailer checksum mismatch is vacuous, because both checksums are 0 for no-checksum inputs. |
| **Why It Matters** | The node-log recovery history (`60092cd`, `a80567f`, `34b16da`, `99cf06b`, `efea4f5`, `d905896`, `c93b506`) is a series of hole-shape fixes. Today a broken chain is seen only if a client later reads that cell (`fork`, `lost-write`) or a restore wedges, and declared losses excuse it. Content damage that still links by metadata needs `bucket-restore-holds-acks`. Found by P1 and P2 independently. Restore checks only file checksums and txid contiguity (`replica.rs:776-791, 938-982`), so a same-range fork or a content-broken L1 restores silently, and a missing tail restores short silently. |

**Open Questions:**

- Are two same-range L0 objects from the owner and from a recoverer (or a retry) always equal page for page, so that the content-based fork clause has no false positives? `(partial: by reading, both upload the same shipped L0 bytes, merged by the same function; not checked against run data)`
- Does the L1 compactor ever take an older L1 as an input, so that the `l1-mismatch` reference merge must include it?

### opened-db-holds-acked — A runtime starts on a database that holds every acknowledged write

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | Extends `lost-write` (system DST, enforced): judges at every runtime start, including reused eviction snapshots, rather than at a later client read. |
| **Property** | When a runtime starts for cell c at epoch E, its database holds every write acknowledged at an epoch below E. |
| **Check** | **Always**, as a system DST monitor: the scripted host (`sim/io/cell_host.rs`) records its log at each successful `StartRuntime`, and `judge/checks.rs` compares it with the client acknowledgements that ended before the start. Excused as `lost-write` is: a covering loss record, or an unowned answer. It records a reuse flag for coverage. The host reads `sim_log` inside the same `on_disk` closure that opens the database, so no new disk operation or scheduling point changes trace hashes. |
| **Scenario** | Eviction or rebalance, then an attrition `KillKeepCache` crash (losing unsynced commits and the undir-fsynced rename), a restart, a re-claim and a snapshot reuse. The crash faults exist; the system DST runs no `Evict` or `Rebalance`, and whether moonpool's sector model leaves `db.evicted` behind the bucket is unverified. Reuse needs a claim over a record that still names this node at E-1 (`takeover: false`, `lib.rs:4346-4362`). A `.evicted` image is never ahead of the bucket: it is written only after a successful final durability barrier. Reuses are not counted, and with no `Evict` or `Rebalance` in the system DST probably none happens today (by reading, unconfirmed); a `hint!` at `reuse_local_snapshot`'s rename (`ltx_repl.rs:3735`) is needed. Coverage: a start that reused a local snapshot after a crash of the same machine, at least 5 per 100 fleet seeds. |
| **Planted bug** | `finish_remove_local` preserves the image even when the close failed (drop the `Err` arm, `ltx_repl.rs:3750-3763`), or `release` skips `final_durability_barrier` (`:3149-3160`). A reuse never catches up from the bucket by design (`if !reused && !fresh`, `ltx_repl.rs:2424-2426`), so the earlier plant (skip catching up after a reuse) names no existing code path. |
| **Why It Matters** | A runtime that opens short forks from the acknowledged history on its next write; today that is seen only if a later read covers both histories. The core DST's `lost-write` at `replica_opened` (`StaleSnapshot`) covers its model, but it cannot produce a stale local file. Found by P2. |

**Open Questions:**

- Does the system DST ever reuse a local snapshot, and does any reuse follow a crash or storage fault between the release and the reuse? `(partial: StopRuntime is reached and the scripted host releases on Rebase (cell_host.rs:706); neither the Rebase share nor a reuse is counted; needs a hint! at ltx_repl.rs:3735)`
- Can the WAL hold committed frames when `Db::close` drops the last connection, so that `finish_remove_local` deleting `-wal` after the rename (`ltx_repl.rs:3768-3788`) loses them? `(partial: by reading, close results are never observed (db.rs:2333-2337) and the -wal is deleted unconditionally; whether SQLite's close-time checkpoint can be skipped or fail on the sim VFS is not checked)`

### restore-sees-proven-tip — A restore never opens without a bucket-proven write because its listing lagged

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P1 |
| **Status** | Extends `lost-write` (adds a list-lag fault, which neither simulator has, so `lost-write` has never judged a restore whose LIST lagged; adds a watched cause classifier `restore-listing-behind` that also sees proven but unacknowledged tails); fails today (probe in this thread under a scratch list-lag fault, unvalidated, foreign-only: lag 0 identical to stock over swarm 0..200; 250 ms: 7 of 200 swarm seeds fail, 6 `lost-write` and 1 `stale-read`, seeds 11, 133, 152, 163, 173, 188, 194; 1000 ms: 61 of 200; 3000 ms: 203 of 400; seed 152 traced: a rebalance release of c1 at epoch 4 applied at 17420, then n1's claim at epoch 5 (classed `took_over: true`) and restore at 17584, which opened without 7 acknowledged writes) |
| **Property** | No database of a cell opens at epoch E+1 without a write acknowledged at an epoch ≤ E when the bucket's LIST lags its writes, as the multi-region Tigris deployment that `docs/guarantees.md:17-24` allows (GC off) does. |
| **Check** | **Always**, at the fact, core DST. Judge: the existing `lost-write` at `Checker::replica_opened` (`crates/sim/src/checks.rs:1155`, kind at `:1200`), with `stale-read` (`:1049`) for answers from the short database and `torn-restore`, `unrestorable`, `two-writers` for other shapes. New watched classifier `restore-listing-behind` in `checks.rs`, fed from `world/bucket.rs` `StoreReq::ReadChain`: the chain the SUT listed is shorter than `Store::chain_below` at the same instant; watched, because losing an unacknowledged write is allowed (`docs/guarantees.md:389-391`). Excuses: only `lost-write`'s own (declared loss, `leased-lost-write`). The fault fails enforced `lost-write`, `epoch-reused` and `two-writers` today, so it lands opt-in, out of CI sweeps, `known-failures.txt` and enforced suites until a defence lands, with its hits judged as watched. Second step: the system DST, the same lag in `SimStore`'s `list`, `list_with_offset` and `list_with_delimiter` (`crates/celld/sim/io/store.rs:664-693`), judged by `lost-write`, `fork` and `one-writer`; enforcing there under the lag needs a configuration-dependent list instead of the constant `props::ENFORCED` (`props.rs:26`, `judge.rs:212-218`). |
| **Scenario** | Missing fault: a LIST that lags writes, in the core DST's store (`crates/sim/src/store.rs`), as the scratch patch does: a per-prefix upload history and a lagged view in `walk`, `newest_ltx` and `used_since`, applied only to SUT listings (`ReadChain`, the lost-record read, the first-claim re-list), never to the oracle or to epoch GC's `list_epochs`; drawn per seed on its own salted stream, foreign-only (each node its own region), 100 ms to 3 s. Workload already sufficient (parallel run): over released records, 602 restores in 77 of 300 seeds come within 1 s of the source epoch's last proof. By reading, nothing but listings bounds the restore: the handoff (`HandoffRequest { cell, released_epoch }`, `actor.rs:702-706`) and `ActivationOptions` (`replication.rs:150-170`) carry no position, and a missed final object gives a contiguous short chain that restores without error. Per-object holes cannot be represented (the sim's prefix is one write list). Coverage: restores whose listing hid a proven upload, at least 5 per 200 seeds at 250 ms (`restore-under-list-lag`). |
| **Planted bug** | Fails today; the regression to catch after a fix. Fix A: `ReleaseOwner` records the proven position in `own.json`, `RestoreSpec` carries it (today `lib.rs:89-110` carries none), and the shell refuses or re-lists a shorter chain; the planted bug drops that expected-tip check. Fix B: after listing, the shell GETs the key past the listed tip; the planted bug skips the GET. Without the fault, `StaleRestore` (`store.rs:689`) shows the same outcome. |
| **Why It Matters** | Restore trusts one `list_with_delimiter` plus per-level `list_with_offset` and nothing else (`ltx_repl.rs:2301-2338`, `epochs.rs:55-112`), and an empty listing on a non-fresh claim opens an empty database (`ltx_repl.rs:2467, 2617`) (the parallel run's trace, by reading). The restored epoch's snapshot fences the missed writes out of every later chain, so the loss is permanent. The parallel run explains the exposure as releases restoring with no lease wait while takeovers wait a lease (their claim, by reading); seed 152's successor is classed a takeover although it follows a release. S41: the docs qualify multi-region buckets with GC off. Found by the parallel run's G1 and this run's P1 (`list-lag-contract`, merged here). |

**Open Questions:**

- How long does a cross-region LIST lag a write on a Tigris Global or Dual-region bucket, and does any other qualified store lag LIST? The vendor docs are the only source, and the answer decides this property's priority and the fault's range. `(needs human input)`
- Is a multi-region Tigris Global or Dual-region bucket a supported deployment at all, given that Tigris documents cross-region conditional writes as possibly evaluated against stale state and cross-region reads as eventual (tigrisdata.com/docs/buckets/locations), which breaks G:10-13, not only list-after-write? If it is not, G:21-24 should say so. If it is, a faithful fault also lags GETs and CAS preconditions across regions, and celld claims nothing there today. `(needs human input)`
- Is restore's reliance on list-after-write intended (then the docs must require it for restore too), or does restore need an expected tip?
- Should the fault be per node pair (region membership), since a successor in the donor's region sees its writes at once?
- Why is the successor's claim after an applied release classed `took_over: true` in seed 152, and do releases really restore with no lease wait while takeovers wait a lease (the parallel run's explanation, by reading)? `(partial: seed 152 traced in this thread: ReleaseOwner applied at 17420, n1's CasOwner{takeover: true} at 17541 and Restore{took_over: true} at 17584; the core code deciding takeover was not read)`

### restore-under-list-lag — Some restores and lost-record reads list while a lag hides a proven upload

| | |
|---|---|
| **Type** | Reachability |
| **Priority** | P2 |
| **Status** | New |
| **Property** | In at least k seeds per 2000 swarm seeds with the list-lag fault drawn, each of these happens at least once: a restore over a released record lists a chain shorter than the bucket held; a takeover restore does; a lost-record read or first-claim re-list sees no LTX while the bucket holds some; such a read reports an older newest epoch than the bucket holds. The safety checks that judge these situations are `lost-write`, `stale-read`, `epoch-reused`, `two-writers`, `torn-restore` and `unrestorable`, plus the watched `lost-handler-write`, `alarm-call-repeated`, `alarm-undiscoverable` and `epoch-restored-twice`. |
| **Check** | **Sometimes** (coverage), core DST. A counter in `crates/sim/src/checks.rs`, fed by `world/bucket.rs` (`ReadChain`: lagged chain against `Store::chain_below`) and `world/lost_record.rs` (lagged against true `newest_ltx_owner`), printed as `PROBE`-style lines. A thin-sweep gate in `tests/sim.rs` beside `every_fault_at_once_breaks_nothing_but_the_known_core_bugs`'s thresholds once the fault may run in the suite. Coverage, because the value is keeping the fault from going inert. |
| **Scenario** | Missing fault: the list-lag fault of `restore-sees-proven-tip`, drawn from roughly 100 ms to 10 s. Parallel run's counts: restore paths are reached at hundreds of ms (11 short restores in 200 seeds at 250 ms, 245 at 1000 ms); lost-record paths only at seconds (0 at 250 ms, 1 at 1000 ms, 25 in 400 seeds at 3 s, 96 at 10 s). This thread's runs reach paths 2 to 4 (`LOSTLAG` lines; seed 152's short takeover restore). Coverage: each of the four paths with the fault drawn, at least 10 per 2000 seeds. |
| **Planted bug** | The fault off, or lagging only the oracle's view: the counts drop to 0. |
| **Why It Matters** | Without it, a list-lag fault could be added, pass every sweep and test nothing: two of the four paths need lags ten times longer than the other two, and most lagged listings hide nothing. Found by the parallel run's G1. |

**Open Questions:**

- What k per 2000 seeds is reasonable? It needs a measuring sweep once the fault exists; the probe ran the fault in every seed.

### storage-fault-classified — Each injected storage fault gets the decision its class requires

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | Extends `liveness` and `kept-unreadable-base`: they judge recovery after a reset. This judges whether `is_io_failure` (`crates/celld/storage.rs:955-993`) reset for the right faults. |
| **Property** | An `IOERR_READ`/`IOERR_WRITE` on a cell's own database file, or `LostFrames`, leads to a reset before that file serves another output. A fault on another file, or a transient one, never discards the database by itself. |
| **Check** | **Always**, as a system DST differential against a fault ledger. The fault VFS (`sim/io/sqlite_fault.rs`) and moonpool's storage chaos record (file, op, code), and `hint!`/`Fact`s at the reset decision and at each output release are joined per cell. The DST check judges attribution (own file against another file) and `LostFrames`; the fault VFS already labels connection roles (`sqlite_fault.rs:11-12`). Always fits because it is a per-fault decision invariant. |
| **Scenario** | Produced: `StorageFailed` and `ResetOnStorageFailure` in 8 of 100 fleet-swarm seeds (run, coverage-balance). The fault VFS fails only `xRead`/`xWrite`. Simulator gaps: a per-file fault ledger; ENOSPC returned to celld. Coverage: classified faults, at least 1 per 20 seeds with the storage extra; at least 1 non-own-file fault per 100. |
| **Planted bug** | Remove the `LostFrames` arm, so a cell serves a database missing committed frames (catchable in the DST). The other plants, dropping the `IOERR_NOMEM` exclusion or classifying `SQLITE_FULL` as I/O, cannot be injected: the fault VFS returns only `SQLITE_IOERR_WRITE`, `SQLITE_IOERR_READ` and a paged fetch code (`sim/io/sqlite_fault.rs:7-11, 172, 184`). They move to a unit test of the pure `io_code`/`is_io_failure` functions (`storage.rs:986-990`). |
| **Why It Matters** | About 15 fixes landed here in 3 days (sut-analysis §4.5). A wrong reset costs a full restore on a healthy cell, and a missed one serves corrupt or lost local state. Gap fill: found by G2. |

**Open Questions:**

- Does moonpool's storage chaos ever return ENOSPC to celld?
- Can faults injected below the VFS be attributed to the cell's own file? `(partial: the fault VFS labels connection roles, sqlite_fault.rs:11-12; moonpool's storage chaos below it was not traced)`
- Should the Status be New rather than Extends, since `kept-unreadable-base` judges the core DST's copy of the classifier?

## Forwarding and output gating

What leaves a process: requests forwarded between nodes, and outputs released by the durability gate.

### forward-runs-once — A client request runs its handler at most once fleet-wide

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P1 |
| **Status** | New; fails today (traced path, re-derived independently in `/tmp/dstr/rederive-forward.md`, logged in the evidence file's Investigation Log: production `peer_tunnel::send_inner` (`crates/celld/main/peer_tunnel.rs:427-461`) re-sends a `Bytes` request on a fresh tunnel after any error from a pooled tunnel (`:448-460`), including hyper 1.11's `IncompleteMessage` after the request was written (`hyper-1.11.0/src/proto/h1/conn.rs:470-474, 501-505`); the owner keeps no dedupe by request id (`main.rs:1926-1995`, `2168-2195`), so the handler can run twice; not reproduced at runtime) |
| **Property** | The ingress re-sends a forwarded request only when the attempt provably never reached a handler, so no client operation is admitted to a handler on two processes. |
| **Check** | **Never**, with three homes. (1) An integration test of `send_inner` in `crates/celld`: a hyper server that reads the request, counts it and drops the connection before the response head; the test expects one handler run. A deterministic test covers the real code, which neither DST runs. (2) The system DST, once it forwards: a forwarding model that runs the real `peer_tunnel` (today `wire.rs:423, 465` follow a 307 instead), with moonpool's `RandomClose` on; the monitor keeps `op → first admitting process` from the owners' admission facts, and a second admission of one client op is **handler-ran-twice**. (3) The core DST monitor `Checker::handler_admitted(op, process)` at `run_handler` (`crates/sim/src/world/clients.rs:653`, `req.epoch = Some`): it judges only the core DST's copy of the retry policy (`Dispatcher::redispatch`, `crates/logic/routing.rs:44-58`, a five-arm match a unit test also covers), so it is a cheap watched guard of the model, not of production. Client-level resends use new ops (`liveness.rs:141-149`) and do not count. No excuse: R:509-513 and G:417-419 promise at most once outright. Lands watched until `send_inner` is fixed. |
| **Scenario** | Forwards are common in the core DST (639 forwarded and 8 bounced in swarm seed 1, run), but it never fails an attempt after the peer admitted it (`Bounce` has only `Stale` and `Unreachable`, `clients.rs:66-72, 380-397, 470-483`; `Attempt::Ambiguous` is never constructed). The core DST monitor has no false-positive path today (traced by implementability). Missing: a system DST forwarding path running `peer_tunnel` with mid-request connection closes; for the core copy, a forward that dies after admission, from its own stream, both as `Attempt::Ambiguous` and as the pooled-tunnel re-send. Coverage: forwards that failed after admission, at least 20 per 1000 seeds. |
| **Planted bug** | For the production guarantee, which fails today, the regression to catch once `send_inner` is fixed (for example by replaying only when hyper's `try_send_request` hands the request back unsent, `hyper-1.11.0/src/client/conn/http1.rs:237-266`): a replay after any pooled-tunnel error again. For the core copy: `Mutation::RetryAmbiguousForward` (the ingress maps an ambiguous failure to `Attempt::NeverConnected`, as `classify_remote_attempt`, `main.rs:345-361`, would on a mis-classified error), or `Mutation::AbortBouncesStale` (`abort_requests`, `clients.rs:595`, bounces an admitted request as `Stale`). |
| **Why It Matters** | A request executed twice is a doubled write or a repeated third-party effect (SUT analysis §7, impact #5). `RemoteRouteRetry::observe` resets the retry budget per route generation (`main.rs:403-418`), so every bounce must truly mean "nothing ran". `answered-twice` is per process; nothing judges handler runs across processes. Found by P1. Suspected, by reading: production may already break the promise below the modelled policy, because `send_inner` re-sends a forwarded fetch or RPC on a fresh tunnel when a pooled tunnel dies mid-request, and the owner keeps no dedupe by request id; neither DST runs this code. The abort path is safe: a peer answers 409 stale-route only before a handler runs (`crates/celld/main.rs:2073-2092, 2198-2206`). Wildcard W1 adds, by reading: if the owner died after admitting, the fresh `establish` fails as a connect error, `classify_remote_attempt` reads it as `NeverConnected`, and the ingress re-dispatches to the next owner, so the request can also run on two processes; the RPC path's own comment (`main.rs:1408-1410`) says such a retry must not happen. |

**Open Questions:**

- Does the double execution reproduce at runtime (the integration test above), and does hyper's server drop the owner's service future on every such break, so that the hang-up abort fires for DO fetches?

### streamed-chunk-gated — Each chunk and each later output of a request reveals only durable writes

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | Extends `read-before-durable` / `ack-before-durable` (core DST, enforced): adds requests with several outputs on one channel, writes after a released output, and the shell's one-held-ticket-per-channel contract. |
| **Property** | When a handler streams a response (a head, then chunks) or answers and then writes again, every chunk leaves only through its own `Release`, after a proof covering every write it can reveal, and in production order. |
| **Check** | **Always**, as a core DST monitor through `Checker::response_released` (`checks.rs:1086-1111`). A new workload in `world/clients.rs` (probability `stream_probability`, own stream): the handler releases a head, commits a write, then emits 1 to 3 chunks, each taken after the previous chunk's release. As in production (`crates/celld/js.rs:9097-9103`, `cell_dispatch.rs:48-67`), each chunk is its own gate request (`GateRequestAt`, then `OutputAt{new request, Channel::Response}`, the path `world/gates.rs` already drives for `fetch`). Its ticket carries `position` when the cell's committed position passed the handler's start sample (any writer), and `observed` otherwise (`js.rs:746-776`). A `storage.sync()` variant takes a `position` ticket on `Channel::Sync` even from a read-only handler (`js/storage_ops.rs:268-347`). Each chunk is judged by `read-before-durable`; a chunk without its own `Release` is **chunk-before-durable**, and **chunk-reordered** is judged only in a variant that takes chunk k+1's ticket while chunk k is still held (not production's order): the core must not release the later one first. In production's order the core cannot reorder, because the later ticket does not exist yet, so that form would judge only the simulated shell. |
| **Scenario** | Not produced today: handlers make at most one write, one `Fetch` and one `Response` (`clients.rs:653-712, 798-822`); the system DST's host answers once, and no DST runs `js.rs`'s per-channel holds. Missing operation: multi-output and write-after-output handlers. Coverage: requests with at least 2 released outputs on one channel and a write between them, at least 100 per 100 seeds. |
| **Planted bug** | `Mutation::StreamOneTicket`: the simulated shell tickets only the head and emits later chunks on the head's release, the bug the S15 comment describes (`types.rs:500-505`). Second pin: `Mutation::TwoTicketsOneKey`: the simulated shell sends two tickets on one `(request, channel)`. Validated mode panics in `validate_held` (`lib.rs:1361-1384`); by reading, unvalidated mode releases the newer output on the older barrier's proof (`crates/celld/actor.rs:2886-2892, 4039-4057`), and `read-before-durable` fires, so this pin runs in a release-mode test. A core-side pin for **chunk-reordered** is a release-ordering change in the gate (a core patch for evaluation). |
| **Why It Matters** | S15: the gate's promise covers streamed bodies, frames and TCP writes, not only the single response. `(request, channel)` uniqueness, on which `Release` routing depends (`types.rs:1460-1468`), is enforced only by `State::validate`, which release builds compile out. Found by P1. By reading, production never takes two tickets on one key: every egress ticket is a fresh core request, so the validate-only uniqueness is a latent hazard, not a current bug. The risky code is `js.rs`'s per-channel holds, which no DST runs; this property guards the core's half and needs a V8-backed test for the rest. |

**Open Questions:**

- Should the priority drop to P3, given that both pins are simulated-shell mutations and the new core path is a later position on one cell?

## Node log and followers

The fleet posture's node log: follower acknowledgements, recovery of a dead leader's log, and dead-node GC of the lease that carries the log.

### follower-ack-survives-crash — An append a follower acknowledged is on its disk after any crash short of a wipe

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P1 |
| **Status** | New |
| **Property** | When a follower process confirmed an append for (leader session, epoch) through end E, its store after any crash that keeps its disk holds that session's tail through E. |
| **Check** | **Always**, as a system DST monitor. The harness wire server for `/peer/log/append` (`sim/moonpool/wire.rs`) records each confirming answer (machine, session, epoch, end). When that machine's next process builds its `FollowerStore`, the judge hooks the store the boot itself loads (`node_boot::boot_node`) and compares its in-memory reload, without a second open through the node disk (which would add operations under storage chaos and change trace hashes); a tail short of a recorded end is **follower-ack-lost**. Excused: a wiped machine (moonpool kill cause `crash_and_wipe`), batches at or below the reloaded `base` (bucket-covered, removed by `remove_entries_below`, `node_log.rs:1917-1925`), and any (session, epoch) for which `log_tier::fragment_closed` holds on the leader's record version current at the kill (`log_tier.rs:353-360`; fragment GC, `node_log.rs:2040-2100`). The judge compares the reloaded `end` and the batches in `(base, end]`. A `state.json` read error that resets `sealed_to` is not judged: it also resets `fragment_epoch`, so the next append must pass `adopt` (`node_log.rs:1589-1608`). |
| **Scenario** | Fleet posture with the `storage` extra (failed syncs and writebacks, lost unsynced sectors and directory entries on a crash) and attrition `KillKeepCache` crashes; both exist. The recorder and the boot-time judge are new. Moonpool's storage chaos reaches the follower store: `FollowerStore` runs on `NodeDisk` over the provider (`node_disk.rs:1-16`, `node.rs:106`), and `SyncFailure`, `DirEntryLoss` (30 to 70 % per unsynced entry in swarm) and `CrashDamage` are unmasked. Coverage: a follower killed (not wiped) within 100 ms of confirming an append while a storage fault is active, at least 5 per 100 fleet+storage seeds. |
| **Planted bug** | Ignore a failed `sync_leader_directory` (`node_log.rs:1886-1902`), keeping `commit_ok`. Or skip the directory-chain sync when the leader's directory is in the "already fsynced" cache although this process re-created it (`:1204-1241`, a past bug shape). |
| **Why It Matters** | The fleet posture's RPO=0 rests on the ack-all rule (`node_log.rs:3679`; G:242-245). Today a lost acknowledged batch shows only as `lost-write` when the owner also dies and every other copy is gone. Storage-error classification had about 15 fixes in 3 days (SUT analysis §4.5). Found by P3. |

**Open Questions:**

- None.

### recovery-claim-exclusive — A log recoverer seals and declares loss only while its claim is current

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | The seal and every loss record that a recoverer R writes for a dead session S land inside R's tenure, judged by the store's apply order. The tenure runs from the version of S's lease record that names R as claimant to the next version that names another claimant or seals the log. Per-cell LTX puts by R after its tenure are reported as watched, not failed, because they are idempotent per txid. |
| **Check** | **Always**, over the history at the end of the run, as a system DST monitor in `props.rs`, extending the existing `recoverers` collection (`props.rs:295-299`) into tenure intervals per (S, R), ordered by the store's apply order and not by any clock. A seal or a `log/<S>.e<E>.loss.json` by R outside its tenure is **recovery-after-takeover**. A per-cell LTX put by R after its tenure is watched as `recovery-upload-after-takeover`: keys carry `[min, max]` of merged rows (`node_log.rs:4605-4625`), so two recoverers overlap under different keys with identical per-txid content. Progress checkpoints are not judged; they are hints written after successful uploads. |
| **Scenario** | A takeover needs the claimant's `claimed_ms` to be more than 30 s old on the contender's wall clock. The system DST pauses for at most 15 s, the last beat is at most 5 s before the stop, and steps are ±2 s, so staleness reaches about 22 s at most and the scenario is not produced today. The VM-suspend shape (wall time advances, the monotonic clock stops, so the claimant's next beat does not re-read) exists only in the core DST, whose recovery is a model. Missing fault: a pause or suspend of more than 30 s on a recovering node between its member loop and its loss write. Coverage: a recovery claim taken over from a live claimant, at least 3 per 100 seeds with that fault. The new long-pause fault must be recorded with its interval so the coverage counter can see it (implementability C1). |
| **Planted bug** | Drop the `recovery_claimed_by` check before the seal (`node_log.rs:5197-5200`), so a former claimant seals with the current token while its successor still uploads. Or `beat_claim` returns `Ok(())` when `refresh_recovery` is `None` (`node_log.rs:4709-4711`). |
| **Why It Matters** | The double-tail and fork scenario is excluded by design: per-cell uploads carry the single version of each txid, the loss record is create-only (`bucket.rs:1034-1035`, `node_log.rs:6386-6389`), and the seal is claim-checked (`node_log.rs:5186-5211`). What remains: `beat_claim` re-reads the claim and stops on a takeover only once 5 s of the claimant's monotonic time have passed (`node_log.rs:4697-4723`), and the create-only epoch loss record is written after the member loop with no claim re-check of its own (`node_log.rs:5040-5057`). A recoverer stalled in between can declare a loss that its successor disproves, and any loss record of the session licenses `discard_past_hole` (`node_log.rs:6407-6427`). The earlier reading (the CAS result dropped; two loss records) was wrong. Found by P2; P4 dropped its clock-step variant as the same guarantee. |

**Open Questions:**

- None.

### lease-delete-only-tombstone — Dead-node GC deletes only the tombstone it wrote

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P1 |
| **Status** | New |
| **Property** | A delete of `nodes/<n>.json` removes only the tombstone (`expires_ms: 0`) that the deleting node itself wrote, with no version in between, and never a live lease or a record that carries a log. |
| **Check** | **Always**, as a system DST monitor in the `nodes/` branch of `props.rs::check`. For each delete mutation of `nodes/<n>.json`, the version it removed must be a tombstone written by the same domain; otherwise **lease-deleted-live**, or **lease-log-erased** if the removed version had a `log` field. No excuses. |
| **Scenario** | Dead-node GC runs only with `alarms` (`wake.rs:258-262`). The delete was reached 0 times in the baselines, which run without `alarms`. With `alarms`: 11 deletes in 9 of 12 bucket-posture seeds, and 1 in 12 fleet-posture seeds (run). In the fleet posture every generation's first lease write has no `log` field (8 traced seeds: 42 generations, with a 10 ms to 7 s gap to the first log-bearing write; 3 died with no log; run), and `retire_dead_node` deletes exactly such records. A late delete needs `hang` (15 s) and a fast restart (0.5-3 s). Missing fault: a late duplicate of an unconditional delete, as production's `object_store` retries give (`bucket.rs:660-678`): `StoreFaults::duplicate_per_mille`, re-applying a lost-response request after 0 to 30 s, drawing nothing at rate 0 (P1). Coverage: a `nodes/<n>.json` delete, at least 5 per 100 seeds with `alarms`, and a duplicate delete landing after a newer generation's put, at least 1 per 100 seeds with `alarms` and the fault. |
| **Planted bug** | Primary: `retire_dead_node` deletes without tombstoning first, caught at every GC delete (11 deletes in 12 `alarms` seeds, run). Secondary: it deletes even when its tombstone CAS was rejected (`match put_cas { _ => delete }`), which fires only if a newer version landed between GC's read and its CAS, a rare `hang` interleaving. |
| **Why It Matters** | W4. `object_store` has no conditional delete, so a late delete can erase a successor generation's lease. `TakeoverGate` reads an absent record as "never fleet-acked" (`log_tier.rs:271-280`), which the code's own comment (`dead_node_gc.rs:369-381`) calls erasing an acked tail. `lease-tombstoned-live` judges only the tombstone's timing. Found by P2; P1 added the duplicate-delete fault. In the fleet posture a log-less dead record is deleted, so a late delete (`hang`: 15 to 30 s; production retry: within 30 s) can land after the next generation has activated its log (10 ms to 7 s), erase it, and make `TakeoverGate` read the absence as `BucketComplete`: a takeover that skips recovery of fleet-acked rows. Expected from reading; that final interleaving was not observed. |

**Open Questions:**

- None.

### maintenance-phases-return — Every node-log maintenance phase returns, and the ticker keeps ticking

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | New |
| **Property** | Each node-log maintenance phase (`maintain`, the dead-leader sweep, bundle GC, epoch GC, L0 GC) returns within its 60 s watchdog, and a live, unpartitioned process starts a maintenance pass at least once every 2 ticks (60 s). |
| **Check** | **Eventually**, as a system DST monitor with two parts. First, an SUT `hint!`/`Fact` under `celld_internal_tests` on the watchdog's `Err(_)` branch, "the ticker is blocked behind it (#490)" (`crates/celld/node_log.rs:6143-6159`, `:6152`), reported as **maintenance-blocked**. Second, a fleet monitor over per-node phase start and end times and a per-pass `hint!` at the loop head (`:6118`): a phase open for more than 60 s, or a gap between passes above 2 × `LOG_MAINTENANCE_TICK_MS` (`:3798`) for a process up, unpaused and unpartitioned for that long, is a hit. The clock starts at the phase or previous pass start. Excused: a pause, or a bucket partition overlapping the whole window. |
| **Scenario** | The loop runs in every posture (`node_log.rs:6112-6142`), about 3 ticks per run (`RUN_MS` 40 s plus 60 s heal, `sim/fleet.rs:53-57`). The `hang` (15 to 30 s bucket stalls, `sim/io/store.rs:283-305`) and `network` (black holes, slow pairs) extras exist, but neither stalls a call past 60 s unless the call lacks a timeout, so the check catches awaits without one. Runs last about 100 s and ticks are 30 s, so only passes starting by about t = 40 s can show a phase open for 60 s; the monitor counts passes judged. Missing: no unbounded stall of one bucket or peer call, and no `hint!` at the watchdog or the loop head. Coverage: maintenance passes started, at least 2 per node per seed, and a phase that ran more than 15 s and returned (a near miss), at least 5 per 100 seeds with `hang` and `network`. |
| **Planted bug** | `Mutation::MaintainPeerNoTimeout`: one peer call under `maintain` loses its timeout, so a moonpool black hole blocks the phase forever and every later GC phase stops on that node (G1). Or epoch GC awaits a store call with its `timeout` removed while `hang` holds it (G2). |
| **Why It Matters** | #490: on the 2026-08-28 fleet this loop "stopped mid-pass and never returned", and the watchdog observes it but does not cancel (`node_log.rs:6125-6133`). A blocked ticker silently stops epoch, bundle and L0 GC, the dead-leader sweep and log reopening. No check, property or row named it, and the `hang` extra had no property. Gap fill: found by G1 and G2 independently. |

**Open Questions:**

- Which awaits inside `maintain`, `sweep_dead_leaders` and the three GC phases have no timeout of their own?
- Is #490's root cause known, so that the plant can reproduce it?
- Do moonpool's black holes leave any peer call pending past 60 s, or does every peer client carry a deadline?

### own-log-publish-lands-when-healthy — With a healthy bucket, an own-log publication rides an applied lease write within 10 s

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | New |
| **Property** | After heal, with the bucket healthy and the node not paused, every `OwnLog::write` (the log-epoch open `node_log.rs:5598`, activation `:611`, graceful seal `:5363`) returns `Ok`. None hits the 10 s "treating this session as fenced" timeout (`node_log.rs:536-553`). |
| **Check** | **Eventually**, as a system DST fleet monitor over the healed phase. A `hint!`/`Fact` at the `bail!` records node, caller and time, and any record in the heal window is a hit. Excused by a pause, a bucket partition or a bucket fault in the 10 s window, and by a fence the bucket history confirms (a lease write by another node over this one). Eventually fits because the bound is the 10 s window. A tighter watched latency clause flags a publication that applies later than ttl/3 + K after the write, so a broken nudge (which still lands within about 3.3 s) is visible; writes that take more than 5 s count as near misses. |
| **Scenario** | Produced today: 2439 `NudgeNodeLease` events in 100 fleet-swarm seeds (run, coverage-balance). No new fault is needed. Simulator gap: no record of `OwnLog::write` outcomes. Coverage: `OwnLog::write` calls in the heal window, at least 1 per seed in fleet posture. |
| **Planted bug** | `OwnLog::write` waits for `applied seq > mine` instead of `>=` (`node_log.rs:541`). `seq` counts `set_own_log` calls, not renewals (`ownership_store.rs:1100-1105`), so the write waits for a later publication that a steady fleet never makes, and every write times out (traced). A no-op nudge is a second plant, caught only by the latency clause: the write then waits for the next regular renewal, at most ttl/3. |
| **Why It Matters** | A transient lease error becomes a node loss or a silently disabled fleet posture (sut-analysis §3.3 #3). A seal that is not durable turns a drain into a takeover recovery, as in drain seed 3. Gap fill: found by G2. |

**Open Questions:**

- Does an activation timeout retry on the next maintain tick, or leave the posture bucket for the session?
- Is a stale desired object, published by a later renewal after the timeout, ever sealed before the session dies?

### fleet-ack-backed-by-ensemble — A fleet ack credits only frames every ensemble member confirmed, with at least one follower other than the leader

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | Every fleet acknowledgement (credit of `shipped_seq`) credits only frames that every member of the shipping ensemble confirmed. The ensemble has at least one member, and the leader is never one of them (`docs/guarantees.md:284-299`, `node_log.rs:2511-2520`). |
| **Check** | **Always**, as a system DST monitor joining a recorder of follower append confirmations (per member, per sequence) with the bundle credit (`ltx_repl.rs:4815-4866`). A credit above the minimum confirmed end across members is a hit, and so is an ensemble that names the leader. A watched companion: with at least 3 live, undegraded nodes for 2 maintain ticks, the ensemble has 2 members. |
| **Scenario** | The system DST fleet posture produces it. Simulator gap: the follower-confirmation recorder (shared with follower-ack-survives-crash). Coverage: fleet credits judged, at least 100 per fleet seed; 2-member ensembles in at least 1 per 10 seeds. |
| **Planted bug** | A reconfiguration counts the leader as a member, or the round-bound ship loop credits on the first member's confirmation instead of all. Writes are then acknowledged on fewer copies than claimed, and no existing check sees it until a crash. (A `StreamWindow` watermark plant is unreachable: the window is built only when `CELLD_LOG_WINDOW` > 0, `node_log.rs:5625-5637`, and nothing under `crates/celld/sim` sets it.) |
| **Why It Matters** | The claim "3 copies, one follower suffices" (S26) is the durability posture's headline. An ack on one copy fewer turns a single-node loss into data loss. Gap fill: found by G2. |

**Open Questions:**

- Does the system DST keep 3 or more nodes live and undegraded long enough to judge the 2-member clause?

## Recovery, boot and membership

What a restarting, simultaneously restarting or permanently departed node does to its log, its lease and the cells it held.

### boot-recovery-within-bound — A restarted process installs its lease within a bound of its predecessor's expiry

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | New |
| **Property** | A process restarted while its predecessor's lease is live, or after it expired, installs its own lease within max(0, predecessor expiry − start) + one recovery round + K. It does not use up the 4-attempt ladder (`crates/celld/node_boot.rs:141-196`), and a recovery whose claimant went silent for more than 30 s is resumed by another process within 30 s + heartbeat + K (V12). |
| **Check** | **Eventually**, as a system DST fleet monitor. From the bucket history of `nodes/<n>.json` and each process start time, it judges `install − max(start, predecessor expiry)` per restart. Excused by an unhealed fault that keeps an old follower unreachable (the `max(3·ttl, 20 s)` hold, `node_log.rs:4877`), by a pause or bucket partition of the booting process, and by a wipe. Eventually fits because the guarantee is a time bound once its excuses lift. |
| **Scenario** | System DST attrition restarts in 0.5-15 s, below the 10 s TTL, so the live-predecessor path is reachable by reading. There is no probe at the fence recheck, so whether it is reached is unconfirmed. Simulator gaps: a `hint!` at the live-predecessor refusal; a pause longer than 30 s on a recovering node for V12 (as recovery-claim-exclusive); a core DST restart before TTL expiry (`world/faults.rs:334-348` always waits at least one TTL). Coverage: restarts against a live predecessor lease, at least 1 per 20 seeds; `LogRecoveryGaveUp` reached in a scripted run. |
| **Planted bug** | The fence recheck treats the node's own expired predecessor lease as live when its `generation` differs, so every attempt fails and the boot dies after the ladder. Or the backoff becomes ttl × 2^attempt. `liveness` stays green because `HEAL_MS` was sized to the ladder (`sim/fleet.rs:55-57`). |
| **Why It Matters** | Rolling restarts and crash loops are the operator's everyday path. A slow ladder is a node-length outage that no check bounds, and a wedged ladder is a boot loop. Gap fill: found by G2. |

**Open Questions:**

- Which K fits one recovery round with followers up? Calibrate it from start-to-install deltas.
- Does the system DST reach the live-predecessor refusal at all, before a hint exists?
- Does a give-up exit without installing a lease, and how is it reached in a scripted run?
- Is the bound wrong for a live predecessor, since `recover_predecessor` sleeps `ttl × attempt` after a refused attempt (`node_boot.rs:155-181`)?

### recovery-surface-stale — A recovered process stops refusing peer requests as recovering

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | Once a process's predecessor recovery has ended, no peer connection to it answers a `/peer/` request with 503 "predecessor recovery in progress". |
| **Check** | **Never**, as a system DST monitor at the harness's internal listener (`crates/celld/sim/fleet/node.rs:414-454`): a 503 "predecessor recovery in progress" from a process whose `recovered` flag is set is **recovery-surface-stale**. By reading, the harness snapshots `recovering` per connection at accept (`node.rs:440-442`) and never retires that connection, while `main` retires every recovery connection when recovery ends (`main.rs:3101-3103`). |
| **Scenario** | Fleet posture with attrition restarts exists. Coverage: a peer connection opened during a peer's recovery and used after it, at least 5 per 100 fleet seeds. |
| **Planted bug** | The harness keeps its per-connection snapshot (today's code) once it is fixed to retire recovery connections as `main` does. |
| **Why It Matters** | S34: the system DST runs its own copy of `main`'s seal-and-tail rule, and `simultaneous-restart-no-loss` relies on it. A stale refusal after recovery turns peer appends into failures in the harness only, masking or inventing outcomes. Split from `harness-copies-match-shell` at the second evaluation; found by G1. |

**Open Questions:**

- Does the system DST's peer client reuse a connection opened during a peer's recovery after that recovery ends?

### simultaneous-restart-no-loss — After an all-node crash without wipes, restarting every node at once declares no loss

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | When every node crashes at once with disks intact and all restart within 1 s of each other, the fleet declares no log loss, and every acknowledged write is served after heal. This is the operator docs' "start every node at once" advice (V11). |
| **Check** | **Never**, as a scripted run in `crates/celld/sim/fleet/scenarios.rs`: no `LOSS` line, and acked writes are read back after heal. A paired control with staggered restarts records, and does not judge, the documented ordered-restart loss. Never fits because the scenario is fixed and the bad event is a declared loss. |
| **Scenario** | Not produced: attrition never crashes every node together. Simulator gap: a scripted all-node crash and simultaneous restart. Coverage: one scripted run, plus all-node-down episodes in at least 1 per 100 swarm seeds if added to attrition. |
| **Planted bug** | A harness plant: the harness's internal router (`sim/fleet/node.rs:414-420`, its own copy of `main`'s listener) answers seal and tail only after `recovered`, the inverse of S34. Mutual recovery then waits out the hold and declares loss. Because the harness copies the rule, this judges production's `main.rs` listener only through `harness-copies-match-shell` (`recovery_allows`) and `recovery-surface-stale`. |
| **Why It Matters** | A full-fleet outage (power, a bad deploy) is the scenario where the documented recovery procedure must not lose acknowledged data or declare spurious loss. Gap fill: found by G2. |

**Open Questions:**

- In fleet posture with the bucket intact, does a declared loss forgive any real acked write, or is this liveness only?

### departed-member-released — After a node leaves for good, its cells, ensembles and lease are released within the production bound

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | Extends the core DST `audit` goals (`world/liveness.rs:62-64, 85-101`, which retire every machine and add a fresh node with goals due in `4·ttl + PROBE_WINDOW_MS`): adds a mid-run permanent departure of one node, and judges production's member-fate bound in the system DST; narrows the ensemble excuse of `takeover-within-bound`. |
| **Property** | Within max(3·ttl, 20 s) + one maintenance tick + 10 s of a node's permanent departure, every cell it owned is served by a live node, no live ensemble names it, and, with dead-node GC on, its lease is a tombstone or absent unless still folded or unsealed. |
| **Check** | **Eventually**, with the system DST as the primary home (`sim/fleet/props.rs`, with a probe request per cell), because the production member-fate rule (`crates/celld/node_log.rs:4877-4890`) runs only there; a core DST twin in `world/liveness.rs` judges the model. The clock starts at the departure: a crash or SIGTERM drawn with no restart, from its own stream. The bound is the production member-fate grace (`node_log.rs:4877`) plus the 30 s tick plus K. Excused: unhealed faults, and a declared loss for cells whose only copy was on the departed disk. Near misses resolved after half the bound are counted for coverage. The core fold model already has a retired signal (`world/node_log/fold.rs:50-53`, `undecided |= !m.retired`). |
| **Scenario** | Missing in both DSTs: scale-in (a node that never returns) and scale-out (a new id joining mid-run). Today every crash restarts (core `world/process.rs:128-133`; system `sweep.rs` attrition 1 to 15 s, the drain extra 0.5 to 3 s), and `Machine.retired` is set only in `World::audit` (`liveness.rs:85-101`). Dead-node GC (`dead_node_gc.rs:255-405`, any expired record is dead, `dead_node_reconciliation.rs:38-45`) therefore always races a restart and never reaches its steady state. Coverage: a calm-window departure with no restart, at least 10 per 100 seeds with the draw; a new-id join, at least 10 per 100. |
| **Planted bug** | Drop the `lease_long_dead` arm of the member-fate test (`node_log.rs:4877-4890`), so a lapsed member always counts as "may return" and recovery of its session waits forever. (The earlier core-side plant changed the simulator's fold model, not the SUT, and is dropped.) |
| **Why It Matters** | Elastic use is the documented pattern (`docs/README.md:383-460`: autoscaler, "Add nodes"). Today `takeover-within-bound`'s "until that member answers or is retired" excuse would cover a permanent wedge after a scale-in, and no check judges production's bound. Scale-out also gives the rebalance moves that the system DST never runs a realistic driver. Gap fill: found by G1. |

**Open Questions:**

- With 2 of 3 nodes left, which node runs dead-node GC for the departed one in the system DST?

## Lifecycle: drain, preserve and shutdown

Graceful stops: what a drained or preserving node leaves behind in the bucket, and what its replacement may reuse.

### drain-left-record-taken-over — A record a drained node leaves is served again within a bound

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P3 |
| **Status** | Extends `drain-left-record` / `drain-kept-record` (system DST, watched): replaces "a record remains", which is by design and traced benign in seeds 15 and 31, with "the cell stays unserved past a bound". |
| **Property** | After a drained node exits while a record still names it, some node successfully answers a client request for that cell within a lease-scale bound of the later of the exit and the heal. |
| **Check** | **Eventually**, bound 20 s (TTL plus restart), measured from the latest of the exit, the end of the last fault on the stopped node, and the end of the last fault on any node holding a recovery claim on its log, as a system DST monitor: `shutdown.rs::judge_stop` records (cell, node, epoch, exit time), and the end-of-run judge searches the client history for a successful answer within the bound; otherwise **drain-left-unserved**. Excused: no request for the cell in the window, an unhealed fault on every node, or a recovery of the stopped node's log still running under a fault on the recoverer's path to the bucket. |
| **Scenario** | Produced today: the `drain` extra plus failed proofs or restores before the SIGTERM; seeds 15, 31, 48, 52, 82 and 98 of fleet+swarm 0..100, and drain-only seed 3 with two left records from one stop (run). moonpool's `cut_pending_graces` kills stops still in their grace at the chaos end, so late stops are never judged. Drain-only seed 3 (run): the stop reported `sealed: true` but `nodes/n0.json` stayed log state `open`, so n2's takeover recovered n0's log under partitions for 16 s (22 073 to 38 106 ms), and `do:c1` and `do:c2` were unserved for 25.3 s. Side finding: `stop-unsealed` judges `Stop::sealed` (quiesce finished), not the bucket's log state, so a skipped seal passes it. Coverage: drained exits that leave a record naming the node, at least 3 per 100 `drain` seeds. Its excuses need fault intervals, which the system DST does not record (implementability C1). |
| **Planted bug** | The drain renews the lease once more with a long expiry before exiting, or the takeover path treats a drained node's sealed log as still recovering. |
| **Why It Matters** | About 13k of 100k seeds leave a record behind (`docs/testing.md:3058`). The harm is the per-cell outage, 20-40 s during chaos, which the post-heal `liveness` check never judges; over a rolling deploy it repeats per step. Found by P2 and P3 independently. |

**Open Questions:**

- Should the core re-activate and hand off, rather than leave, an `Inactive` cell whose record still names a draining node (restore to fold any tail, then the ordinary handoff proof)? A blind release is unsafe in the fleet posture. `(needs human input)`
- Should the priority rise to P2, since a 25 s per-cell outage repeated at each rollout step is a path the sweep already reaches?

### drain-token-released-by-stop — A graceful stop leaves no live drain-token claim of its own behind

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | New |
| **Property** | When a SIGTERMed process ends, by its own exit or its own deadline, `drain/token.json` does not name it with an unexpired claim, unless the release CAS met a bucket fault. |
| **Check** | **Always**, as a system DST monitor in `sim/fleet/shutdown.rs` `judge_stop`; a stop killed during its grace is judged from moonpool's kill event (`audit.rs` `Kills`). Once the process has ended, a token with `node == self` and `expires_ms > end` by world time is **drain-token-left**. Excused: a release met by a bucket partition, `unavailable` or `lost_response` (the TTL is then the designed bound), attrition crashes, a superseding claim. A companion count `stop-cut-by-chaos-end` tracks stops moonpool cut before their own deadline, a harness artifact to drive to 0. `stop-cut-by-chaos-end` is about 1 stop in 5 today; fix it with a longer chaos window for drain runs (stops at `RUN_MS − total_ms` leave no room in a 40 s run with a 40 s deadline), or judge cut stops from `Kills` as crashes. |
| **Scenario** | The `drain` extra with bucket faults near the end of a drain exists. Simulator gap: moonpool's `cut_pending_graces` force-kills every graceful reboot still in its grace at the 40 s chaos end, while stops are drawn at 4 to 34 s (probe, fleet `drain` seeds 0..19: 5 of 26 stops, in 4 seeds, were killed at 40 000 ms with `grace_period_expired`, and each of the 4 seeds kept the token claimed with no release and no finding). moonpool cuts deliberately (`938edf5e`, documented in its book); the harness, written later against that rev, did not intend it, and its comment at `faults.rs:157-161` is wrong. Coverage: a donor reaches its handoff deadline holding the token, at least 3 per 100 `drain` seeds. The partition and `unavailable` excuses need fault intervals and a log of failed store requests, which the system DST lacks (implementability C1, C2). |
| **Planted bug** | `reserve_ms = 0` in `ShutdownDrain::new` (`shutdown_drain.rs:52-60`), the behaviour its comment says was fixed, so a deadline-cut donor exits before the release CAS. Or `release_token` returns early when the drain did not complete. |
| **Why It Matters** | A token left by a stop blocks every later rollout step for its 120 s TTL (`shutdown_drain.rs:52-57`), turning a rolling deploy into rollout recovery. `drain-token-overlap` and `donors-overlap` judge only overlap. Found by P3. |

**Open Questions:**

- None.

### preserve-resume-after-claim — The real shell resumes a preserved database only after its own claim of the next epoch applied

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P1 |
| **Status** | Extends `resumed-superseded` (core DST, watched, no planted bug): runs the real `clean_reload.rs`, `prepare_clean_reload`, `close_activations_for_reload` and `prune_stale_live`, and judges claim-before-resume on the real bucket history. Also strengthens `one-writer` and `runtime-without-claim` (system DST), which ignore the resume's timing and the claiming process. |
| **Property** | A process that boots from a clean-reload marker starts a runtime on its predecessor's database only at an epoch above the predecessor's, after an `own.json` write by this process naming it at that epoch applied, and the reused file holds nothing past what the predecessor proved. |
| **Check** | **Always**, as a system DST monitor: at each `Fact::StartRuntime` on the resume path, look in the bucket history for this process's applied claim at that epoch before the start; the store's domain is the node name, so "this process" is the domain restricted to the replacement's lifetime from its boot, and "on the resume path" needs a flag on `Fact::StartRuntime` (it carries only `in_place`, `core_audit.rs:87-91`). Failures are **resume-unclaimed**, and **resume-unproven-file** when the reused file exceeds the old epoch's LTX. No excuses: the claim orders the resume and any takeover whatever the clocks say. The second clause judges the database opened at E+1, which the replacement renames from the predecessor's live E file (closed in place, `ltx_repl.rs:4043-4075`, renamed at `:3720-3741`), or from an older `E.evicted` or `E.hibernated` when no live E file exists. |
| **Scenario** | Simulator gap: a `preserve` extra in the system DST that sends `BeginPreserve` as `main.rs:4703` does, mirrors `main`'s prepare and marker write, and boots the replacement with the cache kept; every system run shows `NEVER event: BeginPreserve`. It must draw nothing while off. Faults: a pause or bucket partition long enough for a takeover (TTL 10 s) and clock steps exist. The preserve twin of `drain_and_seal` must mirror `main.rs` in order: `BeginPreserve` and `drain.preserve()` (no token claim); poll until `activating == 0`, `evicting == 0` and the shell is drained; `release_token`; flush; `quiesce_and_seal_within` (the seal comes before the prepare); `prepare_clean_reload`; `app.healthy()`; `write_clean_reload_marker`; `shutdown_local_within`. The resume branch needs the predecessor's lease to be live by the replacement's wall clock (`lib.rs:2806-2812`); the sim's 0.5-3 s supervisor restart usually meets that, so the extra should also draw a delay or a clock step beyond the lease to cover `confirm_local`. Coverage: a takeover lands between the predecessor's exit and the replacement's claim, at least 3 per 100 preserve seeds. |
| **Planted bug** | Revert `f3ac9a0`: resume at the predecessor's epoch when `ReadLocalCells` reports the cell, before `CasOwner` applies. Or drop `close_activations_for_reload` (`1bdbe50`), so a restore in flight at the preserve leaves a file the replacement reuses. |
| **Why It Matters** | S6 is a headline one-writer guarantee. Both fixes (`f3ac9a0`: swarm 502 and 2457 served superseded epochs and acknowledged writes a takeover lost; `1bdbe50`: inferred, "no simulator run shows it") are in shell code no DST runs. In core seeds 0..300, 108 seeds ran 183 preserves, but `ResumeSuperseded` was taken 0 times in 200 seeds. Found by P3. |

**Open Questions:**

- None.

### preserve-keeps-clean-reload — A preserve on a healthy node ends in a clean reload that its replacement uses

| | |
|---|---|
| **Type** | Reachability |
| **Priority** | P3 |
| **Status** | New; fails today (traced path in production, re-derived: `prune_stale_live` (`crates/celld/ltx_repl.rs:4140-4170`) never deletes an eviction snapshot outside `keep` but `local_cells` (`:4080-4115`) still lists it, so `ensure!(remaining == keep)` fails, `prepare_clean_reload` (`runtime.rs:1136`) returns the error and `main.rs:5026-5030` logs `clean_reload_abandoned` with no marker. The core DST's copy of the bug (`Disk::prune_except`, `crates/sim/src/world/replicator.rs:50-56`) abandons 34 of 178 preserve exits in swarm 0..299, 29 because of a snapshot (probe); by reading, production has a second abandon path, a paged resident cell) |
| **Property** | A preserve that drained, whose node was authoritative at exit and had uploaded every prepared cell, writes its marker even when the node holds eviction snapshots, and the replacement resumes from it. |
| **Check** | **Always-if-reached**, with three homes. (1) A unit test of `prune_stale_live` in `crates/celld`: a directory holding a `.evicted` or `.hibernated` file outside `keep` keeps the marker; the abandon decision is a pure function of a listing and a keep set, so this covers the bug and its regression. (2) The system DST, once it has the preserve extra: a marker dropped on a healthy preserve is **clean-reload-abandoned**, naming its cause (snapshot, unprunable file, paged cell); a lost lease and the shutdown deadline are excused. (3) The core DST keeps only the **sometimes** counter (a preserve on a snapshot-holding node, and its resume), because its abandon decision is the simulator's deliberate copy of the bug: fixing `crates/celld` will not clear the core DST's hits unless `prune_except` and `World::exit` change too. |
| **Scenario** | Core DST: operator preserves, evictions and rebalances exist. System DST: needs the preserve extra and an eviction source, because it runs no `Evict` or `Rebalance`. Core DST abandons today: 29 snapshot, 3 lease, 2 deadline per 178 preserves (seeds 0..299). The core DST's `World::exit` must also model the paged-cell discard (`crates/celld/ltx_repl.rs:4054-4057`) before the check is enforced. Coverage: a preserve on a node holding an eviction snapshot, at least 5 per 100 seeds with preserves. |
| **Planted bug** | It fails today. After the fix, the regression is `prune_stale_live` counting a `.hibernated` or `.evicted` file outside `keep` as unexpected again, caught by the unit test. |
| **Why It Matters** | On any node that ever evicted to a snapshot, every preserve silently becomes a full cold restore from the bucket, so restart latency and bucket reads grow with the working set, defeating preserve. No check fails today. Found by P3. |

**Open Questions:**

- Is a paged resident cell meant to abandon the whole clean reload, or should `prepare_clean_reload` drop it from `keep` once `close_for_reload` discards its file? `(partial: by reading, the comment at ltx_repl.rs:4049-4053 intends the successor to page the cell in again, which implies the marker should survive; not run, and no owner statement)`

### grace-work-not-cut — The real shutdown drain lets work admitted before SIGTERM finish within its grace

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | New; the system-DST twin of `work-cut-early` (core DST, watched, `CutWorkEarly`). It judges the real `shutdown_drain.rs` and the real `Actor` cancellation, not the simulated shell's copy of the grace. |
| **Property** | On a node stopping with grace G, no `waitUntil` work spawned before SIGTERM, which would settle before SIGTERM + G, is cut by its cell's runtime stop before it settles. A cut of longer work lands no earlier than SIGTERM + G. |
| **Check** | **Never**, as a system DST monitor. The scripted host (`sim/io/cell_host.rs:381-392`) records, per cell and process, each `waitUntil` spawn and settle time and each runtime stop. The drain extra (`sim/fleet/faults.rs:157-186`) records SIGTERM's monotonic time. A stop at s with an unsettled pre-SIGTERM task, where s < SIGTERM + G and the task settles before SIGTERM + G, is **grace-work-cut**. Excused: a fence, a lost lease, the handoff deadline (`ShutdownDrain::handoff_deadline_ms`), and moonpool's `grace_period_expired` cut. Never fits because each stop is a discrete event that either cut early or did not. |
| **Scenario** | `drain,grace` exists. In seeds 0..9 (run) `DrainGrace` was scheduled in 6 seeds and fired in 1, and `DrainGraceCancelled` was 0, because `WAIT_UNTIL_MS` = 1 s is below the 2 s minimum grace by design. Missing: a `waitUntil` length draw that sometimes exceeds G, from its own stream, to reach the cancel branch and its lower bound. Coverage: a drain whose grace ends with `waitUntil` work running, at least 5 per 100 `grace` seeds. |
| **Planted bug** | `Mutation::GraceFromHandOff`: `grace_end = now` in `ShutdownDrain::hand_off` (`crates/celld/shutdown_drain.rs:205`). The core's `ReleaseAll` then gets a grace of 0, and `end_drain_grace` (`crates/logic/lib.rs:5965-5980`) cancels at once. |
| **Why It Matters** | S59 ("drain lets running work finish for its grace") is judged today only against the core DST's copy of the grace. The real computation in `hand_off` (grace counted from the stop signal, the pre-drain spending part of it) runs only in the system DST, where no check looks at it. A rolling restart is the documented upgrade flow. Gap fill: found by G1. |

**Open Questions:**

- Does the scripted host's `EventSettled` reach the core as activity (`is_active`) as production's `js.rs` does? By reading, the real `EventSettled` from the dispatcher is passed in (`cell_host.rs:375, 907`); the activity accounting it drives was not traced.

### deploy-moves-by-max-age — Every resident cell runs a deploy's generation within its maximum age

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | Extends `deploy-stuck` (core DST, watched, unpinned, 0 of 300 swarm seeds, run): judges deploys that start during faults, net of the faults' own duration, adds a planted bug and a coverage requirement. |
| **Property** | Within `max_age_ms` + 10 s of a process taking `GenerationChanged`, every cell published on it runs a generation at least the deploy's, unless a newer deploy, a shutdown, a fence or a condemned heap intervenes. |
| **Check** | **Eventually**, in the core DST, extending `judge_deploy` (`crates/sim/src/world/judges.rs:329-350`). The clock starts at `GenerationChanged` (`world/operator.rs:153-183`) and restarts at the end of any fault touching the process or its cells' bucket ops, instead of skipping every deploy not started in a settled fleet. The bound is `max_age_ms + DEPLOY_SLACK_MS`. Excused: a newer deploy, shutdown, fence, and a condemned heap (judged by `condemned-heap-kept`). |
| **Scenario** | Produced today in the core DST: `resident -> swapping` 129 of 300 seeds, `SwapAtIdlePoint` 76, `SwapRestartFailed` 36, `SwapStopWhileDraining` 1 (run). The system DST never deploys (`GenerationChanged`, `Swap*` and `swapping` are `NEVER`; run). Missing: a counter of judged deploys, and a cell kept busy past `max_age_ms` so that the forced path (`forced_by_age`, `crates/logic/lib.rs:5623-5628`) is needed. Coverage: judged deploys whose move was forced by age rather than taken at an idle point, at least 10 per 300 seeds. |
| **Planted bug** | Drop `forced_by_age` from the stale filter at `lib.rs:5623-5640`, so only idle-point swaps happen (a core change, pinned by a unit test in `checks/`). For the system DST, once it deploys: the shell never forwards `GenerationChanged` after publishing a deploy. |
| **Why It Matters** | V23: a deploy is the most frequent operator action, and a forced `Swap` restarts a runtime at the same epoch (`types.rs:1522-1528`). `e469aa7` (a swap stop on a draining node) is past history in the slot cluster. `deploy-stuck` has no plant and is judged only for quiet-fleet deploys, so it proves nothing today. `work-cut-early` bounds the move from the other side, a move that comes too early. Gap fill: found by G1. |

**Open Questions:**

- How many deploys per 300 seeds are judged at all under the `settled()` gating?
- Should the system DST get a deploy extra, the only place the real swap stop and restart would run?

## Alarms and wake

The bucket's wake entries that let a dormant cell's alarm fire, and their cleanup.

### wake-obsolete-entries-collected — A wake entry its cell's retirement record retires is deleted within a few cleanup passes

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | New; fails on today's harness, not on celld (system DST probe, `alarms` extra, seeds 1..7, traced: 8 obsolete entries survive to the end in 5 of 7 seeds, each re-hinted every 5 s by every node; the cause is the harness, `Bucket::with_stores` installs `UnpaginatedStore`, so every `Collector::pass` fails) |
| **Property** | Once a cell's `wake/retired/<cell>.json` retires an entry identity, the entry is deleted from `wake/entries/…` within a bounded number of cleanup passes. |
| **Check** | **Eventually**, as a system DST monitor in `sim/fleet/props.rs`, judged at the end of the healed phase from the bucket history with bodies. For each cell, take the last retirement record version that landed at least (ceil(N_max / 128) + 2) × `WAKER_TICK_MS` before the end, with N_max the largest `wake/entries/` count in the run (3 ticks in today's sim, so the earlier 4 still holds there); every `wake/entries/<minute>/<cell>/<id>` alive at the end that `Retirement::retires(id)` is **wake-entry-uncollected**. Excused while every node is still partitioned or a `hang` stall is in effect. The collector is a backstop with no deadline of its own, so eventually fits. |
| **Scenario** | The `alarms` extra exists. Needs a paginated `SimStore` listing with a small per-seed page size and opaque tokens; without it the collector half of `wake::run_periodic` never runs and the check fails on the stub. `wake_format::ensure_ready` should run at boot once paging works. `UnpaginatedStore` is not deliberate (its premise went stale in v0.5.0), and the fix can live in `Bucket::with_stores`, whose only caller is the sim. Obsolete entries come mostly from epoch changes: a process that put an entry ended before its retirement (7 of 8 in seeds 1..7). Coverage: an obsolete entry exists for at least 2 ticks before a collector delete removes it, at least 10 per 50 `alarms` seeds, counting entries orphaned by an epoch change. |
| **Planted bug** | Once paging works: the collector's cursor never wraps after the last page (`Collector::pass` keeps a `None` token as "done"), or its `record.retires(entry.id)` comparison is flipped. |
| **Why It Matters** | The design names LIST as "the complete inventory after overflow, cancellation, lost responses, or restart" (`logic/wake.rs:106-108`). Without it `wake/` grows without bound and every due scan re-hints the cell of each obsolete entry forever, waking dormant cells every 60 s tick in production. The real collector (`wake.rs:566-640`) is run by no DST today. Found by P3. |

**Open Questions:**

- What collection delay is acceptable in production, where one collector lap takes `ceil(N / 128)` ticks of 60 s? `(needs human input)`

### wake-delete-retired-only — A node deletes a wake entry only after its cell's retirement record retires it

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | New |
| **Property** | Every delete of `wake/entries/<minute>/<cell>/<id>` applies while the cell's current retirement record retires `id`. |
| **Check** | **Always**, as a system DST monitor in `sim/fleet/props.rs` over the bucket history with bodies: at each wake-entry delete, take the `wake/retired/<cell>.json` version current at that instant and evaluate `Retirement{id, at_ms}.retires(id_deleted)` (`logic/wake.rs:101-103`). A failure is **wake-delete-unretired**. No excuses: both delete paths publish or read the record before deleting, and the record only rises by CAS. Each delete is judged against the record version current when the delete applied, not when it was issued. Only `wake.rs:469` and `:620` delete `wake/entries/`, and an id's epoch makes a cross-owner republish of the same id impossible. |
| **Scenario** | The `alarms` extra with crashes and moves exists, and the eager path (`maintain`, `wake.rs:407-479`) already deletes 20 to 125 entries per seed (probe, seeds 1..7). The collector path needs the paginated `SimStore`. Making an unretired delete matter needs armed alarms on cells that go dormant, which needs eviction or rebalance moves the system DST does not run. Coverage: wake-entry deletes by the collector path, at least 10 per 50 `alarms` seeds, and deletes of an armed cell's entry while the cell is dormant, at least 5 per 100 `alarms` seeds. |
| **Planted bug** | `maintain` collects `take_retired` with an inclusive bound, or `retires` ignores `at_ms` (`candidate <= id`), so the armed alarm's own entry is deleted right after its retirement record and a dormant cell never wakes for it. |
| **Why It Matters** | An alarm whose wake entry is gone never fires for a dormant cell: the at-least-once guarantee broken silently (S50, S52, V17). Today the system DST sees it only through `alarm-lost` (watched, 30 s slack, final read only); the core DST's `alarm-undiscoverable` (`CollectUnretired`) judges a re-implemented collector. Found by P3. |

**Open Questions:**

- None.

### alarm-consumption-not-repeated — A consumed alarm installation's handler never runs again on a database that holds its consumption

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | Extends `alarm-refired` (system DST, watched): it turns the "allowed at-least-once" comment into a property. In one read's lineage the firing log and `consume_alarm` commit atomically (`sim/io/cell_host.rs:781-786`), so a duplicate `<token>!` in one read is always a repeat on a consumed database, never at-least-once after a lost commit. |
| **Property** | No read holds one installation's firing twice, unless that token was armed twice (`docs/guarantees.md:499-501`, S53). |
| **Check** | **Always**, in `sim/fleet/judge/checks.rs::alarm_checks`. Count `<token>!` per read, excused only by two arm writes of the same token, which cannot happen today because each client value is unique (`clients.rs:66`, re-derived); a system DST form for the real shell would also excuse a crash between the handler and the consume. It is added to `alarms_fire_and_survive_faults`'s kinds once a 100-seed `alarms` sweep is clean. Always fits because it is a per-read invariant. |
| **Scenario** | Produced by the `alarms` extra: no `alarm-refired` in 12 bucket plus 12 fleet `alarms` seeds (run, `/tmp/dst-research-probes/I2/`). Coverage: alarm firings, at least 20 per 2 seeds (the existing test's bar). |
| **Planted bug** | Two variants. (1) The scripted host skips `consume_alarm`, or runs it in a separate commit after the `<token>!` append: the `_cf_ALARM` row survives, `read_alarm` reports it still due, and the next `fire_alarm` query (`at_ms <= due_by`, `sim/io/cell_host.rs:771`) fires it again, a repeat in one read (re-derived, `rederive-gap.md`). (2) The original plant: the harness handler drops its `a.at_ms<=?2` due test (mirroring a regression of `js.rs:5151` `due_alarm_entry`) while the core keeps re-firing consumed installations, as it does today (core seed 53, traced); the gap review argues this surfaces as an early firing that `alarm-early` catches rather than a repeat (by reading). |
| **Why It Matters** | The core already re-fires consumed alarms (traced below), and only the runtime's due check stops a second handler run with its third-party calls. This property makes that guard load-bearing and judged. Gap fill: found by G2. Scope: the strict "not repeated" judges the scripted host's contract, where the firing log and the consume commit atomically. In production the consume is a separate write after the handler (`storage.rs:4213-4216`), so a crash between the handler and the consume can legitimately repeat an alarm; a production-side form needs that excuse. |

**Open Questions:**

- Does the harness handler's due test match `due_alarm_entry`'s semantics?
- Should the priority drop to P3, since production's `js.rs` alarm path needs V8 and is not run?

## Clocks and leases

Lease-based authority against the clock bound the design claims (skew < TTL/3, renewal before the margin), and the clock window of peer authentication.

### clock-envelope-enforced — Leased releases are excused only when the clocks really left the envelope

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P1 |
| **Status** | Extends `stale-read`, `late-ack`, `lost-write` and `answer-after-repair` (core DST, enforced) and `stale-read` (system DST): narrows their `leased-*` / `stepped` excuses from "the run's clocks can disagree" to "this release's clocks did disagree by at least the margin". |
| **Property** | A release made on the node lease that reveals superseded state is a bug unless, during its vouching read's lifetime, a peer's wall clock ran ahead of the holder's by at least ttl/3, the holder was VM-suspended or ran a slow monotonic clock, or the documented S23 shape (a read after a renewal that landed inside the margin) applies. |
| **Check** | **Always**, as a simulator monitor, landing in two steps. First step (cheap, run-backed): narrow `Faults::clocks_can_disagree` (`crates/sim/src/lib.rs:731-736`) to `2·max_skew_ms ≥ ttl/3`, steps, suspends with pauses, or `slow_mono_clock`; it draws nothing, so trace hashes are unchanged, and in swarm 0..299 it stops excusing 91 of 300 seeds whose clocks can never leave the envelope (dst-fit, run). Second step: Core DST: `Checker::broken_unless_leased` (`crates/sim/src/checks.rs:202-215`) takes a per-release `clock_excuse(holder, lease_anchor_t, read_issued_t, release_t)`, replacing `Faults::clocks_can_disagree()`. It is computed from the per-machine offset timeline (`world.rs:581-583`, `world/faults.rs:241-247`), suspend intervals (`faults.rs:256-289`) and lease CAS issue and apply times. (a) holds when the taker's maximum offset minus the holder's minimum offset over [the issue of the lease record the taker read, the release] is at least ttl/3. A suspend excuses a release whose vouching read was issued before the holder's first lease renewal issued after the resume had completed. Excuse (b) is the full S23 shape for a taker ahead by less than the margin (by reading). System DST: `judge.rs:154` sets the run-wide `stepped` and `judge.rs:176` watches every `stale-read` on such a run; the check replaces the run-wide `stepped` with "the answering node's and the superseding claimant's offsets differed by at least 3333 ms during the op, or S23 holds", which needs step times in the fault notes; its monotonic clock does not drift, so the step timeline alone bounds the error. The core half also needs the taker's identity (`Checker.opened` is keyed by (cell, epoch) with no process) and the store's lease read events. |
| **Scenario** | Already produced: 58 of 200 core swarm seeds are skew-only or suspend-impossible (run), and almost every system seed has a step (by reading). Swarm 0..2000 has 5 `leased-stale-read` hits in 4 seeds (675 twice, 815, 1678, 1958), all traced outside the envelope (run). Missing for strength: the system DST has no VM suspend, does not record step times, and leaves moonpool's `Chaos::Clocks` (per-machine rate error up to 5 %) off (`crates/celld/sim/fleet/sweep.rs:77-95`); moonpool's `ClockDrift` moves only `timer()`, which celld never reads. The core never draws `slow_mono_clock` (`crates/sim/src/lib.rs:763`), and neither DST models steps beyond 3 s. Coverage: leased releases judged without excuse, at least 1000 per 100 seeds in each simulator. |
| **Planted bug** | `ownership_margin_ms` returns ttl/6 instead of ttl/3 (`crates/logic/types.rs:343-364`), or `LeaseStamp::vouches` ages reads against ttl instead of ttl/2; a 550 ms relative skew in a TTL 2 s seed then lets a peer take over while the holder still vouches, judged as `stale-read` instead of excused `leased-stale-read`. |
| **Why It Matters** | S22 ("skew < TTL/3 is safe", `docs/guarantees.md:268-275`) is the only bound operators are given, and today no seed with any skew, step or suspend judges it: 92 % of core seeds and nearly all system seeds. The docs report 27 `leased-stale-read` seeds per 10 000, untraced against the envelope. Found by P4. |

**Open Questions:**

- How many of the documented 27/10 000 `leased-stale-read` seeds lie inside the envelope? `(partial: swarm 0..2000 has 5 hits in 4 seeds, all traced outside it: 3 by a taker step at least the margin, 1 by a 20 s holder suspend; seeds 2000..10000 not traced)`
- Do the corrected excuse windows (an anchored window for (a), a renewal-keyed window for suspends) hold up as a live monitor? `(partial: derived by reading and consistent with the 5 traced hits; no monitor run)`

### authority-on-current-wall — Authority decisions hold against the node's current wall clock and published expiry

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | New; fails today (core DST swarm seed 1, traced: n1, VM-suspended at t=9630 for 7255 ms, grants 39 local routes on c3 at epoch 1 after its published expiry `1800000011673`, at wall `…16885` to `…17011`, while n0 already held c3 at epoch 2. Offline monitor over swarm 0..299, 156 seeds without steps, run: 402 local routes past expiry in 7 seeds, 1 `FireAlarm` past expiry with a fresh wall latch (seed 191), 1 leased release past `expires − ttl/3` (seed 286, 146 ms-stale latch after a 1.5 s suspend)) |
| **Property** | A local route grant, Worker route or `FireAlarm` happens only while the node's own current wall clock is before the `expires_ms` it published, and a release on the lease only while that clock is before `expires_ms − ttl/3`, as `docs/guarantees.md:406-407` and the `node_authoritative` / `LeaseStamp::vouches` comments claim. |
| **Check** | **Always**, as a core DST monitor in `World::drive` (`crates/sim/src/world.rs:823-892`) or `checks/contract.rs`: at each `Complete{Ok(Local)}`, Worker route, `FireAlarm` and `Release{Ok(Lease)}`, compare `World::wall(node)` (`world.rs:686`) with that node's current lease record in the simulated bucket. The node's own clock is used, as the claim does, so skew and steps excuse nothing. Lands watched as `route-after-published-expiry`. |
| **Scenario** | Produced today by VM suspends (`suspend_probability` 0.5 in half the swarm seeds with pauses) longer than the remaining lease; in seed 1 the window was 126 ms because a lease readback landed at resume, while in production it lasts until the monotonic renew timer fires (at most ttl/3). The system DST has no suspend. Production stamps wall time like the simulator does: on every `TimerFired` and store read, never on resume (`crates/celld/actor.rs:2739-2751`), so the simulated window is representative. Coverage: authority decisions within 1 s after a resume from a suspend longer than the remaining lease, at least 1 per 20 seeds (measured: 7 of 156 judgeable seeds in swarm 0..299). |
| **Planted bug** | Once fixed (wall time stamped on `RequestAt`/`OutputAt`, or the latch extrapolated by monotonic elapsed time, and `node_authoritative` checking `expires_ms`): drop the wall arm again from `node_authoritative` / `HeldNodeLease::vouches` (`crates/logic/lib.rs:581-587, 1011-1018`), which is today's code. |
| **Why It Matters** | `node_authoritative` checks only the monotonic clock (`lib.rs:1011-1018`), and the vouching wall arm reads a latch only wall-stamped events advance (`lib.rs:7268-7316`). After a VM suspend a node routes and runs handlers on a cell a peer already took, and safety rests on the gate alone. The contract checks agree with the bug, because `ledger.authoritative` is the same function (`crates/logic/ledger.rs:135`). Found by P4. |

**Open Questions:**

- Is the monotonic-only `node_authoritative` deliberate, so that the docs (`docs/guarantees.md:406-407`, the `lib.rs:1001-1009` comment) are what is wrong, or should routing check `now_ms < expires_ms` as the fence timer does? `(needs human input)`: the code, two docs and the testing notes disagree; the squashed v0.2.0 history gives no rationale; #61 added a wall arm to `vouches` only.

### lease-renewal-cadence — A held lease is renewed before it enters its last third

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | While a node runs unpaused and reaches the bucket, each renewal of its lease generation lands while the node's own wall clock is still before the previous version's `expires_ms − ttl/3`. |
| **Check** | **Always**, as a system DST monitor in `sim/fleet/props.rs` next to `lease-expiry-regress` (`:343-354`), over the bucket's lease mutations; the writer's clock is world wall plus its offset timeline. It judges owner renewals only: the writer domain is the lease's node, and `expires_ms` changed and is non-zero. Excused: the node paused, partitioned, killed or shutting down in [due, landed], or a buggify bucket fault on any renewal attempt or readback since the previous version landed. A gray-failure window is deliberately not an excuse: by reading, gray CPU adds at most about 5 ms per poll, and gray disk and gray network never reach the in-process bucket. Every vouching argument assumes it at every renewal (`crates/logic/lib.rs:1032-1046`). |
| **Scenario** | Produced today (run: fleet swarm seeds 0-9 replayed): 65 to 107 owner renewals per seed, 870 in all; 7 landed inside the previous version's last third, each on a node that the seed paused or partitioned. `LeaseRenewedInsideMargin` is reached in 40 of 100 fleet seeds. Step times are not recorded, so the offset timeline and fault intervals must be added. moonpool's CPU model charges per poll and per byte, not per core step, and the actor drains a backlog in one poll, so a deadline backlog costs no simulated time (by reading). Coverage: renewals judged without excuse, at least 50 per seed. |
| **Planted bug** | A renewal retry scheduled at the full cadence after a failed readback instead of at once (the delay path the simulator does produce, `lib.rs:2467`), so a renewal after a transient bucket fault lands inside the margin with no excuse left. The earlier constant plant (`renew_cadence_ms = ttl·2/3 + 1`, `types.rs:337-339`) breaks a static relation and belongs in a unit test. The `2481561` revert stays invisible until the harness charges CPU per core step. |
| **Why It Matters** | A late renewal makes outputs re-read the record and opens the S23 stale-read path; at expiry it self-fences the node, as in the R2 brownout that fenced 9 nodes (`actor/effects.rs:106-113`). Lease futures are still polled on the actor task (`effects.rs:214`), so in production a long step delays them. Neither DST judges the cadence, and neither can produce the long-step cause: in the system DST a step costs one poll. Found by P4. |

**Open Questions:**

- None.

### lease-expiry-regress-net-of-steps — A renewal lowers its expiry by no more than its writer's clock stepped back

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | Extends `lease-expiry-regress` (system DST, watched; about 8k per 100k fleet seeds): judges the regress net of the writer's backward clock steps, so it can become clean and enforceable instead of noise. |
| **Property** | Within one lease generation, `expires_ms` minus the writer machine's wall-clock offset at its sampling instant strictly increases across owner renewals, with no ε: each renewal is CAS-guarded on its predecessor's etag, so it is sampled after that predecessor landed. A renewal that lowers `expires_ms` by Δ is therefore allowed only if the writer's backward steps between the landing of the version two back and its own landing add up to more than Δ. |
| **Check** | **Always**, as a system DST monitor replacing the comparison at `sim/fleet/props.rs:343-354`. It judges owner renewals only: the writer domain is the lease's node, and `expires_ms` changed and is non-zero (recovery-claimant stamps copy the expiry, and GC tombstones write 0). It excuses a regress Δ of v_{i+1} when the writer's backward steps in (L_{i-1}, L_{i+1}] add up to more than Δ. It needs each step's moonpool time (`run.note` keeps only the text, `sim/fleet/run.rs:148-150`), or the writer's offset recorded per lease mutation. |
| **Scenario** | Produced today: ±2 s steps that never heal (`sim/fleet/faults.rs:126-131`), renewals about every 1 to 3.3 s. Seeds 4, 13, 44, 63 and 84 each regress by less than the node's backward steps (triaged; replay of seed 13: −1906 ms step, renewals 975 ms apart, 934 ms regress). Missing: recorded step times. Coverage: renewals that follow a backward step of their writer, at least 20 per 100 fleet seeds. |
| **Planted bug** | On an ambiguous renewal, the readback path (`crates/logic/lib.rs:2700-2760`) re-sends the previous attempt's `desired` record, with its older `expires_ms`, under the new etag; the published expiry then drops by one cadence with no step. |
| **Why It Matters** | A lower published expiry lets peers take over before the holder's monotonic authority ends, exactly the overlap the margin argument excludes. Today the only check for it is drowned in step noise; triage found the existing hits are the property's view of the backward steps, not SUT or simulator bugs. Found by P4. |

**Open Questions:**

- None.

### peer-auth-no-member-refused — A signed peer request between current fleet members is never refused by authentication

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | No peer request whose source and target are live fleet members is refused by `PeerAuth::verify` as `Unauthorized`, `Replay` or `ReplayCapacity`. |
| **Check** | **Never**, with a unit-test home: a test of `PeerAuth::verify` (`crates/celld/peer_auth.rs:180-249`) over signed requests between members, with clock offsets up to the documented envelope, re-sent and re-signed requests, and config validation of `CELLD_TTL_MS` against the 30 s window. A refusal of a member inside the envelope is **peer-auth-refused**. A system DST form is possible only with a verify hook: the harness sees just the status and message text of a refusal (`peer_routes.rs:106-116`), so it cannot tell an excused `WrongTarget` from a `Replay` without matching strings. Excused: `WrongTarget` after a restart under the same name; version mismatch; any refusal while the clocks differ by at least ttl/3 (`docs/README.md:589`). |
| **Scenario** | Fleet posture and `drain` exist; the ±2 s steps stay far inside the 30 s window. Simulator gap: clock steps or drift beyond 30 s. The harness's per-call signing (`wire.rs:202`) matches production's: every shipped path signs per attempt, the hedge included (`node_log.rs:2397, 2905-2945`), and nothing clones a signed request. In both DSTs every clock-window refusal is excused (skew > 30 s is far beyond ttl/3), `ReplayCapacity` needs a million requests in 60 s, and `Unauthorized` with one key is a deterministic function of headers, so a sweep judges nothing a unit test does not. Coverage: none, unit test |
| **Planted bug** | `CLOCK_WINDOW_MS = 1_000`, so machines stepped more than 1 s apart refuse each other's requests. The replay plant is withdrawn: no shipped path re-sends signed headers. |
| **Why It Matters** | A false refusal turns peer appends into failures (the log degrades to bucket acknowledgements) and handoffs into stalls, with no authentication finding. The security pass found nothing else a DST without an adversary can falsify; confidence is low and it should rank last. Found by P3. |

**Open Questions:**

- Should the peer-auth window follow the lease TTL, or should `CELLD_TTL_MS` be capped at 90 s? `(needs human input)`: the documented envelope is skew < ttl/3 and the auth window a fixed 30 s (`crates/celld/peer_auth.rs:22`), so the two disagree only for `CELLD_TTL_MS` > 90 s, which validation allows (`crates/celld/env_vars.rs:279`).

## Resources

Memory pressure and the core's own bookkeeping: what a node holds once work stops.

### core-state-bounded-by-live-work — In a quiet node, the core's per-request and per-cell bookkeeping holds only live work

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P3 |
| **Status** | Extends `capacity-mark-leaked` and `ownership-mark-leaked` (core DST, watched): adds op-keyed collections and, mainly, per-cell map growth. The capacity-mark leak (swarm seed 11, request 174, re-derived) is the existing watched check's hit, which already compares `capacity_requests` with `pending_requests`; the cell-map half is by reading only (all 25 `self.cells.remove` sites re-insert on every path). |
| **Property** | Once a node is quiet, every request id, op id and cell entry in the core's state belongs to live work, and idle `Inactive` cell entries are bounded. |
| **Check** | **Eventually**, as a core DST monitor in `checks/ledger.rs` on the load sample from `settled_from()`. (a) Every id in `handoff_requests` and `admitted_gates` is pending, active or an open offer; the request-keyed sets that `capacity-mark-leaked`, `ownership-mark-leaked` and `gate-pin-orphaned` already judge per step are left out, and "`request_cells` is pending" and "`active_requests` is active" are dropped as tautologies (`ledger.rs:138-139` defines pending as `request_cells`). (b) Every op in `barriers`, `ownership_refreshes`, `eviction_notifications`, `retired_runtime_ops` and `timed_out_runtime_starts` is outstanding at the simulated shell (kept per process in separate world maps, which the monitor must join). (c) Idle entries are at most a bound (for example the number of cells touched in the last N seconds; N is not chosen), where idle means `Inactive`, or `Remote` with a non-reusable cache (`remote_route.rs:84-90`), with `alarm`, `alarm_wake`, `resume_epoch`, `resume_demand` and `confirming` clear, and no requests, ops, refusals or sockets. The ledger lacks most of (a) and (b). Excused: a fenced core. |
| **Scenario** | (a) and (b): today's swarm (90 of 500 seeds already leak a capacity mark). (c) needs a many-cells workload, for example a Zipf tail of 1 000 cell ids from its own stream; both sims use at most 10 cells. Coverage: an ingress forwards for at least 100 distinct cells it never owns, at least 10 per 100 seeds. |
| **Planted bug** | For (a) and (b), core patches for evaluation, since the project's `Mutation`s are shell-only: drop `retired_runtime_ops.remove` (`lib.rs:7241`), or leave an `admitted_gates` entry after its gate settles. For (c): an ingress that keeps a `Remote` entry for every cell ever routed, which is today's code by reading. |
| **Why It Matters** | The capacity leak costs one id per answered handoff request for the process's lifetime (`docs/testing.md:933-944`). By reading (all 25 removal sites checked), `State.cells` keeps an entry for every cell ever seen, including stale `Phase::Remote` routes, so an ingress in a fleet with millions of DOs may grow without bound; the sims cannot show it with 6 to 10 cells. Found by P3. Mark removals are also at `begin_preserve` (`lib.rs:4112-4113`) and `expire_queued` (`lib.rs:6477`), so a preserve clears a leaked cached-route mark (re-derived). |

**Open Questions:**

- Should the capacity-mark fix be a single post-routing cleanup in `request()` or per-arm removals? `(needs human input)`: a design choice for the owner; the evidence favours the single cleanup, which also covers the not-authoritative arm (`lib.rs:3745-3751`) that leaks too.

### memory-walkdown-terminates — A node latched over its memory ceiling either sheds back below the resume line or runs out of evictable cells, within a bound

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | Extends `memory-not-relieved` (core DST, watched, unpinned, 0 of 500 hits; swarm 2515 still hits it): adds the core's own eviction predicate as the excuse, judged over the window, a planted bug, and a lagged-release memory model. Swarm 2515 traced: busy-cell starvation with revocable evictions after a pre-latch overshoot, not the futility stop. |
| **Property** | Within 10 s of a settled fleet, a latched node's latch clears, or the node holds no evictable cell. |
| **Check** | **Eventually**, in the core DST's `world/judges.rs` `judge_memory`, on the 1 s load sample: a process with `shedding()` true for more than `MEMORY_RELIEF_MS` after settle, holding a cell the core itself would evict (`State::eviction_refusal` is `None`: resident, not `is_active`, alarm `None` or covered; imminent alarms do not exempt while shedding) at some sample of the window, is **walkdown-wedged**, naming the cut and the cells. Excused: a socket, an active surge, every resident cell refused at every sample of the window. Walk-down is a control loop, so the guarantee is convergence once its inputs stop. `eviction_refusal` is private (`lib.rs:6331`), so the ledger must expose it per cell. |
| **Scenario** | The `memory` model with surges exists, but its branches are thin (`ShedStoppedFutile` 1 and `ShedRecutAfterActivationLanded` 5 of 200 seeds). Simulator gap: memory release that lags 1 to 3 samples or is partial (allocator retention), from its own stream; today `world/process.rs:78-99` frees bytes instantly, with RSS equal to in-use and no cgroup. Coverage: a latch whose walk-down takes at least 2 cuts and then clears, at least 10 per 200 `memory` seeds, counting near misses that cleared after more than 5 s. |
| **Planted bug** | A simulated-shell mutation `RetainedOnClose`: a stopped cell's bytes stay in the sample, as SQLite's freed pages on the allocator's free lists did before the trim (`main.rs:4036-4042`, GCE 2026-09-04), so a cut reads zero yield and the futility stop holds the latch with idle cells left. (`StaleMemorySample` was dropped: production never repeats a sample, `memory.rs:22-131`, `main.rs:4044-4054`.) A core alternative for evaluation only: revert the `ShedRecutAfterActivationLanded` re-cut. |
| **Why It Matters** | A wedged walk-down refuses every new cell on the node for good. It produced the bulk of historical `liveness` and `alarm-not-fired` failures (781 of 1 000 at one point, `docs/testing.md:1955-1960`), and 34 of 38 wedges never take the futility stop (`docs/testing.md:1902-1911`); the one named, swarm 2515, holds 896 MiB on an 800 MiB node for 13 s with no eviction nominated. Found by P3. |

**Open Questions:**

- Is a latch that holds above the memory total, because every resident cell stays busy and evictions are revocable, acceptable, or should a latched node make its evictions non-revocable, or nominate between samples? `(needs human input)`
- Does admitting several restores between two samples, so that the node overshoots its total before the latch engages, belong to this property or to an admission property? `(partial: the overshoot is traced in seed 2515, 448 to 896 MiB against an 800 MiB total in one sample interval; whether admission should weigh in-flight activations is not answered by the code or docs)`

### bucket-ops-bounded-quiet — In a quiet fleet, bucket requests per node stay within the documented cost

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | In a quiet healed window of at least 3 TTL, a node with N resident cells makes at most about 3N record reads per lease plus slack (`docs/guarantees.md:258-260`), and lease writes at the ttl/3 cadence. No key is read more than r times per TTL by one node. |
| **Check** | **Always** over each quiet window. Two homes: the core DST in `world/judges.rs`, from the world bucket's call log, and the system DST from `sim/io/store.rs`, which needs a per-call read counter beside `read_bytes`. Lands watched with calibrated ε, c and r. Always fits because it is a resource bound per window. |
| **Scenario** | Produced: quiet windows exist in both DSTs. Simulator gap: per-call counters per (node, op kind, key). Coverage: quiet windows of at least 3 TTL judged, at least 1 per seed. |
| **Planted bug** | Let a `NudgeNodeLease` re-arm itself without limit, or make the refresh ignore `in_flight`, so requests per held cell multiply. (Dropping the ttl/12 read skip is a weaker plant: the skip affects only a renewal shortly after another, which is rare when quiet, `output_gate.rs:358-370`; by reading.) |
| **Why It Matters** | Bucket cost and 429 throttling (user-visible failure #8). No DST injects throttling, so amplification is invisible until production bills or brownouts. Gap fill: found by G2. |

**Open Questions:**

- Does the core DST world bucket count calls per node, op and key?
- Which ε, c and r fit? Calibrate them from quiet windows.

## Liveness bounds

Lease-scale availability promises and false refusals in a healthy fleet, beyond the coarse post-heal goals.

### takeover-within-bound — A dead owner's cell is served elsewhere within a lease-scale bound

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | New |
| **Property** | A request or an alarm wake hint for a cell whose owner is dead or fenced, and whose lease has expired on the ingress's clock, reaching a live authoritative ingress, is answered with success within ttl + K of the first such request after the expiry, unless a fault disturbs that ingress or the bucket in the window. Takeover is demand-driven: nothing else starts an activation (`crates/logic/lib.rs:2094-2105, 3951-3990`). |
| **Check** | **Eventually**, as a core DST monitor in `world/judges.rs` beside `judge_answered`. The clock starts at the first such request after the expiry; bound ttl + K (K about 5 s at sim latency), or 2·ttl + K for a lost record (V5). Excused by per-node fault intervals for the ingress or the bucket, recorded as `(node, kind, from, until)` at each `disturbed_until` caller (today `disturbed_until`, `world/liveness.rs:45-47`, is one fleet-wide watermark with no node, so it cannot excuse per node); by fleet log recovery while any member of the dead session's ensemble is down (the core model waits until that member answers or is retired, to be narrowed to production's bound once the model honours retirement (see `departed-member-released`), `crates/sim/src/world/node_log/fold.rs:48-53`; production waits `max(3·ttl, 20 s)` past that member's expiry, `crates/celld/node_log.rs:4877`); by a dead recoverer (30 s claim TTL); by capacity or memory refusal; and by a handler error. |
| **Scenario** | Nearly vacuous today (re-derived): crashes are drawn only before `chaos_ms` (`world/faults.rs:221-224`) and their restarts raise the settle point, so after `settled_from()` the only deaths are halts and the audit, which has its own goal; in swarm 0..79 one halt landed at the settle instant (seed 55, after a 17 s pause), about 1 in 80 seeds. Missing: a crash fault in the calm window, without other faults, from its own stream, and the per-node fault intervals above. Coverage: takeovers judged without excuse, at least 1 per 20 seeds. |
| **Planted bug** | The takeover gate waits an extra lease, `peer.expires_ms + ttl > now_ms` (`crates/logic/lib.rs:4544`), or the lost-record hold (`lost_record.rs:139`) applies to every dead owner. Every safety check and the 30 s `liveness` probe stay clean. |
| **Why It Matters** | V1 (cells served elsewhere once the lease expires, about 11 s at the tail, `docs/testing.md:3248-3250`) is the user-visible failover promise. The only checks are a 30 s post-fault goal and a 30 s post-settle `unanswered`, both pinned only by total-failure mutations. Found by P4. |

**Open Questions:**

- Which K should the check use? Land the monitor watched, record `served − max(expiry, first request)` per takeover over 300 core seeds, then set K above the unexcused tail and below one TTL. `(partial: docs/testing.md:3247-3250 is a lab-fleet measurement, not a promise, and docs/guarantees.md:163 gives no bound, so K is a harness calibration)`

### no-false-failure-when-quiet — A healthy fleet fails no request

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | New |
| **Property** | In a quiet fleet, every client request that does not cancel ends in success, a drawn handler error, or a documented refusal for a real cause: capacity at the cap, a draining, preserving or rebalancing target, or an eviction refusal. |
| **Check** | **Always**, per answer in the quiet window (`settled_from()`, `world/liveness.rs:58`, to the clients' stop), as a core DST monitor hooked where a route completes with its `RequestError` (`world/clients.rs:450-488`) and where a release returns (`world/shell.rs:378-382`), because `settle` keeps only a boolean (`clients.rs:919-932`); the `WaitingCapacity` excuse needs a per-request record of waiting states over time. Any `DurabilityUnproven`, `AcquireFailed`, `RestoreFailed`, `ResolveFailed`, `RuntimeFailed`, `PublishFailed` or `NodeUnavailable` without an excuse is a hit. Also excused: a storage failure on a replica whose bad sector was drawn during chaos (sticky, `world/clients.rs:747-761`). `CapacityExhausted` is excused only from `WaitingCapacity` or with every candidate at `max_resident` or under memory pressure; after a `WaitingActivation` expiry (15 s behind `max_activations`, `crates/logic/lib.rs:6434-6477`) it is a hit. Every per-call `Chances` fault, bucket fault and surge stops at `chaos_ms` (`world/faults.rs:30-33, 84-86`, `world/bucket.rs:247`). Lands watched as `quiet-failure`. |
| **Scenario** | Produced today, with a short window (about 8 s per run; seed 1: 1661 OK and 2 excusable `NodeUnavailable` from a preserving node, run). Simulator gap: a calm traffic phase after settle, and a burst workload that stresses the durability queue. Coverage: quiet-window answers, at least 500 per seed. |
| **Planted bug** | On `CasOutcome::Rejected` (another ingress won the race for a cold cell), fail the waiting requests with `AcquireFailed` instead of re-reading and routing remote (`crates/logic/lib.rs:4913-4923`). Safety, goals and `unanswered` all stay clean. |
| **Why It Matters** | The design promises that "a healthy busy node fails nobody" (`crates/logic/durability.rs:16-24`, after a production incident of false failures). No oracle penalises a false refusal: `unanswered` and `unresolved` count errors as answers, and goals retry. Found by P4. |

**Open Questions:**

- Should a forward refused by a draining or preserving target before it started be re-dispatchable, like `NotOwner` (`crates/logic/routing.rs:20-58`)? If yes, seed 1's two errors are false failures; if no, the excuse stays. `(needs human input)`: production returns `503 route failed` with no stale-route header for a forwarded request's `NodeUnavailable` (`crates/celld/main.rs:2073-2096`), so the ingress does not re-dispatch it, and the core DST models exactly that (`crates/sim/src/world/clients.rs:465-488`), although the target ran nothing.
- Are admission refusals (V28: 64 fetches per DO, then 503 `Retry-After: 1`) excused, or hits?

### client-op-bounded-response — Every system DST client op ends within the operation and durability deadlines

| | |
|---|---|
| **Type** | Liveness |
| **Priority** | P2 |
| **Status** | Extends `unresolved`/`unanswered` (core DST, watched) into the system DST, where the real moving proof deadline runs (`ltx_repl.rs:3103-3119`). |
| **Property** | Every client op in the system DST ends, answered or failed, within the operation deadline + the durability deadline + K of its start, and none is outstanding at the end of the heal (V13). |
| **Check** | **Eventually**, in `sim/fleet/judge/checks.rs` as watched kind `op-unbounded`. The harness client times out every hop after `PEER_TIMEOUT` = 10 s (`sim/moonpool/wire.rs:38-40, 440-443, 454`, at most 3 hops) against a 30 s operation deadline (`sim/fleet/node.rs:356`), so a hang never exceeds the bound and shows up as a `timed out after 10s` error. The check therefore judges client-side timeouts in the healed phase as hits, as well as `end_ms − start_ms` (`clients.rs:70-83`) above the bound and ops still outstanding at the end (a per-loop marker). Excused by overlap with a pause or a client-to-node partition, with the window extended by it. (An alternative is raising the client's per-hop timeout above the bound.) Time is world time, so steps do not distort it (`sim/moonpool/clock.rs:17-19`). |
| **Scenario** | Produced: 8 client loops with recorded start and end. Simulator gap: no marker for an op still outstanding at the end of the run. Coverage: ops judged in the heal phase, at least 200 per seed. |
| **Planted bug** | The proof deadline is re-armed from `now` at each renewal instead of from the request start, so a held output under slow renewals never fails. Its symptom in the harness is a client-side 10 s timeout, which this check counts as a hit. |
| **Why It Matters** | A hung request is the worst failure a user can see. Today one silently removes a client loop from the run. Gap fill: found by G2. |

**Open Questions:**

- Which durability deadline does the system DST run with? `(partial: the operation deadline is 30 s and each client hop times out at 10 s; the durability deadline was not read)`

## Shell concurrency models

Cross-thread atomic protocols in the shell that neither simulator can interleave; their home is a model check, not a sweep.

### ship-barrier-handshake-model — No fleet round slips past a reconfiguration's drain barrier

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | New |
| **Property** | If `maintain` saw `outstanding == 0` after setting `degraded`, then no `ship_batch` that read `degraded == false` ships a round on that ensemble afterwards. |
| **Check** | **Always**, over all interleavings, as a small-model check: a `loom` (or `shuttle`) test in `crates/celld` of `ShipperHandle::ship_batch` (`node_log.rs:3695-3707`) against `maintain` (`node_log.rs:5533-5541`), with a ghost count of rounds shipped after the barrier passed. A random sweep cannot interleave two atomics with no await between them. Prerequisite: `loom` and `shuttle` need their own atomics in the code under test, and the named functions use `std` atomics inside large async functions, so the handshake must first be extracted into a small type (generic over the atomic, or `cfg(loom)`-switched) used by both sites; otherwise the model checks a hand copy. |
| **Scenario** | Neither simulator can produce it: the system DST is single-threaded with no await between `fetch_add` and `load` (`asyncrt/provider_exec.rs:146-151`), and the core DST models the log. Coverage: none, unit test |
| **Planted bug** | The documented old order, `degraded.load` before `outstanding.fetch_add`; or either side weakened from `SeqCst`. |
| **Why It Matters** | The comment at `node_log.rs:3695-3699` records that the old order "let a batch slip past a reconfiguration's decision and fleet-ack frames on the retired ensemble that the barrier never counted": fleet acks recovery may not find, so the fleet posture's RPO=0 rests on it. The race is real in production: the ship loop and the maintenance watcher are separate tasks on a multi-thread Tokio runtime (`main.rs:3175`), and no lock spans the handshake, because `maintain` releases `inner` before its store and load (`node_log.rs:5524-5541`). The `activated` latch needs no model; the compaction requeue (`ltx_repl.rs:4547-4580` against `:4317-4347`) is the same shape, with a lost-wakeup consequence, and is an optional second instance of the harness. Found by P4. |

**Open Questions:**

- None.

### durability-ticket-credit-model — A credited durability ticket's write was captured by the upload that credits it

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P2 |
| **Status** | New |
| **Property** | Every ticket at or below the value a sync or a bundle round credits (`synced_seq`/`shipped_seq`) belongs to a commit whose WAL frames end at or before the WAL-index end (`mxFrame`, same salts) that the crediting capture read, or the capture was a snapshot. LTX TXIDs are assigned per capture (`crates/ltx/src/db.rs:1583`), so a commit has no txid of its own. |
| **Check** | **Always**, with two homes. (1) An SUT assertion under `celld_internal_tests`: `await_durable` records ticket → the WAL-index end and salts (read like `Db::wal_index`, `crates/ltx/src/db.rs:1119-1170`), `sync_cell` keeps the capture's `owed` index (`db.rs:1560`), and the credits at `ltx_repl.rs:4292` and `:4815-4866` assert that every ticket at or below `captured` ends at or below `owed` in the same generation, or that the capture snapshotted; the system DST runs it on every credit and catches reorders across an await or an `on_disk` step. (2) A `loom` model of commit + `fetch_add` against `load` + capture, for reorders within one closure. Prerequisite: `loom` and `shuttle` need their own atomics in the code under test, and the named functions use `std` atomics inside large async functions, so the handshake must first be extracted into a small type (generic over the atomic, or `cfg(loom)`-switched) used by both sites; otherwise the model checks a hand copy. |
| **Scenario** | The system DST runs `sync_cell` and the bundle credit for real, but single-threaded, so it sees only reorders across awaits; the model covers the rest. Coverage: at least 1000 asserted credits per system seed; the model is exhaustive. |
| **Planted bug** | Move `req_seq.load` (`ltx_repl.rs:4199`) after `capture(...)`, so a ticket taken between the two is credited without its write uploaded. |
| **Why It Matters** | It is the last link of RPO=0 (S2, S19): an acknowledged write whose upload never held it is lost if the node then dies. The order is guarded only by a comment (`ltx_repl.rs:4194-4197`). Found by P4. |

**Open Questions:**

- Can the SUT assertion in the system DST catch the planted bug, or does `capture`'s replica lock (`ltx_repl.rs:4201`) leave the loom model as the only home that can?

## Coverage gates and harness fidelity

Whether a sweep reaches the situations its checks judge (these fail a sweep as thin, not the SUT as broken), and whether the simulators' hand copies of shell rules still match the shell.

### sweep-reaches-judged-situations — A sweep reaches the situations its checks judge, and fires every fault it enables

| | |
|---|---|
| **Type** | Reachability |
| **Priority** | P2 |
| **Status** | New |
| **Property** | In every sweep configuration, each situation that makes a named check meaningful arises in a minimum share of seeds, and each fault kind the configuration enables fires in a minimum share of the seeds that enable it. |
| **Check** | **Sometimes (coverage)**, evaluated at the end of each sweep. It fails the sweep as thin, not the SUT. Homes: the core DST's `--coverage` report, and `crates/celld/sim/fleet/coverage.rs` with `sweep.sh` for the system DST. **Fault tally (system DST):** add a `fault` coverage class, counted at each injection site: pause, partition, step, attrition cause (crash, wipe, keep-cache), graceful stop, lost-record operator (`sim/fleet/faults.rs`), and each `StoreFaults` kind including `celld.store.hang` (`sim/io/store.rs:357`). Count moonpool's network and storage families from moonpool's own report where it has one, and do not re-implement them. Each kind enabled by the configuration must fire in at least 50 % of the seeds that enable it. Today `FAULT` lines print only for seeds with a finding, and no coverage class counts faults (run, grep). **Situations, each named with the check it feeds and the change that makes it reachable:** (1) `resumed-superseded`: `ResumeSuperseded` at least 3 per 300 core seeds; it is 1 of 300 (run), so raise preserve and takeover overlap. (2) `claim-while-draining`: a claim decision on a draining core for a cell it does not own, at least 10 per 300 core seeds; this needs a probe at `refuse_new_ownership_during_drain` (`crates/logic/lib.rs:2278-2284`, as its own commit with hashes unchanged), and today its reach is unknown. (3) Low recovery limit: `LogRecoveryGaveUp` at least 3 per 300 core seeds; it is 0 of 300 (run), because the low limit draw of 1 or 3 (`crates/sim/src/lib.rs:661-663`) never coincides with the 6 seeds where `LogRecoveryFailed` occurs; correlate the draw with a recovery-blocking fault, drawn only when the limit is low and from its own stream, so seeds without the draw keep their trace hashes (AGENTS.md). (4) System-DST grace: a drain whose grace ends with `waitUntil` work still running (`DrainGraceCancelled`), at least 5 per 100 `grace` seeds; it is 0 of 10 (run), by design (`cell_host.rs:381-392`), so it needs `grace-work-not-cut`'s length draw. (5) System-DST moves, gated once the gap rows land: `Evict`, `Rebalance`, `BeginPreserve`, `GenerationChanged`, a `swapping` phase entry and `RuntimeStopFailed` (G13), each at least 5 per 100 seeds of its extra. All are `NEVER` in fleet-swarm 0..100 (run). (6) Near misses of the gap fill's Eventually properties (a trigger resolved after more than half its bound), never counting the bound passed with the trigger live: `owner-repairs-lost-record`, `boot-recovery-within-bound`, `own-log-publish-lands-when-healthy` and `client-op-bounded-response`, at least 2 per 100 seeds each. |
| **Scenario** | Today the gate fails for (1), (3), (4) and (5), and (2) is unknown; that is the point of the property. Each row lands with the workload or fault change it names, so that no gate is introduced already failing. Coverage: the rows above, each at its stated rate. |
| **Planted bug** | A harness regression that silently stops a situation: the `grace` extra's `WAIT_UNTIL_MS` raised above the grace and then lowered again by a refactor, or `celld.store.hang` renamed so that it never fires. Every check then passes and only this gate fails. |
| **Why It Matters** | AGENTS.md: "a property over an effect, a phase or a probe on a `NEVER` line passes without testing anything". 40 system probes and 7 core probes are never taken (run). Nothing turns that into a failure, so a harness change can disable whole families of checks unnoticed. Gap fill: found by G1. |

**Open Questions:**

- Does moonpool expose per-seed counts of its own chaos injections, or must the harness count them at its call sites?
- Should a thin sweep fail CI, or only print?

### harness-copies-match-shell — The simulators' hand-copied shell rules equal the shell's

| | |
|---|---|
| **Type** | Safety |
| **Priority** | P3 |
| **Status** | New |
| **Property** | Each shell constant or rule that a simulator re-implements equals the shell's: the bucket attempt timeout, the renewal attempt bound, timer slot coalescing, and the recovery listener's allow-list. |
| **Check** | **Always**, as a unit-level consistency test (not a paired run). Move each rule into `celld-logic` and call it from both sides: the attempt timeout (`crates/sim/src/world/bucket.rs:21-22` against `crates/celld/bucket.rs:665`), `renewal_attempt_bound_ms` (`world/shell.rs:95-101` against `actor/effects.rs:121-128`), the `Timer` → slot key mapping (`world/shell.rs:17-29` against `actor.rs:54-72`), and `recovery_allows(path)` (`sim/moonpool/wire.rs:332-337` against `main.rs:3010-3021`). Where a move is impossible, add a `celld_internal_tests` unit test that compares the shell's value with a `celld-logic` re-export of the sim's. The listener's connection lifetime is split out as `recovery-surface-stale`. |
| **Scenario** | No fault needed. Coverage: none, unit test |
| **Planted bug** | The shell's renewal clamp becomes `clamp(250, 5_000)` (`actor/effects.rs:126`) with the sim unchanged: every sweep still passes, and the differential fails. Or drop `/peer/log/tail` from `main.rs:3013`: today no DST sees it, because the harness keeps its own list, and the `recovery_allows` comparison fails. |
| **Why It Matters** | W3 in sut-analysis §1.4: a stale copy makes the core DST prove the old behaviour, and the system DST runs its own S34 rule instead of `main`'s. `crates/sim` cannot depend on `celld`, so nothing ties the copies together today. Gap fill: found by G1. |

**Open Questions:**

- Which other hand-copied rules exist (the 3x-TTL member grace, the drain token TTL)?

## Differential

Pairs of paths or implementations the SUT or its harness claims are equivalent.

### paged-restore-matches-full — The paged reader and a full restore of one plan give the same pages

| | |
|---|---|
| **Type** | Differential |
| **Priority** | P2 |
| **Status** | New |
| **Property** | For every restore plan the bucket holds, every page that `PageMap`/`PagedReader` serve equals the same page of a full `replica::restore` of that plan, with the same `commit` and `page_size`. |
| **Check** | **Differential**, as an offline paired computation at the end of a system DST run, in `judge.rs` beside `bucket-restore-holds-acks` and sharing its `InMemory` copy of the final `SimStore` objects. For each cell's plan (`EpochChain::build`, `ltx_repl.rs:2300-2339`): do a full restore to a file, then `build_page_map` plus `read_page_blocking(p)` for `p` in `1..=commit`, and compare bytes. Any difference is **paged-diverged**. It draws nothing from moonpool's stream. No excuses: both readers see the same objects. |
| **Scenario** | Overlapping L0 and L1 plans are produced today by `compaction` with epoch GC (the catalog's seed 0: 780 L0 and 133 L1 puts). Paged restore itself is off (`paged_restore: false`, `cell_host.rs:208-212`), and the offline form needs no paged runtime. Missing: a shrinking database (pages above the newest commit) and multi-page objects, because the scripted host only appends small rows. Coverage: plans whose page map takes some page from a non-final object, at least 20 per 100 `compaction` seeds. |
| **Planted bug** | Primary: `p < header.commit` at `crates/ltx/src/paged.rs:166`, which drops the top page and is always caught. Second: `buffered(INDEX_FETCH_CONCURRENCY)` → `buffer_unordered` in `build_page_map` (`paged.rs:157`), breaking plan-order last-writer-wins (`:143-145`); against `InMemory` every fetch is ready on first poll, so this plant is probably invisible unless the offline judge wraps its store with a seeded per-read delay from its own stream (by reading). |
| **Why It Matters** | Production can serve a cell through the paged VFS, and neither DST runs it. Its only test is a fetch-failure test (`crates/ltx/tests/paged_vfs.rs`). A paged reader that returns a stale page is a silent wrong read, which no read-path check would attribute. Gap fill: found by G1. |

**Open Questions:**

- Does production's paged runtime use `calc_restore_plan`'s plan, or a plan of its own that stops at a paged marker?
- Can the scripted host produce a shrinking database, so that the `<= commit` filter is exercised?

### mono-origin-invariant — No outcome depends on the monotonic clock's origin

| | |
|---|---|
| **Type** | Differential |
| **Priority** | P3 |
| **Status** | New |
| **Property** | A core DST seed run with every process's monotonic origin near 0 gives the same client outcomes and the same check verdicts as the same seed with origins of 1e9 to 2e9 ms, except where the early-uptime lease fence intends a difference. |
| **Check** | **Differential**, as a paired run in the core DST. Draw the low `mono_base` (`world/process.rs:36`) from `max_suspend..ttl_ms + max_suspend` under a flag, from a separate stream, while still consuming the existing `net_rng` draw so hashes are unchanged: `mono_base` must exceed any suspend, because resume does `p.mono_base -= suspended` in u64 (`world/faults.rs:286-288`), which would overflow under a lower origin (traced, gap review). Wall times are unchanged, so wake keys keep their UTC minutes; that is the reason the catalog dropped the wall-origin differential. Compare per-client (op, result or error kind) sequences and the set of check kinds that fire. Excused: a seed where the unrepresentable-anchor fence fires (`crates/logic/lib.rs:2731-2744`, given a probe). That branch also gains its first coverage. |
| **Scenario** | Every seed is usable, and the only change needed is the low-origin draw. Coverage: early-uptime fences in the low-origin run, at least 1 per 300 seeds with forward steps. |
| **Planted bug** | Initialise `generation_changed_mono_ms` (`lib.rs:931`) only on a second `GenerationChanged`. `forced_by_age` (`:5623-5628`) then forces the first deploy at once under a large origin and not under a small one. Or treat `last_used_mono_ms == 0` (`:671`) as "never used". The `generation_changed_mono_ms` plant discriminates only when a deploy lands before mono time reaches `max_age_ms` (by reading). |
| **Why It Matters** | Real hosts boot with a monotonic clock near 0, but the sims always start at 1e9 or more. Zero-initialised monotonic stamps (`lib.rs:671, 931, 972`) mean "long ago" in the sim and "just now" in a fresh VM, so a missed initialisation shows only in production. Gap fill: found by G1. |

**Open Questions:**

- Does any agenda ordering or tie-break in `crates/sim/src/world` use absolute monotonic values?

## Simulator gaps

| Gap | Simulator | Properties that need it |
|---|---|---|
| Paginated `SimStore` listing: `Bucket::with_stores` installs `UnpaginatedStore`, so the wake collector, `try_hold_waker`, `probe_entries`, `MaintainWake` and `wake_format::ensure_ready` never run (confirmed by probe) | system DST | wake-obsolete-entries-collected, wake-delete-retired-only |
| LIST lags writes: a per-prefix upload history and a lagged view for SUT listings only (restore chain, `used_since`, the lost-record newest-LTX lookup, the first-claim re-list), never for the oracle or GC; per node pair (foreign-only), 100 ms to 10 s, on its own salted stream. Home: the core DST store first (`crates/sim/src/store.rs`, `world/bucket.rs`, `world/lost_record.rs`, `world/node_log/recovery.rs`, as the parallel run's scratch patch does); the system DST (`sim/io/store.rs` `list`, `list_with_offset`, `list_with_delimiter`) is a second step. It must land opt-in and stay out of CI sweeps and enforced suites until a defence lands, because it fails the enforced `lost-write`, `epoch-reused` and `two-writers` | core DST, then system DST | restore-sees-proven-tip, no-fresh-claim-beside-ltx, restore-under-list-lag |
| A cross-region lag of GETs and conditional-write preconditions, which Tigris documents for Global buckets; needed only if multi-region Tigris is a supported deployment (`needs human input`) | both | restore-sees-proven-tip, no-fresh-claim-beside-ltx |
| Per-object listing holes (a newer LTX object listed, an older not), which a one-list prefix cannot represent | core DST | restore-sees-proven-tip |
| A core planted bug for the lost-record LIST path (a `HideLtx` twin) | core DST (`world/lost_record.rs`) | no-fresh-claim-beside-ltx |
| A scripted lost-record run with two uploaders in consecutive epochs and a lagged read | core DST (`tests/sim.rs`) | no-fresh-claim-beside-ltx |
| A late duplicate of an unconditional PUT or DELETE, as `object_store` retries give (`bucket.rs:660-678`); the core DST applies one late copy, the system DST never retries | both (system DST first) | lease-delete-only-tombstone, ltx-chain-links |
| A forward that fails after the peer admitted it; `Attempt::Ambiguous` is never produced | core DST | forward-runs-once |
| The system DST does not forward (`wire.rs:423, 465` follow a 307), so the real `peer_tunnel` (pooled tunnels, `send_inner`'s re-send at `peer_tunnel.rs:448-460`) never runs; the core DST copies only the `Dispatcher` policy. The property also needs an integration-test harness for `send_inner` | both | forward-runs-once |
| Multi-output handlers: streamed chunks, a write after a released output, several outputs on one channel | core DST | streamed-chunk-gated |
| A preserve extra mirroring `main.rs`'s order (`BeginPreserve`, drain, `release_token`, flush, seal, `prepare_clean_reload`, marker, cache-keeping restart), drawing a delay or clock step beyond the lease to reach `confirm_local` | system DST | preserve-resume-after-claim, preserve-keeps-clean-reload |
| The core DST's `World::exit` does not model the paged-cell discard (`ltx_repl.rs:4054-4057`), a second abandon path by reading | core DST | preserve-keeps-clean-reload |
| Eviction and rebalance moves (`NEVER event: Evict EvictRequested Rebalance`) | system DST | preserve-keeps-clean-reload, wake-delete-retired-only, opened-db-holds-acked |
| moonpool's `cut_pending_graces` kills every graceful stop still in its grace at the 40 s chaos end, so late stops are never judged (confirmed by probe: 5 of 26 stops in `drain` seeds 0..19; moonpool cuts deliberately, `938edf5e`; the harness comment at `faults.rs:157-161` says otherwise) | system DST | drain-token-released-by-stop, drain-left-record-taken-over |
| An end-of-run restore from the bucket alone, and paged restore (off, so epoch GC's base decisions and cross-epoch links are trivial) | system DST | bucket-restore-holds-acks, ltx-chain-links |
| The core DST bucket stores no LTX bytes, so chain content is judged only in the system DST | core DST | ltx-chain-links |
| No bucket coverage class for an LTX put into another node's epoch (recovery uploads) | system DST | ltx-chain-links |
| No counter of local snapshot reuses (a `hint!` at `reuse_local_snapshot`'s rename, `ltx_repl.rs:3735`) | system DST | opened-db-holds-acked |
| A recorder of follower append confirmations and a judge at follower boot | system DST | follower-ack-survives-crash, fleet-ack-backed-by-ensemble |
| A pause or suspend longer than the 30 s recovery-claim TTL on a recovering node, between its member loop and its loss write (pauses are at most 15 s; staleness reaches about 22 s) | system DST | recovery-claim-exclusive, boot-recovery-within-bound |
| Local loss of the last commits and an undurable rename in the core DST; whether `KillKeepCache` leaves a stale `db.evicted` is unverified | both | opened-db-holds-acked |
| Fault times and intervals are not recorded: `Run::note` keeps only text (`sim/fleet/run.rs:148-150`) and `Faults::heal` (`fleet/faults.rs:91-101`) writes nothing, so steps, pauses, partitions and their heals have no times and no per-machine offset timeline exists (implementability C1) | system DST | clock-envelope-enforced, lease-renewal-cadence, lease-expiry-regress-net-of-steps, drain-left-record-taken-over, drain-token-released-by-stop, recovery-claim-exclusive |
| No VM suspend: `ProcessGate` pauses keep the monotonic clock running | system DST | authority-on-current-wall, clock-envelope-enforced, recovery-claim-exclusive |
| moonpool's `Chaos::Clocks` (per-machine rate error up to 5 %) is off (`sim/fleet/sweep.rs:77-95`); its `ClockDrift` moves only `timer()`, which celld never reads | system DST | clock-envelope-enforced |
| The core DST never pairs a `Definite` release failure with an applied release, which production's `ReleaseOwner` produces (`actor.rs:376-384`) | core DST | held-cell-record-agrees |
| `slow_mono_clock` never drawn by the swarm (`crates/sim/src/lib.rs:763`) | core DST | clock-envelope-enforced |
| No steady drift and no step beyond 3 s, so the 25-30 s wall-clock TTLs and the 30 s peer-auth window are never crossed; the system DST's steps never heal | both | clock-envelope-enforced, recovery-claim-exclusive, peer-auth-no-member-refused |
| Lagged and partial memory release (allocator retention, cgroup RSS) | core DST | memory-walkdown-terminates |
| Many distinct cells (both DSTs use at most 10) | both | core-state-bounded-by-live-work |
| `State::ledger()` lacks `cell_ops` with op kinds and a before-step snapshot, the op- and request-keyed sets (`admitted_gates`, `ownership_refreshes`, `eviction_notifications`, `retired_runtime_ops`, timed-out starts), and per-cell `eviction_refusal` (private, `lib.rs:6331`) (implementability C3) | core DST | cell-op-reply-consumed, held-cell-record-agrees, core-state-bounded-by-live-work, memory-walkdown-terminates |
| No crash after the 20 s chaos window and no crash without other faults; `disturbed_until` is one fleet-wide watermark (`world/liveness.rs:45-47`), so no per-node fault intervals exist (re-derived) | core DST | takeover-within-bound |
| A short quiet traffic window (about 8 s) and no burst workload near the durability queue | core DST | no-false-failure-when-quiet |
| No real threads: atomics with no await between them never interleave (needs `loom` or `shuttle`) | neither | ship-barrier-handshake-model, durability-ticket-credit-model |
| moonpool's CPU model charges per poll (0.5-5 µs) and per byte, not per unit of work; `Actor::run` drains a backlog in one poll and celld never calls `cpu_charge`, so long core steps cost no simulated time | system DST | lease-renewal-cadence |
| The shell's per-channel holds (`js.rs`: R2, TCP, WS, Queue, Sync, stream adapter) need V8, which neither DST runs | neither | none possible; streamed-chunk-gated covers the core half |
| Failed unlink or remove faults on local cell files, and ENOSPC on the node's disk | neither | none proposed; existing `State::validate` panics catch the double-epoch consequence, and ENOSPC classification was not checked against moonpool's storage chaos |
| No 429/503 throttling and no correlated brownout | both | none proposed (a liveness gap) |
| The readiness gate does not run in the system DST | system DST | none; `ready-stuck` covers it in the core DST |
| The operator's lost-record delete never lands inside a first claim's LIST-to-PUT window (records must be at least 10 s old) | both | none; accepted exception S14, judged by `claim-over-lost-record` if it happens |
| Fixed wall-clock origin on a UTC minute boundary (fidelity note; the wall-origin differential stays dropped); monotonic origins always 1e9 to 2e9 ms (`world/process.rs:36`), so no low-origin draw exists and the early-uptime branch (`lib.rs:2731-2744`) is unreachable | both | mono-origin-invariant |
| Epoch and L0 GC run with no grace in the system DST, so the node-wall versus bucket `last_modified` age test is never exercised | system DST | none (fidelity note) |
| No `fault` coverage class: no per-seed tally of pause, partition, step, attrition cause, graceful stop, lost-record, `StoreFaults` kinds including hang, or moonpool network and storage families. `FAULT` lines print only for seeds with a finding. | system DST | sweep-reaches-judged-situations |
| No probe at `refuse_new_ownership_during_drain` (`logic/lib.rs:2278-2284`), so `claim-while-draining`'s reach is invisible | core DST | sweep-reaches-judged-situations |
| The low `log_recovery_attempts` draw never coincides with a recovery failure (`LogRecoveryGaveUp` 0 of 300; run) | core DST | sweep-reaches-judged-situations |
| `waitUntil` work is always 1 s, under the 2 s minimum grace (`cell_host.rs:39, 381-392`), so the grace cancel branch is unreachable; the host never sends `GateRequestAt` | system DST | grace-work-not-cut, sweep-reaches-judged-situations |
| Paged restore off, and no shrinking database or multi-page objects in the scripted host | system DST | paged-restore-matches-full |
| `crates/sim` cannot depend on `celld`, so hand-copied shell constants and rules have no tie. The harness's recovery listener is its own (`sim/fleet/node.rs:417-454`) and does not retire connections at recovery end as `main.rs:3101-3103` does | both | harness-copies-match-shell |
| One TTL per run; no per-node configuration draw | both | mixed-ttl-fleet-safe |
| No scale-in (a node that never returns) or scale-out (a new id) mid-run | both | departed-member-released |
| No deploy in the system DST; no counter of judged deploys in the core DST | both | deploy-moves-by-max-age |
| No per-pass or watchdog `hint!` in the maintenance loop (`node_log.rs:6118, 6150`) | system DST | maintenance-phases-return |
| No unbounded stall of one bucket or peer call (`hang` stalls at most 15 s, below the 60 s watchdog) | system DST | maintenance-phases-return |
| No `hint!`/`Fact` at the maintenance watchdog, `OwnLog::write`'s timeout, or the live-predecessor refusal in `recover_predecessor` | system DST | maintenance-phases-return, own-log-publish-lands-when-healthy, boot-recovery-within-bound |
| No scripted all-node crash with simultaneous restart | system DST | simultaneous-restart-no-loss |
| No per-file ledger of injected storage faults; no ENOSPC to celld | system DST | storage-fault-classified |
| `RuntimeStopFailed` never sent (`NEVER event`); only Evict and Cleanup failures can produce it, which are legitimate | system DST | sweep-reaches-judged-situations |
| No marker of a client op still outstanding at the end of a run | system DST | client-op-bounded-response |
| No per-call bucket counters per (node, op kind, key); `read_bytes` keeps bytes only | both | bucket-ops-bounded-quiet |
| The core DST generates `WorkerRequest`, which production no longer sends (`actor.rs:1626-1642`, `#[allow(dead_code)] worker_route`) | core DST | none; it produces `worker-route-unauthoritative` noise (G14) |
| `SimStore` records no failed or unapplied request: an `unavailable` trip, a partitioned domain or a hang returns before `record` (`sim/io/store.rs:414-422`), so excuses that name a failed attempt cannot be computed (implementability C2) | system DST | lease-renewal-cadence, drain-token-released-by-stop |
| `SimStore`'s error vocabulary is only `Generic`, `Precondition`, `AlreadyExists` and `NotFound`, so misclassifications of other backend errors never arise | system DST | cas-outcome-matches-bucket |
| The store domain is the node name (`fleet/node.rs:218`), and process boot and kill times are not recorded beside `CoreView`, so writes cannot be attributed to one incarnation (implementability C4) | system DST | cas-outcome-matches-bucket, preserve-resume-after-claim |
| The harness sees only the status and message of a peer-auth refusal, not the `VerifyError` (`peer_routes.rs:106-116`) | system DST | peer-auth-no-member-refused |
| A core DST restart always comes at least one TTL after the crash (`world/faults.rs:334-348`), so the core's path against its own live previous lease never runs (coverage-balance F5) | core DST | boot-recovery-within-bound |
| Duplicated or reordered `/peer/log/append` frames and the hedged retransmission (`node_log.rs:2926`) are produced by the `network` extra, but nothing judges that a follower stores each frame once and gap-free, or that a peer-only partition degrades the leader within 1.6 s (V22) | system DST | none yet; an open gap for the next discovery pass |
| The replication child process's death or a failed 250 ms health poll fences the node (`main.rs:4525-4548`, `cell_runtime.rs:184-189`); neither DST models the child | neither | none proposed |
| Mixed binary versions during a rolling upgrade (S33, S54, the v0.4.1 wake migration, `wake_format::ensure_ready`); no DST runs two versions | neither | none proposed; `mixed-ttl-fleet-safe` is the only stand-in for a version whose difference is a constant |
| Size-dependent paths: payloads of a few bytes and one write per handler, so multipart puts (`bucket.rs:1560-1580`), 512 MiB recovery windows (V9) and multi-page LTX are never exercised | both | paged-restore-matches-full (multi-page objects) |
| Same-millisecond ties run in scheduling order in the core DST, where production's select is unbiased | core DST | none proposed |
| Core DST bucket faults stop at 20 s, so the probe and audit always run on a perfect bucket | core DST | none proposed |
| Assertion homes need plumbing, not just a `hint!`: `report_stopped_when_released` sees no stop mode, and `OwnLog::write`'s timeout and the maintenance watchdog run in detached tasks, so each needs a parameter or a `Fact` channel | system DST | maintenance-phases-return, own-log-publish-lands-when-healthy |
| The harness client times out each hop after 10 s (`sim/moonpool/wire.rs:38-40`) against a 30 s operation deadline, so a hang appears as an error, not as a long op | system DST | client-op-bounded-response |
| The fault VFS returns only `IOERR_WRITE`, `IOERR_READ` and a paged fetch code (`sim/io/sqlite_fault.rs:7-11`), so `IOERR_NOMEM` and `SQLITE_FULL` never reach the classifier | system DST | storage-fault-classified |
| `CELLD_LOG_WINDOW` is never set in the sim, so `StreamWindow` never runs | system DST | fleet-ack-backed-by-ensemble |
| The harness's recovery listener is its own copy and snapshots `recovering` per connection (`sim/fleet/node.rs:440-442`) | system DST | recovery-surface-stale, simultaneous-restart-no-loss |
| A low monotonic origin must stay above any suspend (`world/faults.rs:286-288` subtracts in u64) | core DST | mono-origin-invariant |
| No bucket throttling (429/503 with retry-after) or correlated brownout; no `StoreFaults` kind for it | both | none yet; an open gap (second evaluation) |
| No posture differential: the same client history under bucket and fleet durability is never compared | system DST | none yet; an open gap (second evaluation) |

## Already covered

Properties discovery proposed that match an existing check at the same strength:

| Considered | Existing check |
|---|---|
| A request sent after a lost record's repair is never answered from a lower epoch | `answer-after-repair` (core DST, enforced; `RepairUnderLiveOwner`) |
| A non-repair claim never lands on a lost record beside LTX; the first-claim LIST+PUT window | `claim-over-lost-record` (system DST, watched; `HideLtx`); `epoch-reused` (core DST, enforced); the window itself is accepted exception S14 |
| A repair is never written below the lost epoch | `repair-below-record` (system DST, watched) |
| A stale holder stops answering within ttl/2 of losing its record | `answer-after-repair`, `superseded-read` (core DST) |
| Epoch GC never deletes the chain's base | `base-deleted` (core DST, watched; `GcUnlisted`) |
| L0 GC deletes only covered, non-tip L0 | `l0-deleted-uncovered`, `l0-tip-deleted`, `l0-covered` (system DST, watched) |
| A bundle is deleted only when per-cell prefixes cover it | `bundle-deleted-uncovered` (core DST, watched; `GcUncovered`) |
| The core routes each request once per process | `answered-twice` (core DST contract, watched) |
| Release read-then-CAS never blanks another node's record | `epoch-reuse` (system DST, enforced), `epoch-regress` (system DST, watched); atomic in the core DST |
| No `Release(Ok)` after a halt in one step; no success after an asynchronous Halt on the paths the sims run | `fence-incomplete` (core DST, watched), `ack-unowned` (system DST, enforced) |
| Two writers through a late `RuntimeStarted` after a fence | `two-writers`, `unclaimed-runtime` (core DST, enforced), `one-writer` (system DST, enforced) |
| A reused snapshot losing acknowledged writes, in the core DST's model | `lost-write` at `replica_opened` (core DST, enforced; `StaleSnapshot`) |
| A release-ceiling breach | `State::validate` "handoffs exceeds release ceiling" (core DST); a load bound, not re-proposed |
| A request's capacity mark ends with it | `capacity-mark-leaked` (core DST, watched), which compares `capacity_requests` with `pending_requests` per step; its swarm seed 11 leak (request 174) is re-derived and is that check's finding, not `core-state-bounded-by-live-work`'s |
| Readiness waits for the fleet to settle and stays healthy (V16) | `ready-stuck` (core DST, watched; `GateReadsReleasedClaim`, `GateStopsAsking`) |
| One donor at a time | `donors-overlap` (core DST), `drain-token-overlap` (system DST), both watched |
| Drain lets running work finish for its grace (S59) | `work-cut-early` (core DST, watched; `CutWorkEarly`) |
| Two live epochs of one cell on disk after failed unlinks | `State::validate` (occupied counter, activation waiter queued twice), surfacing as `actor-panic` (system DST) and a panic (core DST); only the fault is missing |
| A cell reset on storage failure is served again after the fault heals | `liveness` (both DSTs, enforced), `kept-unreadable-base` (core DST, watched; `StartFailureUnreported`) |
| No eviction of a cell holding a WebSocket; an evicted cell's alarm stays covered (S58) | `evicted-pinned`, `uncovered-alarm` (core DST, enforced) |
| The fold and declared-loss bounds | `unjustified-loss` (core DST, watched), `declared-loss` / `declared-fork` (system DST, watched) |
| System-seed replay determinism | moonpool's `CELLD_SIM_CHECK_DETERMINISM` canary (`sweep.rs:122-128`) and the replay test (`tests.rs:298-312`); no divergence on seeds 4..7 (run) |
| A degraded log reopens within a bound (V22) | `reopen-stuck` (core DST, watched) |
| A wake entry is never deleted for one cell's id by another owner during a move (investigation) | Not a separate property: only `wake.rs:469` and `:620` delete `wake/entries/`, and an id carries its epoch, so a cross-owner republish of the same id is impossible; `wake-delete-retired-only` judges the rest |
| A follower's `state.json` read error that resets `sealed_to` (investigation) | Not a separate clause of `follower-ack-survives-crash`: it also resets `fragment_epoch`, so the next append must pass `adopt`, which requires the bucket record `Open` at that epoch (`node_log.rs:1589-1608`) |
| `request_cells` holds only pending requests, `active_requests` only active ones (evaluation) | Tautologies, not properties: `State::ledger()` defines pending as `request_cells` (`ledger.rs:138-139`); dropped from `core-state-bounded-by-live-work` |
| An alarm fires only when due, in the core (gap fill G2) | `alarm-not-due` (core DST, watched). Traced in seeds 53 and 49 to two core decision bugs (`lib.rs:3623-3625` staged-observation override; an `Armed` timer surviving a restore with `alarm: None`), masked in production by the runtime's due check (`js.rs:5151`). The watched kind stays; file the two core bugs |
| A Worker route is granted only while authoritative (gap fill G2) | `worker-route-unauthoritative` (core DST contract, watched; 7 of 500 seeds) is a simulator finding: seed 33 traced, `worker_request` (`lib.rs:2005-2050`) checks no authority, but production never sends `WorkerRequest` (`actor.rs:1626-1642`, `#[allow(dead_code)]`). Stop generating it in the core DST, or excuse the kind; if the path is revived, the core must gate it |
| Dead-node GC racing a restart deletes the successor's lease (gap fill G1) | `lease-delete-only-tombstone`; `departed-member-released` judges only the case nothing races |
| A deploy moving a working cell before its max age (gap fill G1) | `work-cut-early` (core DST, watched, `CutWorkEarly`) |
| A live owner's repair writes the record at the epoch it holds (gap fill G2) | `repair-below-record` (system DST, watched), `answer-after-repair` (core DST, enforced) |
| No fleet ack after an activation publish that never applied (gap fill G2) | End to end by `bucket-restore-holds-acks`, `lost-write` and `declared-loss` once a crash follows |
| `RuntimeStopFailed` naming a non-evict, non-cleanup stop, as its own coverage row (gap fill G1) | Its reach row is in `sweep-reaches-judged-situations`; the contract property was invalidated (see the row above and `Invalidated`) |
| The shell sends `RuntimeStopFailed` only for stops the core handles (gap fill G2; invalidated at the second evaluation) | The `unreachable!` at `crates/logic/lib.rs:5477`, surfacing as `actor-panic` (system DST) and a core panic (core DST). Traced and re-derived: only bounded evictions and cleanup stops report failure; Reset/Discard always returns `Ok`; Fence/CloseInPlace errors are untyped and its op is not indexed; Swap is untyped and unbounded. The shell mapping in `report_stopped_when_released` (`actor.rs:1323-1343`) belongs in a unit test; the `RuntimeStopFailed` reach row stays in `sweep-reaches-judged-situations` |
| A separate oracle check that a claim at epoch 1 never lands beside LTX (parallel run) | `epoch-reused` (core DST, enforced) fires at the same instant, because the oracle's newest epoch survives a lost record; it became `no-fresh-claim-beside-ltx`'s Extends |
| A repair past the gap that uses a stale `newest` under list lag (parallel run) | `LOST_RECORD_EPOCH_GAP` (2^20) puts the repair above every claimed epoch; `repair-below-record` (system DST) and `epoch-reused` judge what remains. The parallel run's probe saw such repairs (seed 133) with no violation |
| A restore into an epoch a later writer already uploaded, missed because `used_since`'s listing lagged (parallel run) | `epoch-restored-twice` (core DST, watched) and `two-writers` (enforced); the same fault as `restore-sees-proven-tip`, so not a separate property |
| Epoch GC and L0 GC under list lag (parallel run) | Out of scope: the docs require list-after-write for GC, so a lag there is a misconfiguration |
| Queue semantics (S61: purge never redelivers, a live lease is never returned) (evaluation) | Out of DST scope: `logic/queue.rs` is pure functions no DST workload drives; unit-test territory |

Considered and dropped for other reasons: the core trace hash across validated and unvalidated modes (`State::validate` is pure, so it has no catching power); a wall-clock-origin differential (the SUT legitimately keys wake entries by UTC minute; the monotonic-origin differential is `mono-origin-invariant`); extending `unresolved` into chaos (legitimate chained deadlines make the bound too loose); "the cell scope charset is the fence" (S62, a pure function for unit tests).

## Invalidated

- **runtime-stop-failed-contract** (gap fill G2, invalidated at the second evaluation). Its premise, that the shell sends `RuntimeStopFailed{Storage}` for Reset or Fence stops and so can reach the core's `unreachable!` at `lib.rs:5477`, is false by a trace re-derived independently (`evaluation/gap-fill-review.md` claim (b), `/tmp/dstr/rederive-gap.md`). Its planted bug is already caught by the `unreachable!` itself. The evidence file, with an INVALIDATED note and an Investigation Log, is `properties/invalidated/runtime-stop-failed-contract.md`.

## Bug-dense areas

Each area from `sut-analysis.md` §9:

| Area | Properties, Already covered entry, or reason |
|---|---|
| core-cell-op-slots | cell-op-reply-consumed, held-cell-record-agrees (both P3 after investigation: the five traced overwrites dropped replies for epochs already replaced); the ceiling breach is a load bound (Already covered); `cell-op-reply-consumed` is meaningful only unvalidated (re-derived: the real overwrite is at `lib.rs:5363-5365`) |
| lost-record-and-vouching | cas-outcome-matches-bucket, no-fresh-claim-beside-ltx (a lost record missed because the listing lagged); Already covered: `answer-after-repair`, `claim-over-lost-record`, `repair-below-record`; gap fill: owner-repairs-lost-record (V6), no-release-before-own-repair (S11), mixed-ttl-fleet-safe |
| clock-envelope | clock-envelope-enforced, authority-on-current-wall, lease-renewal-cadence, lease-expiry-regress-net-of-steps, recovery-claim-exclusive (the wall-clock recovery claim); gap fill: mixed-ttl-fleet-safe, mono-origin-invariant |
| node-log-recovery-fold | ltx-chain-links, recovery-claim-exclusive; fold and loss bounds Already covered (`unjustified-loss`, `declared-loss`); gap fill: maintenance-phases-return (#490), own-log-publish-lands-when-healthy, fleet-ack-backed-by-ensemble, boot-recovery-within-bound, simultaneous-restart-no-loss |
| dead-node-gc-delete | lease-delete-only-tombstone (P1 after investigation: fleet-posture leases start without a `log` field, the shape dead-node GC deletes) |
| bucket-retry-and-classification | cas-outcome-matches-bucket; the late-duplicate fault feeds lease-delete-only-tombstone and ltx-chain-links. ETag ABA: no property, because by reading no path writes the same `{node, epoch}` record twice. 429 and brownouts: a liveness gap with no property; gap fill: bucket-ops-bounded-quiet (request amplification); `SimStore`'s narrow error vocabulary is a gap |
| list-consistency-and-pagination | restore-sees-proven-tip, no-fresh-claim-beside-ltx, restore-under-list-lag (both safety properties fail under a scratch list-lag fault, run), wake-obsolete-entries-collected. Pagination of S3 itself happens below the `ObjectStore` trait, where no simulator boundary can show a page-boundary bug |
| wake-cleanup-and-alarm-coverage | wake-obsolete-entries-collected, wake-delete-retired-only; `uncovered-alarm` is enforced and its seeds are listed as a known core bug (Already covered); gap fill: alarm-consumption-not-repeated; `alarm-not-due` traced to two core bugs (Already covered) |
| storage-failure-classification | follower-ack-survives-crash; reset liveness and the kept base Already covered; ENOSPC and failed unlinks are gaps with no property; gap fill: storage-fault-classified (`runtime-stop-failed-contract` was invalidated: the `unreachable!` cannot be reached today, Already covered) |
| eviction-snapshot-reuse | opened-db-holds-acked; probably 0 reuses in the system DST today (by reading); needs the eviction source and a reuse hint |
| preserve-clean-reload | preserve-resume-after-claim, preserve-keeps-clean-reload; the bug's home is now a unit test of `prune_stale_live`; the core DST runs a deliberate copy |
| shell-multicall-windows | held-cell-record-agrees (the ambiguous-release Dormant over a blank record); release read+CAS and first-claim LIST+PUT Already covered; gap fill: harness-copies-match-shell (the hand-copied rules), recovery-surface-stale (the recovery listener) |
| shell-concurrency-atomics | ship-barrier-handshake-model, durability-ticket-credit-model, lease-renewal-cadence (lease starvation by long steps); async Halt Already covered as far as the sims reach |
| output-channel-holds | streamed-chunk-gated (the core half); the real per-channel holds need V8 (a gap) |
| forwarding-at-most-once | forward-runs-once; a production re-send below the modelled policy (`peer_tunnel.rs:447-460`) is suspected by reading; now `fails today (traced path)` after independent re-derivation |
| memory-pressure-walkdown | memory-walkdown-terminates, core-state-bounded-by-live-work |
| drain-shutdown-readiness | drain-token-released-by-stop, drain-left-record-taken-over (drain-only seed 3 also showed that `stop-unsealed` judges `Stop::sealed`, not the bucket's log state, so a skipped seal passes it); the readiness gate is Already covered by `ready-stuck` in the core DST; no total-stop bound was proposed, because the system DST cannot reach fleet scale (V15); gap fill: grace-work-not-cut (the real drain grace), deploy-moves-by-max-age |
| gc-deletes | bucket-restore-holds-acks, ltx-chain-links; Already covered: `base-deleted`, `l0-*`, `bundle-deleted-uncovered`; gap fill: maintenance-phases-return (a blocked ticker stops every GC phase), paged-restore-matches-full |
| liveness-bounds | takeover-within-bound, no-false-failure-when-quiet, drain-left-record-taken-over, memory-walkdown-terminates. V5 is takeover-within-bound with its own bound; V13 and V14 are `unresolved`/`unanswered`; V9, V12 and V15 need scale neither DST reaches; V22 is `reopen-stuck`; gap fill: maintenance-phases-return, boot-recovery-within-bound (V9 ladder, V12), client-op-bounded-response (V13 in the system DST), departed-member-released, deploy-moves-by-max-age (V23), owner-repairs-lost-record (V6); `sweep-reaches-judged-situations` gates the never-reached probes |

## Assumptions

- Evidence files cite scratch outputs under `/tmp/dstr/` and `/tmp/dst-research-probes/`. Copies are kept, with the same layout, in `.amp/in/orb-backup/dst-research-scratch/` (git-ignored; files over 3 MB, mostly full traces, were left out and can be regenerated with the commands in `simulator-inventory.md`).

- Claims are by reading at commit 5a29764 unless the entry cites a run, a probe or a trace. Runs used the shared validated core binary (`target/sweep/sweep/celld-sim`) and the shared dev-profile system DST binary (`target/internal/debug/deps/celld-a6e349bb2efe46a7`); the only unvalidated core build was the wildcard evaluator's (W4: swarm 0..299, no new check tripped on the validated failures), so no property's own behaviour in the unvalidated mode was observed.
- Sweeps were small (at most 500 core seeds and 100 system seeds per configuration) because the machine has 2 cores. Hit rates such as "6 of 100 seeds" are estimates; none comes from a 100k sweep.
- Coverage thresholds (`at least k per n seeds`) are proposals sized from those small runs, to be calibrated when each check is built.
- New system-DST monitors that judge after the run draw nothing from moonpool's stream, so trace hashes are unchanged; every new fault, workload or extra must draw from its own stream or draw nothing while off, as AGENTS.md requires.
- The project's `Mutation`s change only the shell or the bucket. Planted bugs that are core changes are for evaluation (or a unit test in `checks/`), not entries in `every_planted_bug_is_caught_by_its_check`.
- The list-lag model (imported from the parallel run) is time-based and per prefix: a listing at t sees each prefix as it stood at t − L, and with `FOREIGN` a node sees its own uploads at once, recovery uploads counting as the recovering node's. That is "only in the region of the write" with every node its own region, the harshest multi-region shape; with own uploads lagged too, the parallel run saw 115 of 200 seeds fail at 250 ms instead of 7. Real stores may lag per object, which a one-list prefix cannot show.
- The list-lag runs in this thread used an unvalidated build of the parallel run's scratch patch outside the tree; with lag 0 it reproduces the stock unvalidated binary exactly (swarm 0..200, trace hashes on seeds 5, 53, 152). Validated runs were not made. The parallel run's path counts and its system-DST statements are theirs, by reading or by their runs, and were not re-tallied here.
- `object_store` retries unconditional PUT and DELETE as `bucket.rs:660-678` configures; this was not verified against `object_store` 0.12's source.
- Production behaves like the core DST after a VM suspend (tokio timers on `CLOCK_MONOTONIC`, `RequestAt`/`OutputAt` without wall time); the production stamping code was not read for every event.
- The two model-check properties rest on production running the ship loop and the maintenance watcher as separate tasks on a multi-thread Tokio runtime (`main.rs:3175`), confirmed by reading during the investigation.
- The investigation agents' claims are labelled run or by reading in each evidence file's Investigation Log; this synthesis did not re-run their probes.
- `fails today` is used only where an evidence file cites a run or a traced path. A traced path that changed a status at evaluation was re-derived by an agent other than its author (`/tmp/dstr/rederive-forward.md`, `/tmp/dstr/rederive-eval.md`); evaluator claims without a probe or a re-derivation became open questions, not changes (see `evaluation/synthesis.md`).
- Gap-fill properties (G1, G2) are at discovery stage: most of their open questions are untagged and uninvestigated. The second evaluation (`evaluation/gap-fill-review.md`) reviewed all 20, including the two new categories (Coverage gates, Differential).

## Open Questions

- Should the system DST's sweeps keep printing every finding as `WATCH` until a 100k moonpool sweep is clean? It decides whether a system-DST property can be "enforced" at all in the near term, or only asserted in named tests.
- Several properties are blocked on harness changes rather than checks (paginated `SimStore`, the preserve extra, step-time recording, the `cut_pending_graces` interaction). Should those harness fixes be scheduled before any of the dependent checks?
- Should the shell's per-channel output holds (`js.rs`) get a V8-backed test home, given that no DST can run them?
- Is the ±2 s never-healing step walk in the system DST intended? It places most system seeds outside the clock envelope, which weakens every clock-dependent check there.
- Is a multi-region Tigris Global or Dual-region bucket a supported deployment, given that Tigris documents cross-region conditional writes as possibly evaluated against stale state? It decides whether `docs/guarantees.md:21-24` should withdraw the multi-region advice, and how strong the list-lag fault of `restore-sees-proven-tip` and `no-fresh-claim-beside-ltx` must be: a faithful one also lags GETs and CAS preconditions. `(needs human input)`
- How long does a cross-region LIST actually lag on a Tigris Global or Dual-region bucket, and does any other qualified store lag LIST? Vendor docs are the only source; the answer decides the priority of `restore-sees-proven-tip` and whether `no-fresh-claim-beside-ltx`'s 3 s failures are theoretical. `(needs human input)`
- Should restore carry an expected tip (the proven position recorded at release), or should the docs require list-after-write for restore too? It decides the fix for `restore-sees-proven-tip`.
- Is the monotonic-only `node_authoritative` deliberate, so that `docs/guarantees.md:406-407` and the `lib.rs:1001-1009` comment are what is wrong? It decides whether `authority-on-current-wall` lands as a core bug or as a docs fix plus its leased-release half. `(needs human input)`
- Should a forward refused by a draining or preserving target, before any handler ran, be re-dispatchable like `NotOwner`? It decides an excuse of `no-false-failure-when-quiet` and touches S48. `(needs human input)`
- Should `stop-unsealed` judge the bucket's log state instead of `Stop::sealed`? Drain-only seed 3 reported `sealed: true` while `nodes/n0.json` stayed `open`, which turned a drain into a 16 s takeover recovery.
- Do `clock-envelope-enforced` and `authority-on-current-wall` share one answer? Their excuses encode opposite readings of a VM suspend (wildcard W5): if routing must check the published expiry, the former's suspend excuse shrinks to releases whose route was granted before the expiry; if monotonic-only authority is intended, the latter keeps only its leased-release half. One decision updates both entries. `(needs human input)`
- Should `send_inner` replay a request at all once it may have been written? The RPC path's comment (`main.rs:1408-1410`) says no, the code says yes; it decides the fix for `forward-runs-once`. `(needs human input)`
- Should `CELLD_TTL_MS` be documented as fleet-uniform, or should the lease record carry `ttl_ms` so that a finder holds for max(own, owner's)? It decides whether `mixed-ttl-fleet-safe` is a docs fix or a core bug. `(needs human input)`
- Should the core DST stop generating `WorkerRequest`, which production no longer sends, so that `worker-route-unauthoritative` stops reporting a simulator-only path?
- Who files the two core bugs behind `alarm-not-due` (seeds 53 and 49), and should the core gate `FireAlarm` on its own due test rather than relying on the runtime's?
- The watched `claim-during-shutdown` (11 of 500 seeds) and `stranded-on-kept-record` (3 of 500) are still untraced (coverage-balance G14). Should they get the same one-seed triage as `alarm-not-due` before the next discovery pass?
- Which biases in `evaluation/synthesis.md` should redirect discovery: shell code outside both simulators (`js.rs`, `storage.rs`, `runtime.rs`), properties that test hand copies, mixed configuration and membership, validated-mode blindness, or the harness-first ordering?
- Is a TTL change by rolling drain a supported operation? It sets the priority of `mixed-ttl-fleet-safe` (P1 if yes) and whether its fix is a docs note or `ttl_ms` in the lease record. `(needs human input)`
- Should a posture differential (the same client history's acknowledged results under bucket and fleet durability) and a bucket-throttling fault (429/503 with retry-after) be discovery focuses? The second evaluation found both missing; they are simulator-gap rows, not properties yet.
- The V22 gap (a follower stores each `(session, seq)` frame once and gap-free under the `network` extra's duplication and reordering; a peer-only partition degrades the leader within 1.6 s) is still unfilled after the gap fill. Should it be the next discovery focus?
