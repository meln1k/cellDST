# held-cell-record-agrees — a cell the core holds is named by its record

Agent P2. Owned areas: core-cell-op-slots, shell-multicall-windows.

## What led to it

- The core's single-valued per-cell slots (`releasing`, `handoff`, `confirming`) hold 4 of the 7 `KNOWN_CORE_PANICS`, which is 317 of the 346 validated lines in `crates/sim/known-failures.txt`.
- Each of those bugs is caught only by `State::validate` (`crates/logic/lib.rs:1386-1796`). That function is compiled out of the unvalidated mode and of release builds, which is why the unvalidated mode fails just 4 of 10 000 seeds.
- No check asks what the bookkeeping break leads to in the fleet. One concrete consequence to judge: the core believes it holds a cell, Resident or Dormant at epoch E, while the bucket record no longer names (node, E). The reverse also matters: the record names the node while the core has forgotten the cell.
- Mechanisms:
  - An unconditional `cell.releasing = Some(op)` overwrites an op still in flight (`lib.rs:5365, 6090, 6212`). `take_cell_op` (`lib.rs:1817-1824`) then drops the late reply, as traced in swarm 133 (sut-analysis §4.1).
  - An ambiguous release on a node that is not draining. `owner_released` (`lib.rs:5171-5240`) settles only on `Applied`, or on `Rejected` while handing off. `release_owner` (`crates/celld/ownership_store.rs:978-991`) is a read followed by a CAS, and the shell maps any error to `Failure::Definite` (`actor.rs:374-385`). If the CAS applied and its response was lost, the cell stays `Dormant` while the record is blank (`node:""`). By reading, nothing retries that release on a node that is not draining.
  - Probe (run): core swarm seeds 0..59 with `--trace`. Seed 30 has `OwnerReleased { op: 102, result: Err(Definite) }` for `ReleaseOwner c2 e3` (n2, t=9043), and n2 then gets requests for c2. The trace does not show whether the bucket applied the release. File: `/tmp/dst-research-probes/p2-order/core/s30.trace:2836-2844`.

## Check

- **Kind:** always, with excuses. It is a **simulator monitor** in the core DST (`crates/sim/src/world/judges.rs`, a new `judge_holdings` called on the 1 s load sample), using `State::ledger()` against the bucket's ghost owners (`crates/sim/src/store.rs` `owners`).
- **What fails:** for every authoritative, unfenced process and every cell the ledger shows as `Resident{epoch E}` or `Dormant{epoch E}`, the bucket's record must name (this node, E). A miss counts only if it persists for more than 2 load samples with **no op in flight for that cell** (no `ReleaseOwner`, `CasOwner`, `RepairOwner` or `AdoptReleased` pending in the shell), so that a mid-transition state is not flagged.
- **Excuses:**
  - a lost-record fault on that cell (`lost_record.rs`);
  - a node not authoritative (its lease has lapsed, and a takeover by another node is legitimate);
  - a declared loss.
- **Second half, run in a quiet fleet only:** a record that names an authoritative node whose core does not know the cell at all.

The system DST can run the same check from `CoreView` handoff phases (`sim/fleet/core_view.rs`), as `judge_stop` does at `shutdown.rs:171-195`, but only at the end or at exit.

## Failure scenario

1. A rebalance stop overwrites an in-flight `ReleaseOwner{E2}`.
2. A request re-claims the cell at E3.
3. The late release reply is dropped.

Alternatively, an ambiguous release leaves the cell `Dormant` over a blank record. In both cases the node's `owned_cells` counts a cell it does not own, which skews placement and capacity. A later wake has to re-read the record. **(I1)** By reading, every wake path does re-read: they all go through `admit_or_queue_activation` → `begin_cold_route` → `ReadOwner` (`crates/logic/lib.rs:2080-2106`). So the cost is capacity and placement, not a served stale epoch. In the core DST the ambiguous-release case arises as `Err(Ambiguous)`, not `Err(Definite)`: a `Definite` failure never applies there (`crates/sim/src/world/bucket.rs:255-256`). Seed 70 is an example; seed 30's release did not apply.

## Relation to existing checks

Extends `State::validate` (`indexed cell op … has no owning slot`, `confirming cell … left the owner read in …`), and the watched `stranded-on-kept-record`, `released-open` and `dormant-replica-open`. Those judge the core's internal consistency. This one judges the core against bucket ground truth, and it works in the unvalidated mode, where validate is off.

## Planted bug

The core DST plants bugs only in the shell or the bucket, so the bug goes on the shell side: `Mutation::DropReleaseReply`, in which the simulated shell answers `OwnerReleased{Err(Definite)}` after applying the release (a lost response that is always applied). If the excuses are right, this is still a legal world, so it is a coverage driver rather than a mutation. The real planted bug for the core is reverting `owner_released` to keep a cell Dormant on `Rejected` even while handing off. That bug lives in the core, so per AGENTS.md it would be pinned by a unit test in `checks/` rather than by a `Mutation`.

## From I1 (open-question investigation)

- **Every wake of a Dormant cell re-reads the record (by reading).** All of these paths call `admit_or_queue_activation` (`crates/logic/lib.rs:2094-2106`):
  - a request (`:3927-3931`);
  - an alarm timer (`:3483-3493`);
  - a wake hint (`:3995-3997`);
  - the end of a balancing move (`owner_released`, `:5228-5234`);
  - the activation pump (`:2129-2132`).

  `admit_or_queue_activation` always reaches `begin_cold_route`, which issues `Effect::ReadOwner` (`:2080-2092`), and the claim then takes a fresh epoch through a guarded CAS. The only Dormant path that answers without a read is the ownership-only handoff request (`:3902-3907`), and the handoff that path belongs to has just adopted the cell. **A mismatch therefore costs placement and capacity (`owned_cells`), not a served epoch nobody owns.** The impact is P3.
- **Seed 30's release did not apply.** In the core DST, a `Failure::Definite` never applies: `fate` pairs `Definite` with `applies = false` (`crates/sim/src/world/bucket.rs:255-256, 266`). The trace agrees (run, `/tmp/dst-research-probes/i1/t.30`): after the `OwnerReleased{op:102, Err(Definite)}` at t=9043, reads of c2 at t=9697, 9739, 10376 and 11177 return `node: Some("n2"), epoch: 3, etag: "36"`, the record unchanged.
- **The state "Dormant over a record that names someone else" is reached today, through `Ambiguous`.** Production maps every release error to `Definite`, an applied CAS with a lost response included (`crates/celld/actor.rs:376-384`). The core DST instead produces an applied release as `Err(Ambiguous)` (store lost-response or slow call, `bucket.rs:258-262, 271-272`). The core treats the two failures alike: `owner_released` settles only on `Applied`, or on `Rejected` while handing off (`lib.rs:5193-5195`).

  Probe (run, core swarm 0..80 with `--trace`): only seed 70 has an `OwnerReleased{Err(Ambiguous)}`.
  1. n2 sends `ReleaseOwner{op:58, c1, e1}` at t=14367.
  2. n0 reads c1 blank at t=15153 (`node: None, epoch: 1, etag: "41"`), so the release applied.
  3. n0 claims epoch 2.
  4. n2's reply arrives as `Err(Ambiguous)` at t=29367, 15 s later.

  n2 was draining, and an `AdoptReleased` followed at t=29405. A non-draining node would keep c1 Dormant over a record naming (n0, e2). No seed in 0..80 showed that non-draining case.
- **What the persistence filter has to cover.** The in-flight release masked the mismatch for the full 15 s store timeout (`STORE_TIMEOUT_MS`, `bucket.rs:22`). That window is excused by the "op in flight" filter. The mismatch is judged once the reply settles.

## From evaluation (synthesis, 2026-12-28)

- dst-fit F3: relabelled New; `released-open` and `dormant-replica-open` (`world/judges.rs:81-115`) compare local databases, not the bucket.
- Implementability C3: the excuse needs per-cell op kinds that `State::ledger()` does not expose.
- Wildcard W4 (run): swarm 0..299 validated vs unvalidated, the 10 validated failures trip nothing new unvalidated; this monitor is what would look where their harm lands. Priority stays P3.

## Open questions

- Does any 500-seed core sweep reach a **non-draining** Dormant cell over a record that no longer names it, after an `Err(Ambiguous)` release? Seed 70 reached it only on a draining node. (partial: reachable by reading through `bucket.rs:258-262` and `lib.rs:5193-5195`; not observed in 0..80.) It matters because it decides whether the check needs the coverage driver (`DropReleaseReply`) to fire at all.

### Investigation Log

#### Q1: Does a Dormant cell's wake re-read the record before it serves?
- **Examined:**
  - every `Phase::Dormant` match in `crates/logic/lib.rs`;
  - `admit_or_queue_activation` (`:2094-2106`), `pump_activations` (`:2108-2137`) and `begin_cold_route` (`:2080-2092`).
- **Found:** every wake goes through `ReadOwner`, then a fresh-epoch CAS. The handoff-request arm (`:3902-3907`) answers without a read, but only right after an adoption.
- **Not found:** any path that serves a Dormant cell's stored epoch without a read.
- **Conclusion:** resolved. A mismatch costs capacity and placement. Priority P2 → P3.

#### Q2: In core swarm seed 30, did the bucket apply `ReleaseOwner{op:102, c2, e3}`?
- **Examined:**
  - `World::fate` (`crates/sim/src/world/bucket.rs:241-286`);
  - the seed 30 trace, re-run with `$B --swarm --seed 30 --trace`.
- **Found:** a `Definite` failure never applies in the core DST, and later reads of c2 show the unchanged (n2, e3, etag 36) record.
- **Not found:** nothing missing.
- **Conclusion:** resolved. It did not apply. The applied-but-failed state comes from `Err(Ambiguous)` releases (seed 70) instead. Production's `Definite`-and-applied (`actor.rs:376-384`) is never generated, which is why the `DropReleaseReply` coverage driver is still useful.

#### Q3: Is "no op in flight for 2 samples" a tight enough excuse, given ambiguous-claim reconciles?
- **Examined:**
  - `owner_cas_completed` (`lib.rs:4841-4955`);
  - `Phase::ReconcilingAcquire` (`:202-206`);
  - `phase_op` (`:7690-7706`) and `phase_owned_epoch` (`:7712-7724`).
- **Found:**
  - A reconcile keeps the cell in `ReconcilingAcquire` with an op in flight (a `ReadOwner`). Out of reconciles, the cell goes to `Inactive` (`:4943-4949`). Neither phase is Resident or Dormant, so the check never judges a reconciling cell.
  - A pending release can mask a mismatch for up to 15 s (seed 70). After it settles, the state is static, so a 2-sample filter does not fire on a transition.
- **Not found:** a legitimate Resident or Dormant state, on an authoritative node with no op in flight, whose record names another (node, epoch). Not validated by a sweep with the monitor.
- **Conclusion:** resolved by reading. The filter suffices. Reconciles are out of scope by construction.

#### Q4: Does a core sweep reach a non-draining Dormant cell over a record that no longer names it, after an `Err(Ambiguous)` release?
- **Examined:**
  - `World::fate` (`crates/sim/src/world/bucket.rs:258-262, 271-272`), which turns an applied release with a lost response or a slow call into `Err(Ambiguous)`;
  - `owner_released` (`crates/logic/lib.rs:5193-5195`), which settles only on `Applied`, or on `Rejected` while handing off;
  - a probe over core swarm seeds 0..80 with `--trace` (run; see "The state ... is reached today" above).
- **Found:** only seed 70 has an `OwnerReleased{Err(Ambiguous)}`. Its node, n2, was draining, and an `AdoptReleased` followed at t=29405.
- **Not found:** a non-draining node keeping a cell Dormant over a record that names another (node, epoch) in 0..80. No 500-seed sweep was run.
- **Conclusion:** `(partial: reachable by reading; not observed in 0..80)`. A 500-seed sweep with the monitor, or the `DropReleaseReply` coverage driver, settles it.
