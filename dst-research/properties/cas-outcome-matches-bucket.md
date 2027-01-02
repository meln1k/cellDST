# cas-outcome-matches-bucket — a conditional write the shell reports as not committed did not commit

Agent P1 (focuses: protocol and interface contracts, data integrity). Owned areas: bucket-retry-and-classification, lost-record-and-vouching (the claim and repair outcomes).

## What led to it

- **The contract** (S42, `crates/celld/bucket.rs:20-26`, `:212-262`). `put_cas` answers `Ok(None)` only for a clean `Precondition`/`AlreadyExists` (`is_clean_cas_rejection` `:217`, used at `:1063` and `:1464`). Every other error stays ambiguous. For the lease, `cas_write_did_not_commit` (`:244-262`) additionally treats `Unauthenticated`, `PermissionDenied`, `NotFound`, `InvalidPath`, `NotSupported`, `NotImplemented` and `UnknownConfigurationKey` as "did not commit". The lease path uses it at `ownership_store.rs:1072-1081`, mapping to `LeaseCasError::NotCommitted` and so skipping the read-back.
- **The comment admits that the line is delicate.** `Error::Generic` "carries every 5xx, every timeout and every connection failure", and is kept out "on purpose" because upstream hides the connect kind (`bucket.rs:237-243`). A future "a refused connection wrote nothing" optimisation is exactly the regression this property catches.
- **Why it matters.** A claim or lease CAS that applied but is reported as `Rejected` or `NotCommitted`:
  - leaves a record naming a node that does not act as owner;
  - or, for a lease, has the core proceed with a stale etag (fence on a mismatch);
  - or, worse, the core retries a claim believing it lost, and acts on a later read.

  An `Applied` that did not apply would let the core serve on a claim that never landed. That is the two-writers shape, which `one-writer`/`epoch-reuse` catch only if a second claimant actually races.
- **What the core DST can see.** Its shell re-implements the fate of each call (`crates/sim/src/world/bucket.rs:242-287`), so a bug in `bucket.rs`'s classification is invisible there.
- **What the system DST can see.** It runs the real `bucket.rs` over `SimStore`, which returns `Generic` for both "unreachable" (not applied) and "the response was lost" (applied) (`sim/io/store.rs:400-445`). Each `Mutation` records `domain`, `op`, `path`, `e_tag` and `answered` (`store.rs:448-462`). That is the ground truth.
- **Run** (grep of the baseline logs, `/tmp/dst-research-probes/sys/*.txt`, bucket 0..100 plus fleet swarm 0..100). The ambiguous branch is reached often, so the property has data:
  - `node-lease CAS ambiguous … the store was unreachable`: 2084;
  - the same, `the response was lost`: 9;
  - `ownership CAS ambiguous … unreachable`: 25, and `… response was lost`: 11.

  None was misreported, which is expected: the property should hold today.

## Check

- **Kind:** always. It is a simulator monitor in the system DST (`crates/celld/sim/fleet/props.rs`, or a new `props/cas.rs`).
- **Data:**
  - (a) every conditional mutation in `SimStore` for `cells/*/own.json`, `nodes/*.json` and `drain/token.json`, with its domain, time and `answered`;
  - (b) the core's view of each outcome, from the audit history (`Fact::Applied.detail`, the `{event:?}` text, for `OwnerCasCompleted`, `NodeLeaseCasCompleted { result: Result<LeaseCasOutcome, Failure> }` (`crates/logic/types.rs:649-652`) and `OwnerRepaired`), paired with the `CasOwner` fact that issued the op (`core_view.rs`).
- **Rule:** for each completed op on process P for key K, in the window [issue, completion]:
  - an outcome of `Rejected` or `NotCommitted` (Definite) requires that **no** mutation from P's domain on K applied in the window;
  - an outcome of `Applied` requires that **one** such mutation applied.

  `Ambiguous` is always allowed. A violation is **cas-misreported**.
- **Simpler variant** (an SUT assertion): under `celld_internal_tests`, `put_cas` asks the `SimStore` (through a per-request id) whether its write applied, and asserts that `Ok(None)` implies not applied and `Ok(Some)` implies applied. That variant catches only `bucket.rs`. The monitor also catches the `ownership_store`/actor mapping to `Failure`.
- **Excluded:** `ReleaseOwner`. `release_owner` maps every error to `Failure::Definite` on purpose (`ownership_store.rs:978-991` via `actor.rs:374-385`, comment "needs no reconciliation"). Its consequence is judged by P2's `held-cell-record-agrees`.

## Planted bug

`Mutation::GenericNotCommitted`: add `Error::Generic { .. }` to `cas_write_did_not_commit`, the "a 5xx/timeout wrote nothing" optimisation the comment warns against. With `lost_response` at 5‰ (`run.rs:50-60`), a renewal that applied is reported as `NotCommitted`. A sibling: add `Generic` to `is_clean_cas_rejection` (claims).

## Relation to existing checks

New. No check judges a reported outcome against the bucket. `one-writer` and `epoch-reuse` (enforced) catch only the consequence where a second writer appears. The `BlindCas` mutation is a store bug, the opposite side.

## Caveats

- Pairing an op with its mutation needs the op's key and domain. `Fact::CasOwner` carries the cell and epoch. The lease CAS has no `Fact` of its own, only the `Applied` event text.
- ~~Requests can apply after their caller gave up~~ (I2, by reading `store.rs:385-433`). A conditional write is never retried (`retried = false`), so a hang that did not apply returns a timeout without applying (`Hang::draw`: `answered = retried && …`). A hang that did apply applies **before** it stalls. So a conditional mutation always lies inside its own request's [send, answer], and therefore inside the core's [issue, completion].

## Findings from the open-question investigation (I2)

- **The lease `NotCommitted` branch is unreachable today.** `SimStore` fails a conditional PUT only with `Generic` (unreachable, response lost, timed out: `store.rs:140-145`), `AlreadyExists` or `Precondition` (`:497-510`). `cas_write_did_not_commit` matches none of them (`bucket.rs:244-262`). So the lease half judges `Applied`, `Rejected` and `Ambiguous` only. "node-lease CAS did not commit" (`actor.rs:415-418`) appears 0 times in the 200+ baseline seeds (grep of `/tmp/dst-research-probes/sys/*.txt`). The planted bug `GenericNotCommitted` is what opens the branch, so the check still catches it, but no non-mutated run exercises `Definite` on the lease.
- **Matching works without a request id** (Investigation Log Q1). For a lease `Applied { etag }`, the match is exact by etag. For everything else, (domain, key, [issue, completion]) is unambiguous for the lease, because a process has one lease write in flight. For owner CAS it is not unambiguous (next bullet).
- **The drain token is out of scope** (Investigation Log Q3).
- **The owner half needs a request tag.** A cell keeps separate op slots: the phase op, `releasing`, `restoring` and a firing alarm (`crates/logic/lib.rs:1666-1676`). `CasOwner`, `RepairOwner` and `ReleaseOwner` each get an `OperationDeadline` (`lib.rs:2919-2944`), after which the core can issue a new op while the old request is still in flight. So two same-domain windows on one `own.json` can overlap. The owner half needs either a per-request tag on `Mutation` (the shell's op id, carried to `StoreClient` under `celld_internal_tests`) or the SUT-assertion form.

## From evaluation (synthesis, 2026-12-28)

- dst-fit F2: the classifier plant is unit-test territory; a readback plumbing plant replaces it. The narrow `SimStore` error vocabulary is listed as a simulator gap.
- Implementability C4: the store domain is the node name, so windows are restricted to the process lifetime.

## Open questions

None.

### Investigation Log

#### Is there a stable id that ties a `SimStore` request to the shell call that issued it?

- Examined: `crates/celld/sim/io/store.rs:57-66` (`Mutation`: `at_ms`, `domain`, `op`, `path`, `e_tag`, `answered`), `:385-433` (`StoreClient::request`), `:566-580` (`put_opts`: `retried = !conditional`), `:271-305` (`Hang::draw`), `:497-516` (an applied put records the `e_tag` string it returns); `crates/celld/ownership_store.rs:1060-1086` (the lease `Applied { etag }` carries the stored etag); `crates/logic/lib.rs:2638-2653` (`begin_node_lease_write` sets `NodeAuthority::Writing { op, .. }`, so there is one lease write per process at a time); `crates/celld/sim/fleet/core_view.rs:115-117` (facts are stamped on the world wall clock, like the `Stamp` of a mutation, `store.rs:404-409`).
- Found:
  - No request id exists. A conditional write is never retried, and it applies only between its send and its answer.
  - A lease outcome `Applied { etag }` pairs exactly with the mutation of that `e_tag`.
  - A lease `Rejected` or `Ambiguous` pairs by (domain, `nodes/<n>.json`, [issue, completion]), and that is unambiguous because only one lease write is in flight per process. Another domain's write to the same key, such as a GC tombstone, has a different domain.
- Also examined: `crates/logic/lib.rs:1666-1676` (a cell's separate op slots: phase op, `releasing`, `restoring`, a firing alarm) and `:2905-2944` (`OperationDeadline` on `CasOwner`, `RepairOwner`, `ReleaseOwner`).
- Found: for `own.json`, a process can have a release op in its `releasing` slot beside a phase op. After a deadline expires an op, the core can issue a new op while the abandoned request is still in flight. Same-domain windows on one key can therefore overlap.
- Not found: a per-request tag anywhere on the store path.
- Conclusion: resolved (by reading). The lease half matches exactly without a tag. The owner half needs a per-request tag on `Mutation` (the shell's op id, carried to `StoreClient` under `celld_internal_tests`), or the SUT-assertion form in `put_cas`.

#### Does `Applied.detail` print the `NodeLeaseCasCompleted` result and its op, or is a new `Fact` needed?

- Examined: `crates/celld/core_audit.rs:84-100` (`Applied.detail`), `:169-180` (`detail: format!("{event:?} => {effects:?}")`); `crates/logic/types.rs:399-403, 433-437, 565-569` (`CasOutcome`, `LeaseCasOutcome`, `Failure` derive `Debug`), `:649-660` (`NodeLeaseCasCompleted { op, now_mono_ms, result, stamped_log_state }`), `:1251-1259` (`CasNodeLease { op, guard, record, authority_expires_ms }`); `crates/celld/actor.rs:404-430` (`NotCommitted` → `Failure::Definite`, `Ambiguous` → `Failure::Ambiguous`).
- Found:
  - `detail` is the derived `Debug` of the whole event and of every effect. So an issuing event's detail contains `CasNodeLease { op: OpId(..), guard: .., record: NodeLeaseRecord { node: .., .. } .. }`, and the completion's detail contains `NodeLeaseCasCompleted { op: OpId(..), result: Ok(Applied { etag: .. }) | Ok(Rejected) | Err(Definite) | Err(Ambiguous), .. }`.
  - For the lease, `Err(Definite)` means `NotCommitted` and nothing else.
  - So the lease half can be judged from today's facts by parsing `Debug` text.
- Not found: a structured `Fact` for either side.
- Conclusion: resolved (by reading). No new `Fact` is *required*. A `Fact::CasNodeLease { op, node }` plus a completion fact is recommended, because parsing `Debug` output breaks on any field rename.

#### Should `drain/token.json` be in scope?

- Examined: `crates/celld/drain_token.rs:1-12` (module docs: "The token is advisory"), `:100-128` (`try_claim`: `Ok(None) | Err(_) => None`), `:185-290` (`renew` reads back on `Err`; `release` logs only).
- Found:
  - The drain token's outcomes never reach the core. There is no `Effect` or `Event` for it.
  - Its classification is `Bucket::put_cas`'s, the same one the owner claims use.
  - Its callers deliberately treat an ambiguous claim as "not acquired" and bound the residue by the 120 s TTL. A misreport costs only serialization of donors, which the module accepts by design: an unserialized handoff is "strictly better than a forced exit".
- Not found: any safety decision taken from a drain-token outcome.
- Conclusion: resolved (by reading). Out of scope for the monitor. `put_cas`'s classification is still covered by the SUT-assertion variant, which judges every `put_cas` caller, the drain token included.
