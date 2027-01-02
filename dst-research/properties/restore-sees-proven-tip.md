# restore-sees-proven-tip — A restore never opens without a bucket-proven write because its listing lagged

Imported from a parallel dst-research run at the same commit (thread https://ampcode.com/threads/T-01a2b8da-b569-7159-b94f-2456b8ef27d2, discovery G1: "bucket listing as a correctness dependency", bug-dense area 10, H1, S7), and merged with this run's `list-lag-contract` (agent P1, investigation I2), which it replaces. The probe was reproduced in this thread; see the Investigation Log.

## The property

No database of a cell opens at epoch E+1 without a write acknowledged at an epoch ≤ E when the bucket's LIST lags its writes, as the multi-region Tigris deployment that `docs/guarantees.md:17-24` allows (GC off) does.

## What led to it (parallel run, by reading)

- Restore trusts one `list_with_delimiter` plus per-level `list_with_offset` and nothing else (`crates/celld/ltx_repl.rs:2301-2338`, `crates/ltx/src/client/epochs.rs:55-112`, `crates/ltx/src/client/object_store.rs:788-830`).
- An empty listing on a non-fresh claim opens an empty database (`ltx_repl.rs:2467, 2617`).
- `RestoreSpec` (`crates/logic/lib.rs:89-110`) carries epoch, fresh, took_over, resume_local and prior, and no expected tip. Nothing tells the shell how far the chain must reach.
- The restored epoch's snapshot or continuation fences the missed writes out of every later chain, so the loss is permanent (seed 152 in the parallel run: the same writes are also missing at epochs 6 and 7).
- The parallel run's explanation of why releases are exposed: drains, rebalances and eviction releases restore within milliseconds of the donor's last upload, "with no lease wait to outlast the lag", while takeovers wait a lease. This is their claim, by reading. The trace reproduced here qualifies it: in seed 152 the successor's claim and restore after an applied release are classed `took_over: true` (see the Investigation Log), so the window is "a claim shortly after a release", whatever the core calls it.

## Check

- **Kind:** always, at the fact, core DST.
- **Judges:** the existing `lost-write` at `Checker::replica_opened` (`crates/sim/src/checks.rs:1155`, kind at `:1200`), with `stale-read` (`:1049`) for answers from the short database and `torn-restore`, `unrestorable`, `two-writers` for other shapes.
- **New watched classifier** `restore-listing-behind` in `checks.rs`, fed from `world/bucket.rs` `StoreReq::ReadChain`: the chain the SUT listed is shorter than `Store::chain_below` at the same instant. It stays watched, because losing an unacknowledged write is allowed (`docs/guarantees.md:389-391`).
- **Excuses:** only `lost-write`'s own (declared loss, `leased-lost-write`).
- **Landing rule.** The fault fails enforced checks today (`lost-write`, `epoch-reused`, `two-writers`), so it lands as an opt-in fault, kept out of CI sweeps, `known-failures.txt` and the enforced suite until a defence lands; its hits are judged as watched while the fault is on.
- **Second step:** the system DST, the same lag in `SimStore`'s `list`/`list_with_delimiter`/`list_with_offset` (`crates/celld/sim/io/store.rs:664-693`), judged by `lost-write`, `fork`, `one-writer`. Enforcing there under the lag needs a configuration-dependent enforcement list: `props::ENFORCED` is a constant checked by kind alone (`props.rs:26`, `judge.rs:212-218`).

## Scenario

- **Missing fault:** a LIST that lags writes, in `crates/sim/src/store.rs`: a per-prefix upload history and a lagged view in `walk`, `newest_ltx` and `used_since`, applied only to SUT listings (`ReadChain`, the lost-record read, the first-claim re-list), never to the oracle or to epoch GC's `list_epochs`. It is drawn per seed on its own salted stream, foreign-only (each node its own region), at 100 ms to 3 s. The scratch patch `.amp/in/orb-backup/other-run/listlag-probe.patch` (env `CELLD_SIM_LIST_LAG_MS`, `CELLD_SIM_LIST_LAG_FOREIGN`) is this shape.
- **Workload already sufficient** (parallel run): over released records, 602 restores in 77 of 300 seeds come within 1 s of the source epoch's last proof.
- Per-object holes in a chain cannot be represented: the sim's prefix is one write list.

## Planted bug

Fails today; this is the regression to catch after a fix.

- Fix A: `ReleaseOwner` records the proven position in `own.json`, `RestoreSpec` carries it, and the shell refuses or re-lists a shorter chain. Planted bug: drop the expected-tip check from `RestoreSpec` handling (ignore the carried position).
- Fix B: after listing, the shell GETs the key past the listed tip. Planted bug: skip that GET.
- Without the fault, `StaleRestore` (`store.rs:689`) shows the same outcome.

## Relation to existing checks

Extends `lost-write`: adds a list-lag fault, which neither simulator has, so `lost-write` has never judged a restore whose LIST lagged, and adds the watched cause classifier `restore-listing-behind`, which also sees proven but unacknowledged tails.

## From list-lag-contract (this run)

The text of the former `list-lag-contract` evidence file, kept as written. Its check home (the system DST) is now this property's second step; its planted bug `Mutation::OneListLostRecord` moved to `no-fresh-claim-beside-ltx`.

Agent P1 (focuses: protocol and interface contracts, data integrity). Owned areas: list-consistency-and-pagination, lost-record-and-vouching (its listing dependence).

### What led to it

- **The claim** (G:9-24, S41). The bucket needs conditional create, conditional overwrite, read-after-write and ranged reads, and list-after-write only "for epoch GC … and L0 GC". A multi-region Tigris bucket is called safe with GC off ("do not enable epoch GC on one, and set `CELLD_LTX_L0_RETENTION_SECS=0`").
- **Non-GC decisions that come from a listing** (by reading):
  - **Restore.** It builds the chain from listings: `chain_txid_all_levels`, `ltx_files`, `ltx_files_bounded` (`crates/ltx/src/client/object_store.rs:750-830`). A successor that lists before a just-written tail is visible restores short.
  - **Lost-record detection.** `read_owner_for_core` (`crates/celld/ownership_store.rs:598-626`) answers a missing record as fresh when `ltx_exists`, a single `list_any`, sees nothing. It then takes the newest epoch and its owner from `ltx_epochs`, another listing. The comment itself says that "LTX proves that a record existed **before the listing**" (`:577-579`), which is true only if the listing sees the LTX.
  - **The first-claim guard.** `cas_owner` with `CasGuard::Absent` LISTs `cells/<c>/ltx` first (`actor.rs:322-342`).
  - **The eviction barrier** `epoch_replicated` (`ltx_repl.rs:3041-3062, 3402-3406`). It fails safe: it refuses to evict.
- **Two concrete windows where a reader lists right after another writer's upload:**
  1. **Drain handoff.** The donor uploads its final LTX, releases, and `AdoptReleased` asks a peer, which claims and restores within milliseconds. The peer's restore listing may miss the donor's final file.
  2. **Fleet-posture takeover.** The taker is itself the recoverer (`RecoveringOwnerLog`). It uploads the dead leader's tail, then restores. That is a list right after its own write, which a regional store does guarantee. A second recoverer (§4.4 of the SUT analysis) lists after a *different* node's upload.
- **Neither simulator can lag a listing.**
  - The core DST: every op is atomic at one instant (`crates/sim/src/store.rs:1-6`).
  - The system DST: `SimStore::list` returns the current `BTreeMap` (`crates/celld/sim/io/store.rs:521-556, 664-691`).

  So S41 cannot be falsified today. The `HideLtx` mutation (`store.rs:673-681`) is the extreme form: it hides every LTX from a listing, permanently. That is a planted bug, not a lag model.

### Check

- **Kind:** always, under a new fault. The home is the system DST. The judges are the existing enforced `lost-write`, `fork` and `one-writer`, plus the watched `claim-over-lost-record` and `epoch-regress`, which should be promoted for this configuration.
- **The new fault:** a list-after-write lag. A `SimStore` listing from domain D omits objects written by **another** domain less than L ms before it, with L drawn per seed in 0..2000 ms. Read-after-write stays strong.
- **The scope rule:** when GC is on (`CELLD_SIM_EPOCH_GC=1`, compaction extra), the lag applies only to listings that GC does not make. That needs a tag on the request, or the lag is applied only with GC off.
- **What is computed:** the existing findings, in runs with the lag on. Any enforced finding with the lag on is **lagged-list-unsafe**: either a code bug, or proof that G:16-24's contract is too weak.
- **Why this kind:** the property is "the documented contract is sufficient". The only way to judge that is to run the SUT in the weakest world the contract allows and require the same safety.

### Planted bug

`Mutation::OneListLostRecord`: drop the confirming re-read in `read_owner_for_core`, so that a missing record plus one LIST decides. Variant: trust a single `ltx_epochs` LIST for the newest epoch and its owner without the `head_with_meta` re-check.

With the lag on and the `lost-record` extra, a recent upload can be missed. The core then repairs naming the previous uploader (a wrong-owner repair, S14), or claims epoch 1 beside LTX, and `claim-over-lost-record` and `epoch-regress` fire.

A planted bug for the restore window is the handoff donor skipping its final sync before release. With lag, no ack is lost unless that sync also gates the ack. So the restore window needs the property's own run rather than a mutation.

### Relation to existing checks

New as a fault and as a statement. The checks it relies on exist (`lost-write`, `one-writer`, `claim-over-lost-record`), but no configuration lets a listing lag, so they cannot judge S41. `HideLtx` → `claim-over-lost-record` pins only the total-hide shape.

### Caveats

- A listing that lags its **own** domain's writes would break read-your-writes listing, which Tigris provides per region. Lag only writes from another region (I2: Tigris documents same-region strong and cross-region eventual consistency). Putting each node in its own region is the strictest case. A recoverer's listing of its own uploads is exempt. Its listing of the dead node's bundles (`node_log.rs:5097-5100`) is not.
- The property may fail once the fault exists. Expected from reading: the handoff restore window (1) can miss the donor's final upload, and I2 confirmed that nothing else bounds the restore's target position (see below). **Not run.**
- With epoch GC on, G already requires list-after-write, so a finding there is not a contract violation. Keep GC off for the strict form.

### Findings from the open-question investigation (I2)

- **Window (1) is open, by reading.** Nothing but listings bounds a successor's restore:
  - the handoff message is `{cell, released_epoch}` (`crates/celld/actor.rs:702-706`);
  - `ActivationOptions` carries no position (`crates/celld/replication.rs:150-170`);
  - the restore source and chain come from `list_with_delimiter` (`ltx_repl.rs:2300-2317`), then per-epoch, per-level listings (`epochs.rs:55-101, 134-140`), then a latest (`TXID(0)`) plan (`replica.rs:672-800`).

  A listing that misses the donor's last object yields a contiguous but **short** chain. The plan's contiguity check fires only when a later file is visible beyond a gap. So the restore succeeds without the tail: a lost acknowledged write, because the ack waited for that upload. Expected to fail with the fault. **Not run**: the fault does not exist.
- **The lag model is per region, and Tigris's own docs undercut G's multi-region advice.**
  - Tigris documents Global and Dual-region buckets as "strong consistency for requests in the same region, eventual consistency globally" (tigrisdata.com/docs/buckets/locations, updated Nov 24 2026), and a Tigris engineer confirms it for listings (community.fly.io/t/22529).
  - The same page says that for Global buckets, "when clients in more than one region send conditional writes to the same object, a precondition can evaluate against a stale state". A cross-region GET may also return an older copy while replication runs.
  - G:9-24 lists conditional create and overwrite and read-after-write as required, and says a Tigris Global or Dual-region bucket fails only list-after-write across regions.
  - So the deployment G:21-24 qualifies ("fleet nodes in more than one region … epoch GC off, `CELLD_LTX_L0_RETENTION_SECS=0`") violates the first two bullets of G's own contract, per the vendor.
  - The property ("the documented contract suffices when only listings lag") stays well-defined, but it no longer models a Tigris multi-region deployment faithfully. See the open question.
- **The lag must cover every listing form.** Non-GC decisions list with `list_with_delimiter` (the restore source lookup, `ltx_repl.rs:2304`) and with `list` (recovery's `log/{dead}/bundle/`, `node_log.rs:5097-5100`; `read_owner_for_core`'s `ltx_exists` and `ltx_epochs`, `ownership_store.rs:598-633`). `list_with_offset` is the pager behind `Bucket::list_page` (`bucket.rs:1485-1498`). Under a per-region model all three lag alike.

### From evaluation (synthesis, 2026-12-28)

- Implementability: enforcement under lag needs a configuration-dependent list instead of the constant `ENFORCED`.

## Open questions

- How long does a cross-region LIST lag a write on a Tigris Global or Dual-region bucket, and does any other qualified store lag LIST? The vendor docs are the only source, and the answer decides this property's priority and the fault's range. `(needs human input)`
- Is a multi-region Tigris Global or Dual-region bucket a supported deployment at all, given that Tigris documents cross-region conditional writes as possibly evaluated against stale state and cross-region reads as eventual (tigrisdata.com/docs/buckets/locations), which breaks G:10-13, not only list-after-write? If it is not, G:21-24 should say so. If it is, a faithful fault also lags GETs and CAS preconditions across regions, and celld claims nothing there today. `(needs human input)`
- Is restore's reliance on list-after-write intended (then the docs must require it for restore too), or does restore need an expected tip?
- Should the fault be per node pair (region membership), since a successor in the donor's region sees its writes at once?
- Why is the successor's claim after an applied release classed `took_over: true` in seed 152, and do releases really restore with no lease wait while takeovers wait a lease (the parallel run's explanation, by reading)? `(partial: seed 152 traced in this thread: ReleaseOwner applied at 17420, n1's CasOwner{takeover: true} at 17541 and Restore{took_over: true} at 17584; the core code deciding takeover was not read)`

### Investigation Log

#### Does a successor's restore bound its target position by something other than a listing?

- Examined: `crates/celld/actor.rs:700-730` (`HandoffRequest { cell, released_epoch }`, `HandoffResponse`); `crates/celld/peer_routes.rs:170-210` (`accept_handoff(cell, released_epoch)`); `crates/celld/replication.rs:150-170` (`ActivationOptions`: cell, epoch, fresh, took_over, resume_local, prior); `crates/celld/ltx_repl.rs:2300-2339` (`nonempty_epochs` via `list_with_delimiter`, `epoch_chain`), `:2424-2460` (the restore takes the chain and `TXID(0)`); `crates/ltx/src/client/epochs.rs:55-140` (`list_levels` per epoch); `crates/ltx/src/replica.rs:672-800` (plan: contiguity is checked only against visible files).
- Found:
  - No position travels with the handoff or the claim, and the record carries only node and epoch.
  - The restore target is "latest", decided by what the listings return.
  - A missing final object yields a shorter contiguous plan, which restores without error.
- Not found: any `retired.json`, record or message field consulted by the restore as a lower bound.
- Conclusion: resolved (by reading). Window (1) is open. The property is expected to fail under the lag fault, which would show that G:16-24 is too weak for buckets whose listings lag. Not run, because the fault does not exist.

#### Is "only foreign writes lag" the right model of Tigris Global and dual-region buckets?

- Examined: Tigris docs (tigrisdata.com/docs/buckets/locations, "Consistency Model Summary" and "Conditional writes", last updated Nov 24 2026; tigrisdata.com/docs/objects/consistency); community.fly.io/t/are-tigris-list-operations-cached/22529 (a Tigris engineer: "For list requests, we offer eventual consistency globally and strong consistency in the same region"); `docs/guarantees.md:9-24`.
- Found:
  - Lag is by **region**, not by writer: same-region listings, reads and conditionals are strong, and cross-region ones are eventual. So "foreign writes lag" is correct only when every node is in its own region. A per-node region assignment is the strictest faithful model, and a node's listing of its own writes is exempt.
  - The vendor also says cross-region conditional writes on Global buckets "can evaluate against a stale state", and that cross-region GETs can return an older copy during replication.
  - G claims a Tigris Global or Dual-region bucket fails only list-after-write. That contradicts the vendor on conditional writes.
- Not found: any celld code or doc that makes cross-region conditionals strong. `rg -i 'Tigris-Consistent|x-tigris' crates/celld crates/ltx` finds nothing, so celld sends no `X-Tigris-Consistent` header.
- Conclusion: the modelling half is resolved: lag per region, and own writes are exempt. A new `(needs human input)` question replaces it: whether multi-region Tigris Global or Dual-region is supported at all, since its conditional-write behaviour breaks G:10-13.

#### Should the lag also apply to `list_with_offset` and `list_with_delimiter`?

- Examined: every listing call site in `crates/celld` (rg for `.list(`, `list_with_offset`, `list_with_delimiter`): `ltx_repl.rs:1240, 1266, 2304, 3471`; `node_log.rs:4334, 5099, 5741, 5982, 6057`; `ownership_store.rs:633, 738`; `bucket.rs:1131, 1149, 1267, 1283, 1497, 1600`; `dead_node_gc.rs:258, 306`; `wake.rs:67`; `fleet.rs:521`.
- Found:
  - `list_with_delimiter` decides the restore source (`ltx_repl.rs:2304`), which is not a GC decision.
  - Plain `list` decides recovery's bundle gather (`node_log.rs:5099`) and lost-record detection (`ownership_store.rs:633`).
  - `list_with_offset` is `Bucket::list_page`'s continuation.
  - Under Tigris's model every listing form is eventual across regions.
- Not found: a listing form exempt in the vendor's model.
- Conclusion: resolved. The lag applies to all three forms. The "GC off" rule stays the way to keep the strict form inside G's contract.

#### Reproduction of the list-lag probe in this thread (2026-12-28, run)

- Examined: the parallel run's scratch patch `.amp/in/orb-backup/other-run/listlag-probe.patch` (list-lag fault in `crates/sim/src/store.rs`, `world/bucket.rs`, `world/lost_record.rs`, `world/node_log/recovery.rs`), applied to a `git archive HEAD` copy of 5a29764 and built unvalidated (sweep profile, debug assertions and overflow checks off) outside the tree, next to a stock unvalidated build. Outputs are in `.amp/in/orb-backup/other-run/runs/`.
- Found:
  - Control, lag 0: `--record` over swarm 0..200 is identical to stock (`lag0-record.txt` = `stock-record.txt`, 0 of 200 fail), and trace hashes match on seeds 5, 53 and 152. The patch changes nothing while off.
  - Foreign-only lag 250 ms, swarm 0..200: 7 FAIL, 6 `lost-write` and 1 `stale-read` (seeds 11, 133, 152, 163, 173, 188, 194; `lag250-foreign.txt`).
  - Foreign-only 1000 ms, 0..200: 61 FAIL, 45 `lost-write` and 16 `stale-read` (`lag1000-foreign.txt`).
  - Foreign-only 3000 ms, 0..400: 203 FAIL, 156 `lost-write`, 43 `stale-read`, 4 `epoch-reused` (`lag3000-foreign.txt`). The sweep prints only each seed's first violation.
  - Seed 152 at 250 ms (`s152-lag250.trace`): n0 restores c1 at epoch 4 at 16196; `StopRuntime { cause: Evict { rebalance: true } }` for c1 at 17341; `ReleaseOwner` op 522 (c1, epoch 4) at 17395, applied at 17420; n1 `CasOwner { epoch: 5, takeover: true }` at 17541; n1 `Restore { RestoreSpec { epoch: 5, fresh: false, took_over: true, prior: None } }` at 17584; `VIOLATION t=17608 lost-write: n1 opened c1 epoch 5 without 7 acknowledged write(s), first 313`. Also watched at 17608 `lost-handler-write` and at 17677 `alarm-call-repeated` on c1.
- Not found: a run without the fault that loses these writes (the control is clean).
- Conclusion: the property fails today under the scratch fault, by run. The successor's restore follows a release but is classed a takeover, so the parallel run's release-versus-takeover explanation stays their claim, by reading (open question).

#### How long does a cross-region LIST lag on Tigris? (2026-12-28)

- Examined: `docs/guarantees.md:17-24`; the Tigris pages cited in this file's earlier entries (tigrisdata.com/docs/buckets/locations, community.fly.io/t/22529); the parallel run's assumption that the lag's size comes only from those docs.
- Found: both sources say cross-region listing is eventually consistent; neither gives a bound or a typical lag.
- Not found: a measurement, an SLA, or any celld configuration that bounds it.
- Conclusion: needs human input. Only someone with a multi-region bucket (or the vendor) can say; the answer decides whether the 250 ms failures matter in practice, and so this property's priority.
