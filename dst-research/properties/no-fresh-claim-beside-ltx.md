# no-fresh-claim-beside-ltx — A lost owner record beside LTX is never claimed fresh, even when the listing lags

Imported from a parallel dst-research run at the same commit (thread https://ampcode.com/threads/T-01a2b8da-b569-7159-b94f-2456b8ef27d2, discovery G1). It also takes this run's `Mutation::OneListLostRecord` planted bug from the former `list-lag-contract` (see `restore-sees-proven-tip.md`, "From list-lag-contract"). The 3 s probe was reproduced in this thread.

## The property

A cell whose bucket holds LTX is never claimed at epoch 1, whether or not its record is present and however far the listing lags (S7, `docs/guarantees.md:102-106`).

## What led to it (parallel run, by reading)

- Both defences against a fresh claim beside LTX are a LIST with no expected answer: lost-record detection (`crates/celld/ownership_store.rs:580-582, 599-603`, via `bucket.rs:1147-1158`) and the first-claim guard (`actor.rs:319-338`).
- The lost-record read takes "no LTX listed" as "never owned". A missed loss starts an empty second lineage at epoch 1 inside the old `e1/` prefix: two writers in one epoch, and every acknowledged write hidden behind an empty database.
- Parallel run, seed 37 at 3 s: the record is lost at 1442 while all of c0's LTX is under 3 s old; n1 claims c0 at epoch 1 at 3283, runs, and uploads into n3's `e1/`.

## Check

- **Kind:** never, at the claim's apply, core DST.
- **Judge:** the existing enforced `epoch-reused` (`Checker::claim_applied`, `crates/sim/src/checks/epochs.rs:35-72`). It keeps the cell's newest epoch across a lost record, so it judges this case at full strength, and `two-writers` follows. No new check is needed. What is missing is the fault and a planted bug in `world/lost_record.rs`.
- **Landing rule.** `epoch-reused` and `two-writers` are enforced and fail under the fault today, so the fault stays opt-in and out of CI sweeps and the enforced suite until a defence lands; hits under it are judged as watched.
- **Second step:** the system DST, the same lag in `SimStore`, judged by `claim-over-lost-record`, `epoch-reuse` and `one-writer`.

## Scenario

- Needs the lost-record fault (half the swarm seeds) plus the list-lag fault on `read_owner`'s newest-LTX lookup and `claims_over_lost_record`'s re-list, at lags of seconds.
- The cell's whole LTX must be younger than the lag at the reading node: in the parallel run, 11 of 25 lagged lost-record reads at 3 s saw no LTX, and 0 did at 250 ms.
- The fault's own selection (`lose_record`) keeps the true view.

## Planted bug

- Core DST: a twin of the system DST's `HideLtx`: `claims_over_lost_record` always false, and `read_owner` answers a missing record beside LTX as `OwnerRead { result: Ok(None) }`. `epoch-reused` and `two-writers` must catch it in lost-record seeds without the lag.
- System DST: `Mutation::OneListLostRecord` (from `list-lag-contract`): `read_owner_for_core` drops its confirming re-read and its owner `head_with_meta`, trusting one LIST. With lag and `lost-record`, it claims epoch 1 beside LTX or repairs naming a stale uploader, and `claim-over-lost-record` and `epoch-regress` fire.

## Relation to existing checks

Extends `epoch-reused`: adds the list-lag fault on the lost-record read and the first-claim re-list, and a core planted bug for the lost-record path; `StaleEpoch` exercises neither. A separate oracle check was dropped, because `epoch-reused` already fires at the same instant.

## Open questions

- How old can a cell's newest LTX be when a cross-region LIST still misses it? If real lag never reaches that age, this half of H1 is theoretical.
- Can a lagged `ltx_epochs` name a node other than the newest epoch's uploader, and does a repair past the gap then name it? (The parallel run's probe saw 14 stale-epoch reads, all with the same uploader; 0 of 202 repairs were misnamed.)
- Which evidence should prove "never owned" instead of a LIST (a HEAD of a deterministic `e1/` key, the wake retirement certificate, a record tombstone)?

### Investigation Log

#### Reproduction of the 3 s probe in this thread (2026-12-28, run)

- Examined: the scratch list-lag patch (`.amp/in/orb-backup/other-run/listlag-probe.patch`) built unvalidated outside the tree; foreign-only lag 3000 ms over swarm 0..400 (`.amp/in/orb-backup/other-run/runs/lag3000-foreign.txt`); the lag-0 control (`lag0-record.txt`, identical to stock over 0..200).
- Found:
  - 4 of 400 seeds fail `epoch-reused` first: seeds 37, 61, 326 and 370.
  - Seed 37: `t=3286 epoch-reused: n1 claimed c0 at epoch 1, but it already had epoch 1`.
  - The sweep prints only each seed's first violation, so the parallel run's "all four also `two-writers`" was not re-checked here.
  - At 250 ms and 1000 ms (0..200) no seed fails `epoch-reused` first.
- Not found: an `epoch-reused` failure in the control.
- Conclusion: fails today under a 3 s foreign-only lag, by run (4/400, seed 37). Its practical weight depends on real cross-region lag, which needs human input (see `restore-sees-proven-tip`).
