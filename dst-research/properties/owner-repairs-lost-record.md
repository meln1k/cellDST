# owner-repairs-lost-record

From gap agent G2 (coverage-balance G4, the V6 half).

## What led to it

- `docs/guarantees.md:112-121`: a live owner "finds the loss itself, on the background read of its cells' records each lease renewal makes … writes the record back exactly as it was, naming itself at the epoch it holds".
- `docs/guarantees.md:176-180`: "within a third of a lease while it serves the cell".
- The core path: `crates/logic/lost_record.rs:215-237` (`own_record_lost`) emits `Effect::RepairOwner { owner: self, newest: epoch, epoch }`. It does so only if the cell is `Resident { epoch }`, no repair is in flight, and `owned_repair_epoch` holds: no release under way and `lease_vouches_for_ownership`.
- `owner_repaired` (`lost_record.rs:245-250`) ends the repair "landed or not", and the next ownership read retries.
- **Run** (coverage-balance): `LostRecordRepairedByOwner` was taken in 21 of 100 system fleet-swarm seeds.

## Files

- **SUT:** `lost_record.rs:196-251`; the shell `RepairOwner` in `actor/effects.rs`.
- **Check homes:**
  - **system DST:** `sim/fleet/props.rs`, lost-record branch (~146-190), from the bucket history of `own.json` and the lost-record fault time.
  - **core DST:** `world/judges.rs`, from the world bucket's record history and the `lost_records` fault.

## Check

For each lost-record delete of cell C whose owner O is alive, holds C resident, and is not paused, partitioned from the bucket, or releasing C, the record must name O at its held epoch again within ttl/3 + K of the delete. The excuses are an O lease that does not vouch (lapsed or suspended) and a bucket fault in the window.

## Failure scenario

The background read skips a cell whose read is younger than ttl/12 (`docs/guarantees.md:258-260`). A regression keeps skipping it, or a repair that fails clears `restoring` and the next read never comes because the cell is idle. The record stays lost, and peers hold their requests for a whole lease before a repair past the gap. Clients see a ttl-length outage on a healthy owner.

## Relation to existing checks

- New. `takeover-within-bound` covers a *dead* owner (V5).
- `answer-after-repair` (core DST, enforced) and `repair-below-record` (system DST, watched) judge repair safety, not timeliness.

## Open questions


- What K should the check use? Calibrate it from the 21-of-100 seeds that reach the probe.

### Investigation Log

#### Does the background read cover idle resident cells, or only cells with recent outputs?

- Examined (gap-fill review, traced): `output_gate.rs:390-399, 442`, `lost_record.rs:251-253`.
- Found: it covers every Resident cell with an ownership proof, idle or not; it skips cells with no proof, and a failed refresh drops the proof, after which the owner does not re-read until an output.
- Conclusion: resolved; the excuse is now "no proof, or a proof dropped, with no output since".

