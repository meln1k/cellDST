# no-release-before-own-repair

From gap agent G2 (coverage-balance G4, the S11 half).

## What led to it

- `docs/guarantees.md:119-121` claims the owner "starts no release of the record before that write lands".
- The core gate is `Cell::may_release` (`crates/logic/lib.rs:539-541`): `releasing.is_none() && restoring.is_none()`.
- `own_record_lost` sets `restoring = Some(op)` (`lost_record.rs:229`). `owner_repaired` clears it on *any* result (`lost_record.rs:245-249`: "An owner's restore of its own record ends there, landed or not").
- **By reading:** after a failed or ambiguous `RepairOwner`, `restoring` is `None` while the record is still absent, so an eviction or drain can issue `ReleaseOwner` before any repair landed. This contradicts the claim as worded. Whether it is harmful depends on how the release CAS treats an absent record, which this pass did not trace.

## Files

- **SUT:** `lost_record.rs:215-251`, `lib.rs:539-541`, the release path (`ReleaseOwner` emission).
- **Check home:** a core DST contract check in `checks/contract.rs`. It tracks, per (node, cell), "loss seen" from an `OwnershipRead` that reported the record missing and clears it at the first applied bucket record naming that node. Any `ReleaseOwner` or handoff CAS from that node for that cell in between is a hit.
- A system DST twin reads `own.json` history beside the shell's release log.

## Planted bug

Drop `restoring.is_none()` from `may_release`. A secondary plant: clear `restoring` at `own_record_lost` time.

## Relation to existing checks

- New. `held-cell-record-agrees` judges the record against held cells, not the order between a release and a repair.
- `epoch-reuse` (system DST) catches only a release that blanks another node's record.

## Open questions


- Does any core seed attempt a `ReleaseOwner` while an owner repair is in flight? A watched-check probe over 300 core seeds answers it, and decides whether the check fires before a plant.
- Should `docs/guarantees.md:119-121` say "while its repair is in flight"? The code releases after a definite repair failure by design (`lost_record.rs:240-253`, `lib.rs:535-541`), and the doc wording is unconditional. `(needs human input)`

### Investigation Log

#### Is the claim meant to hold after a definite repair failure, or only while a repair is in flight?

- Examined (gap-fill review, traced): `lost_record.rs:240-253`, `lib.rs:535-541`, the release guard sites `lib.rs:5362, 6077, 6172, 6264`, `docs/guarantees.md:119-121`.
- Found: the code means "while in flight": `restoring` is cleared on any result, and `may_release`'s hazard (a restore landing after a release) cannot occur after a definite failure. The doc wording is unconditional.
- Not found: an owner statement on the intended wording.
- Conclusion: the property is narrowed to "in flight"; the doc wording is `(needs human input)`.

