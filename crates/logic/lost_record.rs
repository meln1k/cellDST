//! A lost owner record, held and then repaired.
//!
//! celld never deletes `own.json`, but a bucket lifecycle rule, a cleanup or
//! a partial bucket copy can. A missing record beside LTX is not a new cell:
//! a claim at epoch one would start it empty beside its chain, and a node
//! that claimed it while the owner still serves would be a second writer. So
//! a read that finds the record lost (`Event::OwnerLost`) holds the cell for
//! `LOST_RECORD_HOLD_MS`, refusing it without a bucket request, and the
//! first read after the hold repairs the record (`Effect::RepairOwner`)
//! `LOST_RECORD_EPOCH_GAP` above the newest epoch with LTX, naming that
//! epoch's owner. The core then reads the record again and resolves the cell
//! as any other: that owner claims past it, or a peer takes it over once the
//! owner's lease is gone.
//!
//! The hold outlasts, twice over, the time an ownership read may vouch for
//! outputs (`OWNERSHIP_PROOF_MAX_AGE_MS`), so the old owner reads the record
//! again before the repair lands and answers nothing more from its epoch.

use crate::*;

/// A cell this node found its record lost for: refused until `due_mono_ms`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LostHold {
    pub(crate) due_mono_ms: u64,
    /// The newest epoch with LTX the read that began the hold found.
    pub(crate) newest: Epoch,
}

impl State {
    /// Whether `id` is held for a lost record: refused without a read.
    pub(crate) fn lost_record_held(&self, id: &str) -> bool {
        (self.lost_records.get(id)).is_some_and(|hold| self.now_mono_ms < hold.due_mono_ms)
    }

    /// A cold route of a held cell, taken out of the map: refused at once,
    /// as a failed read of its record is, with no bucket request. It gives
    /// back its activation permit, so the next waiter can take it.
    pub(crate) fn refuse_held(&mut self, id: &str, cell: &mut Cell, effects: &mut Vec<Effect>) {
        self.probe(Probe::LostRecordRefused);
        self.activation_permits.remove(id);
        let now_ms = self.now_ms;
        let reconciling =
            self.resolve_owner_read(id, cell, now_ms, Err(Failure::Definite), effects);
        debug_assert!(!reconciling, "a cold route reconciles no claim");
    }

    /// A read answered for `id`, a record or none at all: whatever loss this
    /// node saw is over. A cell with no LTX is a new one, and a cell this
    /// node never reads again keeps no hold.
    pub(crate) fn forget_lost_record(&mut self, id: &str) {
        self.lost_records.remove(id);
    }

    /// A read found the record missing beside LTX whose newest epoch is
    /// `newest`. The first such read begins the hold, and so does one that
    /// finds other LTX than the hold's; one after the hold, of a cell still
    /// waiting on that read, repairs the record. Any other read fails as a
    /// refused one does.
    pub(crate) fn owner_lost(&mut self, op: OpId, newest: Epoch, effects: &mut Vec<Effect>) {
        let now = self.now_mono_ms;
        let Some(id) = self.cell_ops.get(&op).cloned() else {
            return;
        };
        // A hold is forgotten only when this node reads a record, which it
        // may never do while a peer repairs: it refuses the cell without a
        // read. Newer LTX than the hold's means the record came back, a
        // claim past it shipped, and the record was lost again, so the old
        // owner may have read it moments ago: hold the cell anew.
        let held = self.lost_records.get(&id).map(|hold| hold.newest);
        if held != Some(newest) {
            if held.is_some() {
                self.probe(Probe::LostRecordLostAgain);
            }
            self.probe(Probe::LostRecordHeld);
            let due_mono_ms = now + LOST_RECORD_HOLD_MS;
            (self.lost_records).insert(
                id.clone(),
                LostHold {
                    due_mono_ms,
                    newest,
                },
            );
        }
        let hold = self.lost_records[&id];
        let waiting =
            (self.cells.get(&id)).is_some_and(|cell| cell.phase == Phase::ReadingOwner { op });
        if now < hold.due_mono_ms || !waiting {
            let now_ms = self.now_ms;
            self.owner_read(op, now_ms, Err(Failure::Definite), effects);
            return;
        }
        self.cell_ops.remove(&op);
        self.probe(Probe::LostRecordRepaired);
        let next = self.cell_op(&id);
        let cell = self.cells.get_mut(&id).expect("waiting above");
        set_phase(&mut self.occupied, cell, Phase::ReadingOwner { op: next });
        effects.push(Effect::RepairOwner {
            op: next,
            cell: id,
            newest,
            epoch: newest.saturating_add(LOST_RECORD_EPOCH_GAP),
        });
    }

    /// A repair completed. The record is there now, this node's or a
    /// peer's, so the loss is over: read it. A failed repair fails the read,
    /// and the next one repairs again.
    pub(crate) fn owner_repaired(
        &mut self,
        op: OpId,
        result: Result<(), Failure>,
        effects: &mut Vec<Effect>,
    ) {
        if let Err(failure) = result {
            let now_ms = self.now_ms;
            self.owner_read(op, now_ms, Err(failure), effects);
            return;
        }
        let Some(id) = self.take_cell_op(op, |cell| cell.phase == Phase::ReadingOwner { op })
        else {
            return;
        };
        self.forget_lost_record(&id);
        let next = self.cell_op(&id);
        let cell = self.cells.get_mut(&id).expect("taken above");
        set_phase(&mut self.occupied, cell, Phase::ReadingOwner { op: next });
        effects.push(Effect::ReadOwner { op: next, cell: id });
    }
}
