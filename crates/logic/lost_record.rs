//! A lost owner record, and who repairs it.
//!
//! celld never deletes `own.json`, but a bucket lifecycle rule, a cleanup or
//! a partial bucket copy can. A missing record beside LTX is not a new cell:
//! a claim at epoch one would start it empty beside its chain, and a node
//! that claimed it while the owner still serves would be a second writer.
//! So a read that finds the record lost (`Event::OwnerLost`) names the node
//! that uploaded the newest LTX, and the core reads that node's lease, as it
//! would for a record that named it:
//!
//! - **The owner's lease is live.** The record stays lost, and the cell
//!   routes to the owner as on any record naming it
//!   (`lost_record_routed`). The owner finds the loss on its own ownership
//!   reads and writes its record back at the exact epoch it holds
//!   (`own_record_lost`), so the record is what it was.
//! - **The owner's lease is dead, or no node uploaded the LTX.** The core
//!   holds the cell, failing its requests without reading the record, until
//!   a lease has passed since this node first found the loss
//!   (`hold_lost_record`), then repairs the record (`Effect::RepairOwner`)
//!   `LOST_RECORD_EPOCH_GAP` above the newest epoch with LTX, naming that
//!   owner, reads it, and resolves the cell as any other: a peer takes it
//!   over, recovering the owner's log first.
//! - **This node uploaded the LTX.** It repairs at the epoch it holds the
//!   cell at, while it may restore it (`owned_repair_epoch`), and
//!   otherwise past the gap after the hold.
//!
//! # Why the hold makes a repair past the gap safe
//!
//! This is the argument the output gate's reuse of ownership reads rests
//! on (`State::ownership_vouched`); other comments point here.
//!
//! The lease excludes a takeover, but not this repair: the LTX need not
//! name the node serving the cell. One that claimed it since and shipped
//! nothing yet, or whose LTX predates celld naming owners, is not the node
//! whose lease the finder read, and goes on answering on its last ownership
//! read. Such a read was issued before the loss, and vouches for outputs
//! for half a lease on both clocks (`NodeLeaseSpec::ownership_proof_max_age_ms`);
//! every renewal, a third of a lease apart, reads the record again in the
//! background (`refresh_ownership`), and one that finds it gone drops the
//! read. So half a lease after the loss, no node answers on a read from
//! before it. The finder's first sighting comes after the loss, and it
//! repairs a whole lease after that (`NodeLeaseSpec::lost_record_hold_ms`),
//! which leaves half a lease for stalls and clock rates.
//!
//! The finder cannot see a record that came back and was lost again
//! between two of its reads: an owner's restore leaves the LTX as it was.
//! Its sighting ends when it routes the cell to a live owner, when any read
//! finds a record, and when it is older than two holds; a loss, a restore
//! and a second loss inside one sighting are not covered.
//!
//! Each repair writes only if no record exists, so a repair never replaces
//! a record someone wrote meanwhile.

use crate::*;

/// A loss this node holds before repairing it past the gap: the newest
/// epoch with LTX the read that first found it saw, and when, on the
/// monotonic clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LostSighting {
    newest: Epoch,
    first_seen_mono_ms: u64,
}

impl State {
    /// A read found the record missing beside LTX whose newest epoch is
    /// `newest`, uploaded last by `owner`. A read that is not a cold
    /// resolution's, such as a route refresh, or a restart's confirmation
    /// of what this node owns, fails as a refused read does.
    pub(crate) fn owner_lost(
        &mut self,
        op: OpId,
        newest: Epoch,
        owner: Option<NodeId>,
        now_ms: u64,
        effects: &mut Vec<Effect>,
    ) {
        let Some(id) = self.take_cell_op(op, |cell| {
            cell.phase == Phase::ReadingOwner { op } && !cell.confirming
        }) else {
            self.owner_read(op, now_ms, Err(Failure::Definite), effects);
            return;
        };
        let mut cell = self.cells.remove(&id).expect("taken above");
        match owner {
            Some(node) if node != self.node => {
                let foreign = ForeignOwner::Lost { node, newest };
                self.resolve_foreign_owner(&id, &mut cell, foreign, now_ms, effects);
            }
            owner => self.repair_lost_record(&id, &mut cell, owner, newest, effects),
        }
        self.cells.insert(id, cell);
    }

    /// Repair the lost record of `id`, beside LTX up to `newest` that
    /// `owner` uploaded, its lease dead or `owner` this node: at the epoch
    /// this node holds the cell at, when it is the owner and may restore
    /// that epoch (`owned_repair_epoch`), and otherwise past the gap, once
    /// the hold has passed (`hold_lost_record`). The cell reads the record
    /// again once the repair lands.
    pub(crate) fn repair_lost_record(
        &mut self,
        id: &str,
        cell: &mut Cell,
        owner: Option<NodeId>,
        newest: Epoch,
        effects: &mut Vec<Effect>,
    ) {
        let own = owner.as_deref() == Some(self.node.as_str());
        let epoch = match self.owned_repair_epoch(cell) {
            Some(held) if own && held >= newest => held,
            _ if self.hold_lost_record(id, newest) => {
                self.probe(Probe::LostRecordHeld);
                set_phase(&mut self.occupied, cell, Phase::Inactive);
                self.finish_requests(id, cell, Err(RequestError::ResolveFailed), effects);
                return;
            }
            _ => newest.saturating_add(LOST_RECORD_EPOCH_GAP),
        };
        self.probe(Probe::LostRecordRepaired);
        let op = self.cell_op(id);
        set_phase(&mut self.occupied, cell, Phase::ReadingOwner { op });
        effects.push(Effect::RepairOwner {
            op,
            cell: id.to_string(),
            owner,
            newest,
            epoch,
        });
    }

    /// Note a loss of `id`'s record beside LTX up to `newest` that this node
    /// would repair past the gap, and whether it must still hold it: a lease
    /// has not passed since it first found the loss (module doc). The
    /// sighting starts over when the LTX moved, since the record came back
    /// and a claim past it shipped, or when it is two holds old. A node
    /// that holds no lease to measure by holds the cell; one that needs
    /// none releases nothing on an old read, and holds nothing.
    fn hold_lost_record(&mut self, id: &str, newest: Epoch) -> bool {
        if !self.config.require_node_lease {
            return false;
        }
        let now_mono_ms = self.now_mono_ms;
        let hold_ms = (self.active_lease()).map(|held| held.spec.lost_record_hold_ms());
        let fresh = LostSighting {
            newest,
            first_seen_mono_ms: now_mono_ms,
        };
        let sighting = self.lost_records.entry(id.to_string()).or_insert(fresh);
        let age = now_mono_ms.saturating_sub(sighting.first_seen_mono_ms);
        if sighting.newest != newest || hold_ms.is_some_and(|hold_ms| age >= 2 * hold_ms) {
            *sighting = fresh;
        }
        let age = now_mono_ms.saturating_sub(sighting.first_seen_mono_ms);
        hold_ms.is_none_or(|hold_ms| age < hold_ms)
    }

    /// Whether `id` is held for a lost record, so a cold route fails it
    /// without a read (`refuse_held`).
    pub(crate) fn lost_record_held(&self, id: &str) -> bool {
        let Some(hold_ms) = (self.active_lease()).map(|held| held.spec.lost_record_hold_ms())
        else {
            return false;
        };
        (self.lost_records.get(id)).is_some_and(|sighting| {
            self.now_mono_ms.saturating_sub(sighting.first_seen_mono_ms) < hold_ms
        })
    }

    /// A cold route of a held cell, taken out of the map: refused at once,
    /// as a failed read of its record is, with no bucket request, so a due
    /// alarm retrying its wake every 100 ms costs nothing. It gives back
    /// its activation permit, so the next waiter can take it.
    pub(crate) fn refuse_held(&mut self, id: &str, cell: &mut Cell, effects: &mut Vec<Effect>) {
        self.probe(Probe::LostRecordRefused);
        self.activation_permits.remove(id);
        let now_ms = self.now_ms;
        let reconciling =
            self.resolve_owner_read(id, cell, now_ms, Err(Failure::Definite), effects);
        debug_assert!(!reconciling, "a cold route reconciles no claim");
    }

    /// A read answered for `id`, a record or none at all: whatever loss this
    /// node saw is over. A cell with no LTX is a new one.
    pub(crate) fn forget_lost_record(&mut self, id: &str) {
        self.lost_records.remove(id);
    }

    /// A lost record of `id` routed to the live owner the LTX names, which
    /// restores it. A later loss is another one, and holds anew.
    pub(crate) fn lost_record_routed(&mut self, id: &str) {
        self.probe(Probe::LostRecordRoutedToOwner);
        self.forget_lost_record(id);
    }

    /// The epoch this node may write `cell`'s lost record back at, naming
    /// itself: the one it holds the cell at, while its lease vouches for
    /// that ownership as for a read released on it
    /// (`lease_vouches_for_ownership`), on both clocks, and while no release
    /// of the record is under way. A node whose lease lapsed, unnoticed
    /// through a VM suspend, may have been taken over at a later epoch, and
    /// its repair would write the record back below it (swarm 4385). A
    /// release in flight is giving the record up: restoring it would undo
    /// the release once the release's own write has missed the absent
    /// record. `None` leaves the record to a repair past the gap.
    fn owned_repair_epoch(&self, cell: &Cell) -> Option<Epoch> {
        if cell.releasing.is_some() || !self.lease_vouches_for_ownership() {
            return None;
        }
        cell.held_epoch
    }

    /// An ownership read of `id`, resident at `epoch`, found its record
    /// missing. A node that may restore that epoch (`owned_repair_epoch`)
    /// writes the record back there, naming itself, while peers that find
    /// the loss route to it. The write is the cell's `restoring` op, and no
    /// release of the record starts before it lands (`Cell::may_release`).
    pub(crate) fn own_record_lost(&mut self, id: &str, epoch: Epoch, effects: &mut Vec<Effect>) {
        let Some(cell) = self.cells.get(id) else {
            return;
        };
        let restorable = cell.phase == Phase::Resident { epoch }
            && cell.restoring.is_none()
            && self.owned_repair_epoch(cell) == Some(epoch);
        if !restorable {
            return;
        }
        self.probe(Probe::LostRecordRepairedByOwner);
        let op = self.cell_op(id);
        self.cells.get_mut(id).expect("found above").restoring = Some(op);
        effects.push(Effect::RepairOwner {
            op,
            cell: id.to_string(),
            owner: Some(self.node.clone()),
            newest: epoch,
            epoch,
        });
    }

    /// A repair completed. An owner's restore of its own record ends there,
    /// landed or not: the next ownership read finds the record or restores
    /// it again. Any other repair leaves the record there, this node's or a
    /// peer's: read it. A failed one fails the read, and the next read
    /// repairs again.
    pub(crate) fn owner_repaired(
        &mut self,
        op: OpId,
        result: Result<(), Failure>,
        effects: &mut Vec<Effect>,
    ) {
        if let Some(id) = self.take_cell_op(op, |cell| cell.restoring == Some(op)) {
            self.cells.get_mut(&id).expect("taken above").restoring = None;
            return;
        }
        if let Err(failure) = result {
            let now_ms = self.now_ms;
            self.owner_read(op, now_ms, Err(failure), effects);
            return;
        }
        let Some(id) = self.take_cell_op(op, |cell| cell.phase == Phase::ReadingOwner { op })
        else {
            return;
        };
        let next = self.cell_op(&id);
        let cell = self.cells.get_mut(&id).expect("taken above");
        set_phase(&mut self.occupied, cell, Phase::ReadingOwner { op: next });
        effects.push(Effect::ReadOwner { op: next, cell: id });
    }
}
