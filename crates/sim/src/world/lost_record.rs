//! A lost owner record, and celld's repair of it.
//!
//! Someone outside the fleet deletes the owner record of a cell whose
//! record names an epoch with LTX in the bucket, as a lifecycle rule can
//! (`Faults::lost_records`), whether the record names an owner or the
//! cell was released. The repair of a released record names the node that
//! released it, which takes the cell back. A record lost while its epoch has shipped
//! nothing is an accepted edge case the repair does not cover
//! (`docs/guarantees.md`), so the fault never takes one. The
//! cell's owner goes on serving: its node lease rules out a takeover, so
//! its core may release outputs on an earlier ownership read. A read of
//! the record then answers `Event::OwnerLost`, and the core holds the cell
//! and repairs the record (`celld_logic`'s `lost_record.rs`); the shell
//! here only reads and writes the bucket, as `ownership_store.rs` does.

use celld_logic::{CasGuard, Epoch, Event, OpId, LOST_RECORD_EPOCH_GAP, LOST_RECORD_HOLD_MS};

use super::{Item, World};
use crate::Mutation;

impl World {
    pub(super) fn start_lost_records(&mut self) {
        if self.config.faults.lost_records > 0.0 {
            let gap = self.lost_gap();
            self.after(gap, Item::LoseRecord);
        }
    }

    fn lost_gap(&mut self) -> u64 {
        let mean = (60_000.0 / self.config.faults.lost_records) as u64;
        self.lost_rng.range(1, 2 * mean.max(1))
    }

    /// Delete the owner record of a cell whose epoch has LTX.
    pub(super) fn lose_record(&mut self) {
        if !self.in_chaos() {
            return;
        }
        let shipped: Vec<String> = (self.cell_names.iter())
            .filter(|cell| match self.store.bucket_owner(cell) {
                Some((_, epoch)) => self.store.newest_ltx_epoch(cell) == Some(epoch),
                _ => false,
            })
            .cloned()
            .collect();
        if let Some(cell) = self.lost_rng.pick(&shipped).cloned() {
            if let Some((node, epoch)) = self.store.lose_owner(&cell) {
                self.stats.lost_records += 1;
                self.note(|| {
                    format!("{cell}'s owner record is lost; it named {node:?} at {epoch}")
                });
                self.disturbed_until(self.t + 2 * LOST_RECORD_HOLD_MS);
            }
        }
        let gap = self.lost_gap();
        self.after(gap, Item::LoseRecord);
    }

    /// The bucket's answer to `node`'s read of `cell`'s record, as
    /// `read_owner` in `ownership_store.rs` gives it: a missing record
    /// beside LTX is lost (`Event::OwnerLost`), and the core holds the cell
    /// before it repairs the record. Without the fault no record is ever
    /// lost, and this is a plain read.
    pub(super) fn read_owner(&mut self, node: usize, op: OpId, cell: &str) -> Event {
        let record = self.store.read_owner(cell);
        let newest = self.store.newest_ltx_epoch(cell);
        let (None, Some(newest), true) = (&record, newest, self.config.faults.lost_records > 0.0)
        else {
            return Event::OwnerRead {
                op,
                now_ms: 0,
                result: Ok(record),
            };
        };
        if self.config.mutation == Some(Mutation::RepairWithoutHold) {
            self.repair_owner(
                node,
                cell,
                newest,
                newest.saturating_add(LOST_RECORD_EPOCH_GAP),
            );
            return Event::OwnerRead {
                op,
                now_ms: 0,
                result: Ok(self.store.read_owner(cell)),
            };
        }
        Event::OwnerLost {
            op,
            newest,
            now_mono_ms: 0,
        }
    }

    /// `repair_lost_record` in `ownership_store.rs`: write `cell`'s record
    /// at `epoch`, naming the node that uploaded `newest`, only if no record
    /// exists.
    pub(super) fn repair_owner(&mut self, node: usize, cell: &str, newest: Epoch, epoch: Epoch) {
        if let Some(owner) = self.store.repair_owner(cell, newest, epoch) {
            self.checker
                .record_repaired(self.t, cell, epoch, owner.as_deref());
            self.stats.repaired_records += 1;
            self.note(|| format!("n{node} repairs {cell}'s owner record: {owner:?} at {epoch}"));
        }
    }

    /// Whether a first claim of `cell` would land over a lost record. The
    /// claim's read may be old: meanwhile another node can claim the cell,
    /// ship LTX, and lose the record. So celld lists the cell's LTX again
    /// before a first claim (`CasGuard::Absent`) and rejects it over any
    /// (`Ownership::cas_owner` in `actor.rs`); the core then reads
    /// the record again, and that read refuses the claim.
    pub(super) fn claims_over_lost_record(&self, cell: &str, guard: &CasGuard) -> bool {
        self.config.faults.lost_records > 0.0
            && matches!(guard, CasGuard::Absent)
            && self.store.has_ltx(cell)
    }
}
