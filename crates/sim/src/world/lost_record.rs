//! A lost owner record, and celld's repair of it.
//!
//! Someone outside the fleet deletes the owner record of a cell whose
//! record names an epoch with LTX in the bucket, as a lifecycle rule can
//! (`Faults::lost_records`). A record lost while its epoch has shipped
//! nothing is an accepted edge case the repair does not cover
//! (`docs/guarantees.md`), so the fault never takes one. The
//! cell's owner goes on serving: its node lease rules out a takeover, so
//! its core may release outputs on an earlier ownership read. Each process
//! that then reads the record for a claim refuses the cell for
//! `LOST_RECORD_HOLD_MS`, then writes a record `LOST_RECORD_EPOCH_GAP`
//! epochs above the newest epoch with LTX, naming the node that uploaded
//! it, as `read_owner_for_claim` in `ownership_store.rs` does. The hold
//! outlasts, twice over, the time an ownership read may vouch for outputs
//! (`OWNERSHIP_PROOF_MAX_AGE_MS`), so the old owner reads the record again
//! before the repair lands and answers nothing more from its epoch.

use celld_logic::{CasGuard, Epoch, Failure, OwnerRecord};

use super::{Item, World};
use crate::Mutation;

/// celld's `LOST_RECORD_RECHECK_MS`.
pub(super) const LOST_RECORD_HOLD_MS: u64 = 10_000;
const _: () = assert!(LOST_RECORD_HOLD_MS >= 2 * celld_logic::OWNERSHIP_PROOF_MAX_AGE_MS);

/// celld's `LOST_RECORD_EPOCH_GAP`.
const LOST_RECORD_EPOCH_GAP: Epoch = 1 << 20;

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

    /// Delete the owner record of a cell that names a node at an epoch
    /// with LTX.
    pub(super) fn lose_record(&mut self) {
        if !self.in_chaos() {
            return;
        }
        let owned: Vec<String> = (self.cell_names.iter())
            .filter(|cell| match self.store.owner(cell) {
                Some((Some(_), epoch)) => self.store.newest_ltx_epoch(cell) == Some(epoch),
                _ => false,
            })
            .cloned()
            .collect();
        if let Some(cell) = self.lost_rng.pick(&owned).cloned() {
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

    /// The bucket's answer to `node`'s read of `cell`'s record for a claim,
    /// as `read_owner_for_claim` gives it: refused while the process holds a
    /// lost record, and repaired once its hold has ended. Without the fault
    /// no record is ever lost, and this is a plain read.
    pub(super) fn read_owner_for_claim(
        &mut self,
        node: usize,
        inc: u64,
        cell: &str,
    ) -> Result<Option<OwnerRecord>, Failure> {
        let record = self.store.read_owner(cell);
        let m = &self.machines[node];
        if self.config.faults.lost_records == 0.0 || !m.up() || m.inc != inc {
            return Ok(record);
        }
        let now = self.mono(node);
        let held = &mut self.machines[node].proc_mut().lost_records;
        if held.get(cell).is_some_and(|due| now < *due) {
            return Err(Failure::Definite);
        }
        if record.is_some() || !self.store.has_ltx(cell) {
            held.remove(cell);
            return Ok(record);
        }
        let hold = match self.config.mutation {
            Some(Mutation::RepairWithoutHold) => 0,
            _ => LOST_RECORD_HOLD_MS,
        };
        if now < *held.entry(cell.to_string()).or_insert(now + hold) {
            return Err(Failure::Definite);
        }
        held.remove(cell);
        if let Some((owner, epoch)) = self.store.repair_owner(cell, LOST_RECORD_EPOCH_GAP) {
            self.checker
                .record_repaired(self.t, cell, epoch, owner.as_deref());
            self.stats.repaired_records += 1;
            self.note(|| format!("n{node} repairs {cell}'s owner record: {owner:?} at {epoch}"));
        }
        Ok(self.store.read_owner(cell))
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
