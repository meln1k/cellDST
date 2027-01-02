//! A lost owner record, and celld's repair of it.
//!
//! Someone outside the fleet deletes the owner record of a cell whose
//! record names an epoch with LTX in the bucket, as a lifecycle rule can
//! (`Faults::lost_records`), whether the record names an owner or the
//! cell was released. The repair of a released record names the node that
//! released it, which takes the cell back. A record lost while its epoch has shipped
//! nothing is an accepted edge case the repair does not cover
//! (`docs/guarantees.md`), so the fault never takes one. The
//! cell's owner goes on serving on an earlier ownership read, for up to
//! half a lease. A read of the record then answers `Event::OwnerLost` with
//! the newest LTX's uploader; the core routes to it while its lease is
//! live, and otherwise holds the record for a lease before it repairs it,
//! while the owner finds the loss on its own ownership read and restores
//! it (`celld_logic`'s `lost_record.rs`). The shell here only reads and
//! writes the bucket, as `ownership_store.rs` does.

use celld_logic::{CasGuard, Epoch, Event, OpId, LOST_RECORD_EPOCH_GAP};

use super::{Item, World};
use crate::store::Listing;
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
                self.watch_lost_record(&cell, node.as_deref(), epoch);
                self.stats.lost_records += 1;
                self.note(|| {
                    format!("{cell}'s owner record is lost; it named {node:?} at {epoch}")
                });
                // A dead owner's record waits for its lease to lapse.
                self.disturbed_until(self.t + 2 * self.config.longest_ttl());
            }
        }
        let gap = self.lost_gap();
        self.after(gap, Item::LoseRecord);
    }

    /// The bucket's answer to `node`'s read of `cell`'s record, as
    /// `read_owner_for_core` in `ownership_store.rs` gives it: a missing
    /// record beside LTX is lost (`Event::OwnerLost`), with the node that
    /// uploaded the newest LTX. Without the fault no record is ever lost,
    /// and this is a plain read.
    pub(super) fn read_owner(&mut self, node: usize, op: OpId, cell: &str) -> Event {
        let record = self.store.read_owner(cell);
        let listing = self.listing(node);
        let mut newest = self.store.view(listing.as_ref()).newest_ltx_owner(cell);
        if record.is_none() && self.config.faults.lost_records > 0.0 {
            self.lost_record_listed(listing.as_ref(), cell, newest.as_ref().map(|(e, _)| *e));
        }
        if self.config.mutation == Some(Mutation::HideLtx) {
            newest = None;
        }
        let (None, Some((newest, owner)), true) =
            (&record, newest, self.config.faults.lost_records > 0.0)
        else {
            return Event::OwnerRead {
                op,
                now_ms: 0,
                result: Ok(record),
            };
        };
        if self.config.mutation == Some(Mutation::RepairUnderLiveOwner) {
            let epoch = newest.saturating_add(LOST_RECORD_EPOCH_GAP);
            self.repair_owner(node, cell, Some(owner), newest, epoch);
            return Event::OwnerRead {
                op,
                now_ms: 0,
                result: Ok(self.store.read_owner(cell)),
            };
        }
        Event::OwnerLost {
            op,
            newest,
            owner: Some(owner),
            now_ms: 0,
            now_mono_ms: 0,
        }
    }

    /// `repair_lost_record` in `ownership_store.rs`: write `cell`'s record
    /// at `epoch`, naming `owner`, only if no record exists.
    pub(super) fn repair_owner(
        &mut self,
        node: usize,
        cell: &str,
        owner: Option<String>,
        newest: Epoch,
        epoch: Epoch,
    ) {
        if self.store.repair_owner(cell, owner.clone(), epoch) {
            self.lost_record_repaired(cell, owner.as_deref(), epoch);
            self.checker
                .record_repaired(self.t, cell, epoch, owner.as_deref());
            self.stats.repaired_records += 1;
            self.note(|| {
                format!(
                    "n{node} repairs {cell}'s owner record: {owner:?} at {epoch} (LTX to {newest})"
                )
            });
        }
    }

    /// Whether a first claim of `cell` would land over a lost record. The
    /// claim's read may be old: meanwhile another node can claim the cell,
    /// ship LTX, and lose the record. So celld lists the cell's LTX again
    /// before a first claim (`CasGuard::Absent`) and rejects it over any
    /// (`Ownership::cas_owner` in `actor.rs`); the core then reads
    /// the record again, and that read refuses the claim.
    pub(super) fn claims_over_lost_record(
        &mut self,
        node: usize,
        cell: &str,
        guard: &CasGuard,
    ) -> bool {
        if self.config.faults.lost_records == 0.0 || !matches!(guard, CasGuard::Absent) {
            return false;
        }
        let listing = self.listing(node);
        let newest = self.store.view(listing.as_ref()).newest_ltx_owner(cell);
        self.lost_record_listed(listing.as_ref(), cell, newest.as_ref().map(|(e, _)| *e));
        newest.is_some() && self.config.mutation != Some(Mutation::HideLtx)
    }

    /// The shell listed `cell`'s LTX to read or guard a lost record, and
    /// found `newest`: count a lagged listing that saw no LTX, or an older
    /// newest epoch, than the bucket holds (`epoch-reused`).
    fn lost_record_listed(&mut self, listing: Option<&Listing>, cell: &str, newest: Option<Epoch>) {
        if listing.is_none() {
            return;
        }
        self.stats.listings.lagged += 1;
        match (newest, self.store.newest_ltx_epoch(cell)) {
            (None, Some(_)) => self.stats.listings.ltx_unlisted += 1,
            (Some(listed), Some(held)) if listed < held => {
                self.stats.listings.ltx_listed_stale += 1
            }
            _ => {}
        }
    }
}
