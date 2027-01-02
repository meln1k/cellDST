//! A live owner writes its lost record back (`lost-record-unrepaired`).

use celld_logic::{Epoch, Phase};

use super::super::{Time, World};
use crate::checks::Watched;

/// How long past a third of a lease a live owner's repair of its lost
/// record may land (`judge_lost_repairs`): a refresh read and the repair
/// write, each a store round trip, at sim latency.
const OWNER_REPAIR_SLACK_MS: u64 = 3_000;

/// A lost record whose live owner held the cell resident at the record's
/// epoch, with a lease that vouched and a proof its refresh reads again:
/// that owner writes it back within a third of a lease.
pub(in crate::world) struct LostWatch {
    cell: String,
    node: usize,
    inc: u64,
    epoch: Epoch,
    from: Time,
}

impl World {
    /// Someone deleted `cell`'s record, which named `owner` at `epoch`. If
    /// that owner is up, holds the cell resident at that epoch with an
    /// ownership proof its refresh reads again, and its lease vouches, its
    /// own repair is judged (`judge_lost_repairs`).
    pub(in crate::world) fn watch_lost_record(
        &mut self,
        cell: &str,
        owner: Option<&str>,
        epoch: Epoch,
    ) {
        let Some(node) =
            (0..self.machines.len()).find(|&n| Some(self.machines[n].name.as_str()) == owner)
        else {
            return;
        };
        let m = &self.machines[node];
        let Some(p) = m.proc.as_ref() else {
            return;
        };
        let ledger = p.state.ledger();
        let judged = !ledger.fenced
            && ledger.vouches
            && ledger.cell(cell).is_some_and(|c| {
                *c.phase == (Phase::Resident { epoch })
                    && c.ownership_proof
                    && c.release_op.is_none()
            });
        if judged {
            let watch = LostWatch {
                cell: cell.to_string(),
                node,
                inc: m.inc,
                epoch,
                from: self.t,
            };
            drop(ledger);
            self.lost_watch.push(watch);
        }
    }

    /// The bucket took a repair of `cell`'s record naming `owner` at
    /// `epoch`: an owner repair under watch landed.
    pub(in crate::world) fn lost_record_repaired(
        &mut self,
        cell: &str,
        owner: Option<&str>,
        epoch: Epoch,
    ) {
        let bound = self.config.longest_ttl() / 3 + OWNER_REPAIR_SLACK_MS;
        let t = self.t;
        let mut landed = Vec::new();
        self.lost_watch.retain(|watch| {
            let done = watch.cell == cell && watch.epoch == epoch;
            if done {
                landed.push((watch.node, t - watch.from));
            }
            !done
        });
        for (node, after) in landed {
            if owner == Some(self.machines[node].name.as_str()) {
                self.stats.judged.lost_repairs += 1;
                self.stats.judged.lost_repairs_slow += u64::from(after > bound / 2);
            }
        }
    }

    /// Watched: **a live owner writes its lost record back** within a
    /// third of a lease and `OWNER_REPAIR_SLACK_MS` (`docs/guarantees.md`,
    /// `lost_record.rs`). Excused: the owner died, paused or was cut off, a
    /// bucket call of its failed, or it left the cell or its lease stopped
    /// vouching, in the window.
    pub(in crate::world) fn judge_lost_repairs(&mut self) {
        let t = self.t;
        let bound = self.config.longest_ttl() / 3 + OWNER_REPAIR_SLACK_MS;
        let mut kept = Vec::new();
        for watch in std::mem::take(&mut self.lost_watch) {
            if t < watch.from + bound {
                kept.push(watch);
                continue;
            }
            let m = &self.machines[watch.node];
            let alive = m.inc == watch.inc && m.proc.is_some();
            // An eviction or a release gave the cell up, which ends the
            // owner's claim to repair it; a reset for the loss itself is
            // what the property is about.
            let still = alive && {
                let ledger = m.proc().state.ledger();
                let left = ledger.cell(&watch.cell).is_none_or(|c| {
                    c.release_op.is_some()
                        || matches!(
                            c.phase,
                            Phase::Dormant { .. }
                                | Phase::EnsuringDurability { .. }
                                | Phase::Cleaning { .. }
                        )
                });
                ledger.vouches && !left
            };
            let disturbed = self.fault_end(watch.node, watch.from, t).is_some();
            // Named again, by a write other than a repair.
            let named =
                self.store.bucket_owner(&watch.cell) == Some((Some(m.name.as_str()), watch.epoch));
            if !still || disturbed || named {
                continue;
            }
            self.stats.judged.lost_repairs += 1;
            let who = self.who_at(watch.node, watch.inc);
            let recorded = self.store.recorded_owner(&watch.cell);
            let detail = format!(
                "{who} held {} resident at epoch {} with a vouching lease when its record was \
                 lost {} ms ago, and the record is {recorded:?}",
                watch.cell,
                watch.epoch,
                t - watch.from
            );
            let subject = format!("{who} {}", watch.cell);
            self.checker
                .watch(t, Watched::LostRecordUnrepaired, subject, detail);
        }
        self.lost_watch = kept;
    }
}
