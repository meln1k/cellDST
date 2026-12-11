//! The epochs of a cell. Every claim of a cell takes the epoch after the
//! one its record held, and once a claim applied, the epoch it superseded
//! answers nothing new.

use celld_logic::Epoch;

use super::Checker;

impl Checker {
    /// An owner compare-and-swap applied at the bucket. Recorded when it
    /// applies, not when the node hears back: a node can lose the response
    /// to a claim that did take effect.
    ///
    /// **The epoch only grows.** Every activation advances it
    /// (`docs/guarantees.md`), so a claim at an epoch the cell already had
    /// gives one epoch two lineages, whether or not both ever run.
    pub fn claim_applied(&mut self, t: u64, cell: &str, epoch: Epoch, node: &str) {
        self.claims
            .insert((cell.to_string(), epoch, node.to_string()));
        (self.claimed_at)
            .entry((cell.to_string(), epoch))
            .or_insert(t);
        let newest = self.newest_epoch.entry(cell.to_string()).or_insert(0);
        if epoch <= *newest {
            let newest = *newest;
            self.violation(
                t,
                "epoch-reused",
                format!(
                    "{node} claimed {cell} at epoch {epoch}, but it already had epoch {newest}"
                ),
            );
        } else {
            // Watched: **a claim takes the next epoch.** Every claim is
            // guarded on the record it read and names that record's epoch
            // plus one (`next_writer_epoch`), or one for a cell with no
            // record, so the epochs of a cell have no gap.
            let skipped = (epoch != *newest + 1).then_some(*newest);
            *newest = epoch;
            if let Some(newest) = skipped {
                self.watch(
                    t,
                    "epoch-skipped",
                    format!("{cell} {epoch}"),
                    format!("{node} claimed {cell} at epoch {epoch} over epoch {newest}"),
                );
            }
        }
    }

    /// A shell repaired the lost record of `cell` at `epoch`, naming
    /// `owner` (`world/lost_record.rs`). Like a claim, the repair installs
    /// its owner, whom peers then route the cell to, and moves the record
    /// past every epoch below; but it starts no runtime.
    pub fn record_repaired(&mut self, t: u64, cell: &str, epoch: Epoch, owner: Option<&str>) {
        let key = (cell.to_string(), epoch);
        self.claimed_at.entry(key.clone()).or_insert(t);
        let owner = owner.map(str::to_string);
        self.repaired_at.entry(key).or_insert((t, owner));
        let newest = self.newest_epoch.entry(cell.to_string()).or_insert(0);
        *newest = (*newest).max(epoch);
    }

    /// **No answer from below a repaired record.** A repair of a lost
    /// record lands only after a hold twice as long as an ownership read
    /// vouches for outputs, so the old owner has read the record again,
    /// found it gone, and answers no request sent after the repair from
    /// its epoch. A read the core released on its lease, in a run whose
    /// clocks can disagree by more than the lease's margin, is watched as
    /// `leased-answer-after-repair` instead, as `stale-read` is.
    pub(super) fn answer_after_repair(
        &mut self,
        t: u64,
        who: &str,
        cell: &str,
        epoch: Epoch,
        sent_at: u64,
        leased: bool,
    ) {
        let repaired = self
            .repaired_at
            .range((cell.to_string(), epoch + 1)..=(cell.to_string(), Epoch::MAX))
            .find(|(_, (at, _))| *at < sent_at)
            .map(|((_, later), (at, _))| (*later, *at));
        if let Some((later, at)) = repaired {
            let detail = format!(
                "{who} answered a request for {cell} sent at {sent_at} from epoch {epoch}, \
                 after a repair of its lost record named epoch {later} at {at}"
            );
            let excused = leased && self.clocks_faulty;
            let kinds = ("answer-after-repair", "leased-answer-after-repair");
            let subject = format!("{who} {cell} {epoch}");
            self.broken_unless_leased(t, excused, kinds, subject, detail);
        }
    }

    /// `who` answered a request for `cell`, sent at `sent_at`, from
    /// `epoch`.
    ///
    /// Watched: **a superseded epoch answers nothing new.** Once a later
    /// epoch's claim has applied, the old epoch's owner has stopped its
    /// runtime, released the cell or lost its lease, so no request sent
    /// after that claim is answered from the old epoch, whether or not
    /// a write came between (`stale-read` needs one).
    pub(super) fn superseded_read(
        &mut self,
        t: u64,
        who: &str,
        cell: &str,
        epoch: Epoch,
        sent_at: u64,
    ) {
        let superseded = self
            .claimed_at
            .range((cell.to_string(), epoch + 1)..=(cell.to_string(), Epoch::MAX))
            .find(|(_, at)| **at < sent_at)
            .map(|((_, later), at)| (*later, *at));
        if let Some((later, at)) = superseded {
            self.watch(
                t,
                "superseded-read",
                format!("{who} {cell} {epoch}"),
                format!(
                    "{who} answered a request for {cell} sent at {sent_at} from epoch {epoch}, \
                     which epoch {later}'s claim superseded at {at}"
                ),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checks::Reveal;
    use crate::store::Store;

    #[test]
    fn a_claim_past_the_next_epoch_and_a_superseded_answer_are_watched() {
        let mut checker = Checker::default();
        checker.claim_applied(10, "c0", 1, "n0");
        checker.claim_applied(20, "c0", 2, "n1");
        let reveal = |sent_at| Reveal {
            cell: "c0".to_string(),
            epoch: 1,
            committed: None,
            seen: Vec::new(),
            sent_at,
            leased: false,
        };
        let store = Store::new(None);
        // Sent before the claim that superseded its epoch: in flight.
        checker.response_released(30, &store, "n0#1", &reveal(15));
        assert_eq!(checker.watched_kinds(), [] as [&str; 0]);
        checker.response_released(30, &store, "n0#1", &reveal(25));
        assert_eq!(checker.watched_kinds(), ["superseded-read"]);
        checker.claim_applied(40, "c0", 4, "n0");
        assert_eq!(
            checker.watched_kinds(),
            ["superseded-read", "epoch-skipped"]
        );
    }
}
