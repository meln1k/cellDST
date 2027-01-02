//! The epochs of a cell. Every claim of a cell takes the epoch after the
//! one its record held, and once a claim applied, the epoch it superseded
//! answers nothing new.

use celld_logic::Epoch;

use super::{Checker, Watched};

/// What first installed a cell epoch in its owner record, and when.
#[derive(Debug)]
pub(crate) struct Installed {
    at: u64,
    /// `None` for a claim; for a shell's repair of a lost record, the node
    /// the repaired record names.
    repair: Option<Option<String>>,
}

impl Installed {
    /// Whether a repair installed the epoch, naming `node`.
    pub(super) fn repaired_for(&self, node: &str) -> bool {
        self.repair
            .as_ref()
            .is_some_and(|owner| owner.as_deref() == Some(node))
    }
}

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
        let installed = Installed {
            at: t,
            repair: None,
        };
        (self.installed)
            .entry((cell.to_string(), epoch))
            .or_insert(installed);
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
                    Watched::EpochSkipped,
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
        let repair = Some(owner.map(str::to_string));
        let installed = Installed { at: t, repair };
        (self.installed)
            .entry((cell.to_string(), epoch))
            .or_insert(installed);
        let newest = self.newest_epoch.entry(cell.to_string()).or_insert(0);
        *newest = (*newest).max(epoch);
    }

    /// `who` answered a request for `cell`, sent at `sent_at`, from
    /// `epoch`. Judged against every later epoch installed before the
    /// request was sent.
    ///
    /// **No answer from below a repaired record.** A repair of a lost
    /// record past the gap lands only after its owner's lease is dead and a
    /// peer has held the record for a lease, so no node answers a request
    /// sent after it on a read from before the loss (`lost_record.rs` in
    /// `celld_logic`); an owner's restore of its own epoch supersedes
    /// nothing. A read the core released on its lease, in a run whose
    /// clocks can disagree by more than the lease's margin, is watched as
    /// `leased-answer-after-repair` instead, as `stale-read` is.
    ///
    /// Watched: **a superseded epoch answers nothing new.** Once a later
    /// epoch's claim has applied, the old epoch's owner has stopped its
    /// runtime, released the cell or lost its lease, so no request sent
    /// after that claim is answered from the old epoch, whether or not
    /// a write came between (`stale-read` needs one). A repair among the
    /// later epochs is judged by the property above instead.
    pub(super) fn superseded_read(
        &mut self,
        t: u64,
        who: &str,
        cell: &str,
        epoch: Epoch,
        sent_at: u64,
        leased: bool,
    ) {
        let mut later = (self.installed)
            .range((cell.to_string(), epoch + 1)..=(cell.to_string(), Epoch::MAX))
            .filter(|(_, installed)| installed.at < sent_at)
            .map(|((_, later), installed)| (*later, installed.at, installed.repair.is_some()));
        let Some((first, at, _)) = later.clone().next() else {
            return;
        };
        let subject = format!("{who} {cell} {epoch}");
        let repaired = (later.find(|(_, _, repair)| *repair)).map(|(e, at, _)| (e, at));
        if let Some((later, at)) = repaired {
            let detail = format!(
                "{who} answered a request for {cell} sent at {sent_at} from epoch {epoch}, \
                 after a repair of its lost record named epoch {later} at {at}"
            );
            let excused = leased && self.clocks_faulty;
            let kinds = ("answer-after-repair", Watched::LeasedAnswerAfterRepair);
            self.broken_unless_leased(t, excused, kinds, subject, detail);
        } else {
            let detail = format!(
                "{who} answered a request for {cell} sent at {sent_at} from epoch {epoch}, \
                 which epoch {first}'s claim superseded at {at}"
            );
            self.watch(t, Watched::SupersededRead, subject, detail);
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

    #[test]
    fn an_answer_after_a_repair_breaks_only_answer_after_repair() {
        let mut checker = Checker::default();
        checker.claim_applied(10, "c0", 1, "n0");
        checker.claim_applied(20, "c0", 2, "n0");
        checker.record_repaired(30, "c0", 2 + (1 << 20), Some("n0"));
        // Epoch 2 is superseded by the repair alone; epoch 1 by a claim
        // first, then the repair.
        checker.superseded_read(40, "n0#1", "c0", 2, 35, false);
        checker.superseded_read(40, "n0#1", "c0", 1, 35, false);
        let kinds: Vec<_> = checker.reports.violations.iter().map(|v| v.kind).collect();
        assert_eq!(kinds, ["answer-after-repair", "answer-after-repair"]);
        assert!(
            checker.reports.watched.is_empty(),
            "{:?}",
            checker.reports.watched
        );
        // Sent before the repair, epoch 1 was only superseded by a claim.
        checker.superseded_read(40, "n0#1", "c0", 1, 25, false);
        assert_eq!(checker.reports.watched.len(), 1);
        assert_eq!(checker.reports.watched[0].kind, "superseded-read");
    }
}
