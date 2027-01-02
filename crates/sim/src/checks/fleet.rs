//! The node log's properties: what its followers append and fsync, what
//! a fleet proof credits, what a declared loss may lose, and what bundle
//! GC may delete.

use celld_logic::Epoch;

use super::{Checker, Watched};
use crate::WriteId;

impl Checker {
    /// Process `who` opened a log that `ensemble` follows, or reopened it
    /// at a new log epoch.
    pub fn log_opened(&mut self, who: &str, ensemble: &[usize]) {
        let ensembles = self.ensembles.entry(who.to_string()).or_default();
        ensembles.push(ensemble.to_vec());
    }

    /// Watched: **the fleet proves only what the current ensemble holds.**
    /// `who`'s log proved `proved` of a cell epoch through the fleet: every
    /// follower of its newest log epoch must have fsynced it. A proof
    /// backed by an earlier ensemble rests on copies its members drop.
    pub fn fleet_proof(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, proved: &[WriteId]) {
        let current = self.ensembles.get(who).and_then(|e| e.last());
        let backed = current.is_some_and(|ensemble| {
            ensemble.iter().all(|&f| {
                let key = (who.to_string(), f, cell.to_string(), epoch);
                (self.fsynced.get(&key)).is_some_and(|held| held.starts_with(proved))
            })
        });
        if !backed {
            self.watch(
                t,
                Watched::FleetProofUnbacked,
                format!("{who} {cell}"),
                format!(
                    "{who} proved {} writes of {cell} epoch {epoch} through a fleet whose \
                     current followers did not all fsync them",
                    proved.len()
                ),
            );
        }
    }

    /// Watched: **the activation fence.** A recovery or a fold read the
    /// record of `who`'s log at `log_epoch` as having no fleet acks, though
    /// the fleet proved writes at that epoch. Reading it so, a recovery
    /// seals what it gathered as if nothing had been acknowledged, and a
    /// fold trusts an incomplete follower (`LiveLogTransitions::activate`).
    pub fn credit_unactivated(&mut self, t: u64, who: &str, log_epoch: u64) {
        self.watch(
            t,
            Watched::CreditBeforeActivation,
            format!("{who} {log_epoch}"),
            format!(
                "a recovery or fold read {who}'s log record at log epoch {log_epoch} as having \
                 no fleet acks, though the fleet proved writes at it"
            ),
        );
    }

    /// Watched: **bundle GC deletes only covered rows.** A deleted bundle
    /// of `session` carried acknowledged writes of a cell epoch that the
    /// per-cell layout does not hold (`bundle_deletable`): no fold or
    /// recovery can restore them from the bucket any more.
    pub fn bundle_deleted(
        &mut self,
        t: u64,
        session: &str,
        cell: &str,
        epoch: Epoch,
        lost: &[WriteId],
    ) {
        if let Some(first) = lost.first() {
            self.watch(
                t,
                Watched::BundleDeletedUncovered,
                format!("{session} {cell} {epoch}"),
                format!(
                    "a bundle of {session} was deleted holding {} acknowledged write(s) of \
                     {cell} epoch {epoch} that no per-cell prefix holds, first {first}",
                    lost.len()
                ),
            );
        }
    }

    /// Watched: **a bundle credits only what the bucket holds.** `who`
    /// credited `len` writes of a cell epoch to a bundle: the bucket must
    /// hold them, in a prefix or a bundle a recovery can still drain. One
    /// that landed after its session was sealed holds nothing.
    pub fn bundle_credited(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, len: usize) {
        let held = self.held(cell, epoch).len();
        if held < len {
            self.watch(
                t,
                Watched::BundleCreditUnheld,
                format!("{who} {cell}"),
                format!(
                    "{who} credited {len} writes of {cell} epoch {epoch} to a bundle, \
                     but the bucket holds {held}"
                ),
            );
        }
    }

    /// Watched: **a degraded log reopens.** In a quiet fleet, once the
    /// bucket holds everything it shipped and a peer could follow it, a
    /// degraded log reopens at the next log epoch within a few maintain
    /// ticks (`maintain`).
    pub fn reopen_stuck(&mut self, t: u64, who: &str, stalled_ms: u64) {
        self.watch(
            t,
            Watched::ReopenStuck,
            who.to_string(),
            format!("{who}'s log stayed degraded {stalled_ms} ms with a peer to recruit"),
        );
    }

    /// Watched: **sealing is permanent on a follower disk.** Record an
    /// accepted append, even if fresh ownership checks later prevent any
    /// client from observing it.
    pub fn follower_appended(&mut self, t: u64, follower: usize, session: &str, sealed: bool) {
        if sealed {
            self.watch(
                t,
                Watched::AppendAfterSeal,
                format!("{follower} {session}"),
                format!("follower {follower} accepted an append to sealed session {session}"),
            );
        }
    }

    /// A follower fsynced a cell epoch's database for leader `who`.
    pub fn follower_fsynced(
        &mut self,
        who: &str,
        follower: usize,
        cell: &str,
        epoch: Epoch,
        content: &[WriteId],
    ) {
        let key = (who.to_string(), follower, cell.to_string(), epoch);
        let held = self.fsynced.entry(key).or_default();
        if content.len() > held.len() {
            *held = content.to_vec();
        }
    }

    /// Whether every follower of one log epoch of `who`'s log has fsynced
    /// `seen`, write for write, at this cell epoch. Such a write needs no
    /// ownership read: a takeover recovers the log first, and recovery
    /// seals each follower before it gathers what they hold; a reopen first
    /// puts what the old epoch shipped in the bucket.
    pub(super) fn fleet_holds(
        &self,
        who: &str,
        cell: &str,
        epoch: Epoch,
        seen: &[WriteId],
    ) -> bool {
        let mut ensembles = self.ensembles.get(who).into_iter().flatten();
        ensembles.any(|ensemble| {
            ensemble.iter().all(|&f| {
                let key = (who.to_string(), f, cell.to_string(), epoch);
                self.fsynced
                    .get(&key)
                    .is_some_and(|held| held.starts_with(seen))
            })
        })
    }

    /// Recovery found every follower of `who`'s log gone with its disk and
    /// declared a bounded loss, as production may; or `who`'s own fold of
    /// `only_cell` did, once no answer could change. The acknowledged writes
    /// only that log held, of that cell when one is named, and the bucket
    /// still lacks, are gone; forget them, so no later check expects them.
    /// Returns how many.
    ///
    /// Watched: **a loss is declared only for writes that are gone.** A
    /// forgiven write that a follower disk of a machine still in the fleet
    /// holds (`on_disk`) was not lost; the declaration hid it.
    pub fn declare_loss(
        &mut self,
        t: u64,
        who: &str,
        only_cell: Option<&str>,
        on_disk: &[(String, Epoch, &[WriteId])],
    ) -> u64 {
        let lost: Vec<(String, Epoch, WriteId)> = self
            .fleet_acked
            .iter()
            .filter(|(w, cell, _, _)| w == who && only_cell.is_none_or(|only| only == cell))
            .filter(|(_, cell, epoch, write)| !self.held(cell, *epoch).contains(write))
            .map(|(_, cell, epoch, write)| (cell.clone(), *epoch, *write))
            .collect();
        for (cell, epoch, write) in &lost {
            let kept = (on_disk.iter())
                .any(|(c, e, rows)| c == cell && e == epoch && rows.contains(write));
            if kept {
                self.watch(
                    t,
                    Watched::UnjustifiedLoss,
                    format!("{who} {cell}"),
                    format!(
                        "{who}'s declared loss forgave write {write} of {cell} epoch {epoch}, \
                         which a follower disk still holds"
                    ),
                );
            }
            self.acked.remove(&(cell.clone(), *epoch, *write));
            self.handler_proven.remove(&(cell.clone(), *epoch, *write));
            // A consumption the loss forgave may fire again.
            (self.alarm_calls).retain(|(c, _), (first, _)| c != cell || first != write);
            if let Some(acks) = self.acked_at.get_mut(cell) {
                acks.retain(|(_, w)| w != write);
            }
        }
        lost.len() as u64
    }
}
