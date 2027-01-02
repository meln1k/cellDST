//! What a session's followers hold of its log (`gather`), and the fold of
//! one cell's tail into the bucket before the cell restores here
//! (`fold_tail`, production's `fold_cell`). Recovery gathers the same way
//! for a dead session's whole log (`recovery`). Both judge what they
//! gathered with `log_tier::fold_verdict`, as production does.

use std::collections::BTreeMap;

use celld_logic::log_tier::{self, FoldVerdict, Shipper};
use celld_logic::{Epoch, Failure};

use super::super::{shutdown, World};
use super::Posture;
use crate::{Mutation, WriteId};

/// What the members of a session that answer hold of it.
pub(super) struct Gathered {
    pub(super) answering: Vec<usize>,
    /// The longest copy of each cell epoch among them.
    pub(super) copies: BTreeMap<(String, Epoch), Vec<WriteId>>,
    /// One of them holds everything the session shipped.
    pub(super) witnessed: bool,
    /// A member that did not answer might still come back.
    pub(super) undecided: bool,
}

impl World {
    /// What the members of `session` that answer now hold of it: of
    /// `cell` alone, when given. A member that answers holding every frame
    /// up to the highest it received is a witness; one that answers without it, or whose machine
    /// is retired, is conclusively gone; one that does not answer is
    /// undecided.
    pub(super) fn gather(&self, session: &str, cell: Option<&str>) -> Gathered {
        let mut gathered = Gathered {
            answering: Vec::new(),
            copies: BTreeMap::new(),
            witnessed: false,
            undecided: false,
        };
        let entry = self.session(session);
        // What the bucket has of each cell epoch below a fragment: its
        // per-cell prefix, or this session's bundles, which the fold and
        // the recovery upload first.
        let bundles = self.store.bundle_rows(session, cell);
        let bucket = |c: &str, epoch: Epoch| {
            let bundled = bundles.get(&(c.to_string(), epoch)).map_or(0, Vec::len);
            self.store.percell_len(c, epoch).max(bundled)
        };
        for &member in &entry.ensemble {
            let m = &self.machines[member];
            if !m.serves_follower_disk() {
                // A machine that left for good is gone only once its
                // member fate is decided, as production's grace has it.
                let gone = m.retired && m.gone_from.is_none_or(|gone| self.t >= gone);
                gathered.undecided |= !gone;
                continue;
            }
            gathered.answering.push(member);
            // A member still on an earlier log epoch holds nothing of this
            // one; what it holds of the earlier, the reopen tiered.
            let frames = m.disk.log.joined.get(session);
            if frames.is_some_and(|f| f.epoch < entry.epoch) {
                continue;
            }
            gathered.witnessed |= frames.is_some_and(|f| f.held == f.highest);
            for ((s, c, epoch), copy) in &m.disk.log.copies {
                if s != session || cell.is_some_and(|cell| cell != c) {
                    continue;
                }
                // A fragment that starts past what the bucket holds leaves
                // a hole: its rows cannot be restored.
                if bucket(c, *epoch) < copy.from {
                    continue;
                }
                let longest = gathered.copies.entry((c.clone(), *epoch)).or_default();
                if copy.rows.len() > longest.len() {
                    *longest = copy.rows.clone();
                }
            }
        }
        gathered
    }

    /// `fold_cell`, as a restore here reaches the bucket: upload what the
    /// followers of this process's session hold of `cell`, the tail an
    /// epoch that ended without its final upload left. Without a witness,
    /// a session that may have fleet acks fails the restore rather than
    /// open a database that may miss acknowledged writes, until no answer
    /// can change; then it declares the loss (`log_tier::fold_verdict`).
    /// A recovery or a fold reads the session's record: it must say the
    /// log epoch may have fleet acks if the fleet proved any.
    pub(super) fn judge_activated(&mut self, session: &str) {
        let entry = self.session(session);
        if entry.credited && !entry.proved {
            let who = self.who_at(entry.node, entry.inc);
            let log_epoch = entry.epoch;
            self.checker.credit_unactivated(self.t, &who, log_epoch);
        }
    }

    pub(in crate::world) fn fold_tail(
        &mut self,
        node: usize,
        inc: u64,
        cell: &str,
    ) -> Result<(), Failure> {
        let session = shutdown::generation(node, inc);
        if !self.sessions.contains_key(&session) {
            return Ok(());
        }
        if self.machines[node].partition.is_some() {
            return Err(Failure::Ambiguous);
        }
        let gathered = self.gather(&session, Some(cell));
        self.judge_activated(&session);
        let entry = self.session(&session);
        // The shipper at the record's log epoch, which `fold_verdict` may
        // degrade, as the shell's `fold_cell` does. The answer can outlive
        // the process that asked; then no restore takes it, a dead
        // session's loss is recovery's to declare, and the fold stays as
        // conservative as one with a round out.
        let (epoch, proved, witnessed) = (entry.epoch, entry.proved, gathered.witnessed);
        let m = &self.machines[node];
        let asker = m.proc.as_ref().filter(|_| m.inc == inc);
        let gone = asker.is_none();
        // The asker's log posture, if it still ships this session's epoch.
        let posture = (asker.and_then(|p| p.log.as_ref()))
            .filter(|log| log.session == session && log.epoch == epoch)
            .map(|log| log.posture);
        let shipper = match posture {
            // A gone asker's last rounds may still land, so the fold waits
            // as for a round out. Production has no such case: a process
            // that is gone decides nothing.
            _ if gone => Shipper::RoundOut,
            Some(posture) => {
                Shipper::at_epoch(self.outstanding(node), posture == Posture::Shipping)
            }
            None => Shipper::Stopped,
        };
        let wait = self.config.mutation != Some(Mutation::LossWithoutWaiting);
        let undecided = gathered.undecided && wait;
        let verdict = log_tier::fold_verdict(proved, witnessed, undecided, shipper);
        if verdict == (FoldVerdict::DeclareLoss { degrade: true }) {
            self.degrade(node, "a fold found no member holding the log epoch");
        }
        if verdict == FoldVerdict::Refuse {
            self.note(|| format!("fold of {cell} in {session} finds no complete follower"));
            return Err(Failure::Ambiguous);
        }
        let writer = self.who_at(node, inc);
        for ((cell, epoch), content) in self.store.bundle_rows(&session, Some(cell)) {
            self.land_upload(World::node_of(&writer), &writer, &cell, epoch, &content);
        }
        for ((cell, epoch), content) in gathered.copies {
            self.land_upload(World::node_of(&writer), &writer, &cell, epoch, &content);
        }
        // Declared once what the fold restores is in, and of this cell
        // only: the process's other cells are still open or fold later.
        if let FoldVerdict::DeclareLoss { .. } = verdict {
            self.note(|| format!("fold of {cell} in {session} declares a loss"));
            let on_disk: Vec<_> = (self.machines.iter())
                .filter(|m| !m.retired)
                .flat_map(|m| &m.disk.log.copies)
                .filter(|((s, c, _), _)| *s == session && c == cell)
                .map(|((_, cell, epoch), copy)| (cell.clone(), *epoch, copy.rows.as_slice()))
                .collect();
            let lost = self
                .checker
                .declare_loss(self.t, &writer, Some(cell), &on_disk);
            self.stats.fleet_losses += lost;
        }
        Ok(())
    }
}
