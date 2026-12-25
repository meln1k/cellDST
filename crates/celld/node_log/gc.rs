//! The owner's GC of its cells' LTX objects, run by the node-log
//! maintenance loop: epoch GC (denoland/celld#240) deletes the epochs below
//! a cell's restore chain, and L0 GC (denoland/celld#303) the L0 objects an
//! L1 object covers. Both pass over the resident root cells on one
//! schedule rule ([`GcSchedule`]), and both read the ownership record after
//! their listing and before they delete.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Mutex;

use celld_logic::l0_gc;
use tracing::info;
use tracing::warn;

use super::mono_ms;
use super::NodeLogManager;

/// The wait before epoch GC retries a cell whose last pass decided nothing
/// or left an epoch inside the grace, and before L0 GC retries one whose
/// pass found the cell no longer owned here.
const GC_RETRY_MS: u64 = 5 * 60 * 1000;

/// The wait before epoch GC looks again at a cell whose last pass deleted
/// everything it could, and before L0 GC looks again at an epoch whose
/// compaction has not folded past what it decided: an upload that raced
/// the last pass can still land an L0 object that an L1 covers.
const GC_SETTLED_RETRY_MS: u64 = 60 * 60 * 1000;

/// The most cells one maintenance pass examines for each GC. Each costs a
/// few bucket listings and an owner read, and on a fleet node the pass
/// shares the 30 s tick with the lease and log maintenance, so a node
/// holding thousands of cells spreads them over several ticks instead of
/// stalling the others behind one pass. A bucket node runs the passes alone
/// on the tick, and the bound still keeps one tick from listing the bucket
/// thousands of times.
const GC_CELLS_PER_PASS: usize = 32;

type CellEpoch = (String, u64);

/// L0 GC's waits (`celld_logic::l0_gc::Mark`).
const L0_GC_WAITS: l0_gc::Waits = l0_gc::Waits {
    tick_ms: super::LOG_MAINTENANCE_TICK_MS,
    retry_ms: GC_RETRY_MS,
    settled_ms: GC_SETTLED_RETRY_MS,
};

/// One GC's schedule: when each resident (cell, epoch) pair is next due,
/// in monotonic milliseconds, with what the GC's last pass left for it.
pub(super) struct GcSchedule<M> {
    entries: Mutex<BTreeMap<CellEpoch, (u64, M)>>,
}

impl<M: Copy + Default> GcSchedule<M> {
    pub(super) fn new() -> Self {
        Self {
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// The root cells of `present`, each resident pair with what the GC
    /// judges it by, that are due at `now`: the longest-due first, at most
    /// [`GC_CELLS_PER_PASS`]. A pair is due `wait(mark, judged)` after the
    /// time its last pass recorded. Every pair not present is forgotten.
    ///
    /// A facet stream is skipped: it has no ownership record to confirm,
    /// its epochs are a sparse subset of its root's, and its own chain base
    /// is usually far below the root's.
    ///
    /// A pair seen for the first time is due from `now`, so it queues
    /// behind every overdue pair and ages like them. Due time 0 for an
    /// unseen pair put a node that gains more than [`GC_CELLS_PER_PASS`]
    /// cells per tick ahead of every overdue pair for as long as the
    /// arrivals lasted. Stamping `now` without recording it would restart
    /// the wait of an unexamined pair on every pass, so the stamp is kept.
    pub(super) fn due<J>(
        &self,
        present: impl IntoIterator<Item = (CellEpoch, J)>,
        now: u64,
        wait: impl Fn(&M, &J) -> u64,
    ) -> Vec<CellEpoch> {
        let present: BTreeMap<CellEpoch, J> = (present.into_iter())
            .filter(|((cell, _), _)| !crate::engine_api::is_facet_cell(cell))
            .collect();
        let mut entries = self.entries.lock().unwrap();
        entries.retain(|key, _| present.contains_key(key));
        let mut due: Vec<(u64, CellEpoch)> = (present.into_iter())
            .map(|(key, judged)| {
                let (at, mark) = *entries.entry(key.clone()).or_insert((now, M::default()));
                (at.saturating_add(wait(&mark, &judged)), key)
            })
            .filter(|(at, _)| *at <= now)
            .collect();
        due.sort();
        (due.into_iter().take(GC_CELLS_PER_PASS))
            .map(|(_, key)| key)
            .collect()
    }

    /// What the last pass over `key` left, or the default for one not
    /// seen.
    pub(super) fn mark(&self, key: &CellEpoch) -> M {
        (self.entries.lock().unwrap().get(key)).map_or_else(M::default, |(_, mark)| *mark)
    }

    /// Record a pass over `key`: due again from `at`, with `mark` as what
    /// it left.
    pub(super) fn record(&self, key: CellEpoch, at: u64, mark: M) {
        self.entries.lock().unwrap().insert(key, (at, mark));
    }
}

impl NodeLogManager {
    /// Does the ownership record still name this node at `epoch`? Each GC
    /// reads it only after its own listing; see
    /// [`crate::ltx_repl::LtxRepl::gc_superseded_epochs`] for why that order
    /// is the fence.
    async fn owns_epoch(&self, cell: &str, epoch: u64) -> anyhow::Result<bool> {
        Ok(matches!(
            self.ownership.read_owner(cell).await?,
            Some(record)
                if record.node.as_deref() == Some(self.node.as_str()) && record.epoch == epoch
        ))
    }

    /// The maintenance pass of epoch GC (denoland/celld#240): for each root
    /// cell this node holds, delete the epochs below its restore chain's
    /// base. Off unless `CELLD_LTX_RETENTION_SECS` is positive. A pass that
    /// decides nothing (an idle cell whose opener is not listed yet, a paged
    /// cell still filling, an epoch inside the grace) waits
    /// [`GC_RETRY_MS`] instead of listing the bucket every tick. A
    /// per-cell failure does not stop the pass.
    pub async fn gc_superseded_epochs(&self) -> anyhow::Result<()> {
        let Some(grace_ms) = self.ltx.epoch_gc_grace_ms() else {
            return Ok(());
        };
        let resident: BTreeSet<CellEpoch> = self.ltx.resident_epochs().into_iter().collect();
        let due = (self.epoch_gc).due(
            resident.into_iter().map(|key| (key, ())),
            mono_ms(),
            |_, _| 0,
        );
        for (cell, epoch) in due {
            let wait = match self
                .ltx
                .gc_superseded_epochs(&cell, epoch, grace_ms, || self.owns_epoch(&cell, epoch))
                .await
            {
                Ok(Some(outcome)) => {
                    if !outcome.deleted.is_empty() {
                        info!(
                            event = "ltx_epoch_gc",
                            cell = %cell,
                            epoch,
                            retired_below = outcome.retired_below,
                            deleted = ?outcome.deleted,
                            "deleted superseded epoch prefixes"
                        );
                    }
                    // A settled cell is looked at again later, because a
                    // recovery upload issued before the retirement can still
                    // recreate a deleted prefix.
                    if outcome.settled {
                        GC_SETTLED_RETRY_MS
                    } else {
                        GC_RETRY_MS
                    }
                }
                Ok(None) => GC_RETRY_MS,
                Err(error) => {
                    warn!(
                        event = "ltx_epoch_gc",
                        cell = %cell,
                        epoch,
                        %error,
                        "epoch GC pass failed"
                    );
                    GC_RETRY_MS
                }
            };
            (self.epoch_gc).record((cell, epoch), mono_ms().saturating_add(wait), ());
        }
        Ok(())
    }

    /// The maintenance pass of L0 GC (denoland/celld#303): for each root
    /// cell this node holds whose compaction folded past what the last pass
    /// decided, delete the L0 objects of its epoch that L1 objects cover;
    /// see [`crate::ltx_repl::LtxRepl::gc_compacted_l0`]. Off when
    /// `CELLD_LTX_L0_RETENTION_SECS` is `0`. When each epoch is due again
    /// is `celld_logic::l0_gc::Mark`'s decision. A per-cell failure does not
    /// stop the pass.
    ///
    /// Epoch GC and L0 GC each read the ownership record. One read cannot
    /// serve both: each must follow its own listing, since the order is the
    /// fence, and a cell that both act on in one pass is rare.
    pub async fn gc_compacted_l0(&self) -> anyhow::Result<()> {
        if self.ltx.l0_gc_grace_ms().is_none() {
            return Ok(());
        }
        let due = (self.l0_gc).due(
            self.ltx.compacted_epochs(),
            mono_ms(),
            |mark: &l0_gc::Mark, folded| mark.due_after(*folded, L0_GC_WAITS),
        );
        for key in due {
            let (cell, epoch) = (&key.0, key.1);
            let pass = match (self.ltx)
                .gc_compacted_l0(cell, epoch, || self.owns_epoch(cell, epoch))
                .await
            {
                Ok(Some(plan)) => {
                    if !plan.delete.is_empty() {
                        info!(
                            event = "ltx_l0_gc",
                            cell = %cell,
                            epoch,
                            deleted = plan.delete.len(),
                            through = plan.through,
                            "deleted L0 objects an L1 object covers"
                        );
                    }
                    l0_gc::Pass::Planned(plan)
                }
                Ok(None) => l0_gc::Pass::NotOwned,
                Err(error) => {
                    warn!(event = "ltx_l0_gc", cell = %cell, epoch, %error, "L0 GC failed");
                    l0_gc::Pass::Failed
                }
            };
            let (wait, mark) = self.l0_gc.mark(&key).after(&pass, L0_GC_WAITS);
            (self.l0_gc).record(key, mono_ms().saturating_add(wait), mark);
        }
        Ok(())
    }
}
