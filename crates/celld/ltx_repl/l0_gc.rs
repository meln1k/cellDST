//! L0 GC (denoland/celld#303): delete the L0 objects of an owner's own
//! epoch that L1 objects cover. `celld_logic::l0_gc::plan` decides which;
//! this lists the epoch, confirms the owner, and deletes. The node-log
//! maintenance loop schedules the passes (`NodeLogManager::gc_compacted_l0`).

use super::*;

/// How old an L1 object must be before L0 GC deletes the L0 objects it
/// covers: Litestream's default L0 retention. A reader that listed the
/// epoch before the L1 landed planned those L0 objects and is still
/// downloading them; the grace lets it finish.
pub(super) const L0_GC_GRACE_MS: u64 = 5 * 60 * 1000;

/// A bug the simulator plants in L0 GC: it rewrites the plan of each pass
/// from the listed L0 ranges, the listed L1 objects and the epoch's base,
/// for the check that must catch it (`sim/fleet/options.rs`).
#[cfg(all(test, celld_internal_tests))]
pub(crate) type PlantedL0Gc = fn(
    celld_logic::l0_gc::Plan,
    &[(u64, u64)],
    &[celld_logic::l0_gc::ListedL1],
    u64,
) -> celld_logic::l0_gc::Plan;

impl LtxRepl {
    /// How old an L1 object must be before L0 GC deletes the L0 objects it
    /// covers, or `None` when L0 GC is off.
    pub(crate) fn l0_gc_grace_ms(&self) -> Option<u64> {
        self.l0_gc_grace_ms
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn plant_l0_gc(&self, bug: PlantedL0Gc) {
        *self.l0_gc_planted.lock().unwrap() = Some(bug);
    }

    /// Each resident epoch whose compaction still runs, with the txid it
    /// has folded into L1 through.
    pub(crate) fn compacted_epochs(&self) -> Vec<((String, u64), u64)> {
        (self.cells.lock().unwrap().iter())
            .filter_map(|(key, handle)| {
                let compaction = handle.compaction.as_ref()?;
                let folded = compaction.compacted_txid.load(Ordering::SeqCst);
                (!compaction.halted()).then(|| (key.clone(), folded))
            })
            .collect()
    }

    /// One L0 GC pass over the owner's own epoch: the plan it carried out,
    /// so `plan.delete` is what it deleted. `None` when this node cannot
    /// decide for the epoch: the cell is not resident here with running
    /// compaction, or the ownership record no longer names this node.
    ///
    /// The order is epoch GC's (`gc_superseded_epochs`): list, then
    /// `confirm_owner`, then delete. A successor that pages from this epoch
    /// claims after that read, so its listing holds every L1 listed here
    /// and its cut is at or above them; no deleted L0 lies past its cut,
    /// where it would clip the L1 and need the L0.
    pub(crate) async fn gc_compacted_l0<F, Fut>(
        &self,
        cell: &str,
        epoch: u64,
        confirm_owner: F,
    ) -> anyhow::Result<Option<celld_logic::l0_gc::Plan>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<bool>>,
    {
        let Some(grace_ms) = self.l0_gc_grace_ms else {
            return Ok(None);
        };
        let handle = self
            .cells
            .lock()
            .unwrap()
            .get(&(cell.to_string(), epoch))
            .cloned();
        let Some(handle) = handle else {
            return Ok(None);
        };
        let Some(compaction) = handle.compaction.as_ref().filter(|c| !c.halted()) else {
            return Ok(None);
        };
        // Read before the listing, so the listing holds every L1 object of
        // the fold. The per-cell client, not the compaction's bundle
        // overlay: only objects under the prefix are deleted.
        let folded = compaction.compacted_txid.load(Ordering::SeqCst);
        let (l1, l0) = futures_util::future::try_join(
            handle.client.ltx_files(1, TXID(0)),
            handle.client.ltx_files(0, TXID(0)),
        )
        .await
        .map_err(|error| anyhow!("list {cell} e{epoch}: {error}"))?;
        let now = std::time::UNIX_EPOCH + Duration::from_millis(asyncrt::wall_ms().max(0) as u64);
        // An L1 of unknown or future age counts as just landed.
        let age_ms = |info: &celld_ltx::FileInfo| {
            (info.created_at)
                .and_then(|at| now.duration_since(at).ok())
                .map_or(0, |age| age.as_millis() as u64)
        };
        let l1: Vec<_> = (l1.iter())
            .map(|info| celld_logic::l0_gc::ListedL1 {
                min: info.min_txid.0,
                max: info.max_txid.0,
                age_ms: age_ms(info),
            })
            .collect();
        let ranges: Vec<_> = l0.iter().map(|f| (f.min_txid.0, f.max_txid.0)).collect();
        let base = compaction.base_txid;
        let plan = celld_logic::l0_gc::plan(&ranges, &l1, base, grace_ms, folded);
        #[cfg(all(test, celld_internal_tests))]
        let plan = match *self.l0_gc_planted.lock().unwrap() {
            Some(planted) => planted(plan, &ranges, &l1, base),
            None => plan,
        };
        if !plan.delete.is_empty() {
            if !confirm_owner().await? {
                return Ok(None);
            }
            let victims: Vec<_> = plan.delete.iter().map(|&index| l0[index].clone()).collect();
            handle
                .client
                .delete_ltx_files(&victims)
                .await
                .map_err(|error| anyhow!("delete {cell} e{epoch} L0: {error}"))?;
        }
        Ok(Some(plan))
    }
}
