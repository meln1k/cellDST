//! The local files a node deletes once nothing reads them again
//! (denoland/celld#311): the L0 files a compaction folded, and the live
//! databases of a cell's earlier epochs. A node that kept them ran out of
//! inodes long before bytes.

use super::*;

/// Delete the local L0 files of `handle` that a fold through `covered`
/// made redundant, and return how many went: every transaction of an open
/// epoch otherwise keeps a file on the node's disk. `Db::local_l0_after`
/// moves the readers above `covered`, under the replica's lock, which the
/// readers hold while they read. A closed replica has no files to delete.
pub(super) async fn retain_local_l0(handle: &CellHandle, covered: u64) -> celld_ltx::Result<usize> {
    let cell = handle.clone();
    asyncrt::on_disk(move || {
        let mut replica = cell.replica.lock().unwrap();
        managed_db_mut(&mut replica).map_or(Ok(0), |db| db.retain_l0_above(TXID(covered)))
    })
    .await
}

impl LtxRepl {
    /// The epochs of `stream`, a cell or a facet, with a database on this
    /// node's disk.
    pub(super) fn local_epochs(&self, stream: &str) -> Vec<celld_logic::LocalCell> {
        let filesystem = self.ltx_host.filesystem();
        let Ok(epochs) = filesystem.read_dir(&self.watch.join(stream).join("ltx")) else {
            return Vec::new();
        };
        let mut cells = Vec::new();
        for epoch_dir in epochs {
            let Some(epoch) = epoch_dir
                .file_name
                .to_str()
                .and_then(|name| name.strip_prefix('e'))
                .and_then(|epoch| epoch.parse::<u64>().ok())
            else {
                continue;
            };
            let is_file = |name: &str| {
                filesystem
                    .metadata(&epoch_dir.path.join(name))
                    .is_ok_and(|metadata| metadata.is_file)
            };
            // `.evicted` is what an eviction preserves; `.hibernated`
            // is the pre-2026-08-05 name of the same copy.
            let live = is_file("db.sqlite");
            if live || is_file("db.evicted") || is_file("db.hibernated") {
                cells.push(celld_logic::LocalCell {
                    id: stream.to_string(),
                    epoch,
                    live,
                });
            }
        }
        cells
    }

    /// After an activation of `cell` at `epoch`: delete the cell's live
    /// databases below it that no handle here holds.
    ///
    /// A cell that stops without an eviction leaves its database live: a
    /// crash, a fence, and a shutdown that runs out of time do. Nothing
    /// opens it again once the cell has a later epoch here. A restore starts
    /// from the bucket or from the epoch before's eviction copy, which the
    /// activation has already taken, and a clean reload resumes only the
    /// epochs it kept, which [`Self::prune_stale_live`] made the newest.
    /// An epoch with only an eviction copy stays, under the local cache's
    /// byte limit.
    ///
    /// An older epoch whose close has not finished keeps its handle in
    /// `cells` or `stopped_cells`, and its directory stays. The close gate
    /// makes that lookup atomic with a close moving the handle between the
    /// maps and with shutdown taking both; once shutdown began, nothing is
    /// pruned. The deletes run after the gate: an epoch without a handle
    /// gets none again, since nothing opens an older epoch. An eviction's
    /// `remove_local` holds no handle while it renames the database, but
    /// the core claims a cell again only after that step finishes.
    pub(super) fn prune_superseded(&self, cell: &str, epoch: u64) {
        let epochs = self.local_epochs(cell);
        let held: std::collections::BTreeSet<u64> = {
            let _close_gate = self.replica_close_gate.lock().unwrap();
            if self.stop.is_stopped() {
                return;
            }
            let cells = self.cells.lock().unwrap();
            let stopped = self.stopped_cells.lock().unwrap();
            (epochs.iter())
                .map(|local| local.epoch)
                .filter(|older| {
                    let key = (cell.to_string(), *older);
                    cells.contains_key(&key) || stopped.contains_key(&key)
                })
                .collect()
        };
        self.prune_below(cell, &epochs, epoch, |older| held.contains(&older));
    }

    /// When a process starts, before its core reads the disk: delete every
    /// live database below the newest local epoch of its cell or facet,
    /// live or an eviction copy. Earlier processes left them, and nothing
    /// opens them again.
    pub(crate) fn prune_superseded_at_boot(&self) {
        for cell in self.subdirs(&self.watch) {
            for stream in self.streams_of(&cell) {
                let epochs = self.local_epochs(&stream);
                if let Some(newest) = epochs.iter().map(|local| local.epoch).max() {
                    self.prune_below(&stream, &epochs, newest, |_| false);
                }
            }
        }
    }

    /// `Effect::DiscardLocal`: delete the live databases of `cell` and its
    /// facets at `epoch` and below that no handle here holds, as
    /// [`Self::prune_superseded`] judges a handle held.
    pub(crate) fn discard_local(&self, cell: &str, epoch: u64) {
        #[cfg(all(test, celld_internal_tests))]
        if self.keep_discarded.load(Ordering::SeqCst) {
            return;
        }
        for stream in self.streams_of(cell) {
            self.prune_superseded(&stream, epoch.saturating_add(1));
        }
    }

    /// Plant the simulator's bug: `discard_local` deletes nothing.
    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn plant_keep_discarded(&self) {
        self.keep_discarded.store(true, Ordering::SeqCst);
    }

    /// `cell` and each of its facets at any depth
    /// (`engine_api::facet_cell`).
    fn streams_of(&self, cell: &str) -> Vec<String> {
        let mut streams = Vec::new();
        let mut pending = vec![cell.to_string()];
        while let Some(stream) = pending.pop() {
            let facets = self.subdirs(&self.watch.join(&stream).join("facets"));
            pending.extend(
                facets
                    .into_iter()
                    .map(|facet| format!("{stream}/facets/{facet}")),
            );
            streams.push(stream);
        }
        streams
    }

    /// The names of the directories in `path`.
    fn subdirs(&self, path: &Path) -> Vec<String> {
        let entries = self
            .ltx_host
            .filesystem()
            .read_dir(path)
            .unwrap_or_default();
        (entries.into_iter())
            .filter(|entry| entry.is_dir)
            .filter_map(|entry| entry.file_name.to_str().map(str::to_owned))
            .collect()
    }

    /// Delete the live databases among `epochs` of `stream` below `epoch`
    /// that are not `held`.
    fn prune_below(
        &self,
        stream: &str,
        epochs: &[celld_logic::LocalCell],
        epoch: u64,
        held: impl Fn(u64) -> bool,
    ) {
        let mut pruned = 0;
        for local in epochs {
            if !local.live || local.epoch >= epoch || held(local.epoch) {
                continue;
            }
            match self.remove_epoch_dir(stream, local.epoch) {
                Ok(()) => pruned += 1,
                Err(error) => {
                    warn!(cell = stream, epoch = local.epoch, %error, "superseded epoch prune failed");
                }
            }
        }
        if pruned > 0 {
            info!(
                event = "ltx_superseded_prune",
                cell = stream,
                epoch,
                pruned,
                "deleted superseded local epochs"
            );
        }
    }

    /// Remove one epoch's directory: its database, WAL, L0 files and
    /// eviction copy.
    pub(super) fn remove_epoch_dir(&self, cell: &str, epoch: u64) -> std::io::Result<()> {
        let db = self.db_path(cell, epoch);
        self.ltx_host
            .remove_dir_all(db.parent().expect("an epoch directory"))?;
        let mut preserved = self.preserved.lock().expect("preserved cache poisoned");
        preserved.forget(&db.with_extension("evicted"));
        preserved.forget(&db.with_extension("hibernated"));
        Ok(())
    }
}
