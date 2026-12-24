//! The leader's bundles of its own session: the index of what each holds,
//! bundle GC, and the reads the compaction overlay makes from them.
//!
//! A bundle's rows leave the bounded row index once newer bundles push them
//! out, but what it carries per cell epoch, its highest txid, stays for as
//! long as the bundle does. That is all GC needs to judge a bundle, so GC
//! never reads a bundle this process indexed. Reading one on every pass
//! downloaded each retained bundle about every seven minutes in production
//! (faden-prod, December 2026).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::anyhow;
use celld_logic::log_tier;
use celld_ltx::bundle::BundleRow;
use futures_util::StreamExt;
use tracing::info;
use tracing::warn;

use super::mono_ms;
use super::NodeLogManager;
use super::COVERAGE_READ_CONCURRENCY;
use crate::bucket::BlobRange;
use crate::bucket::Bucket;

pub(crate) const BUNDLE_ROW_INDEX_CAPACITY: usize = 512;
const BUNDLE_GC_EXAMINED_PER_TICK: usize = 512;

/// Each cell epoch's highest txid in one bundle.
type Tops = BTreeMap<(String, u64), u64>;

struct IndexedBundle {
    /// What the bundle carries; it outlives the rows.
    tops: Tops,
    rows: Option<Vec<BundleRow>>,
}

fn bundle_tops(rows: &[BundleRow]) -> Tops {
    let mut tops = Tops::new();
    for row in rows {
        let top = tops.entry((row.cell.clone(), row.cell_epoch)).or_default();
        *top = row.txid.max(*top);
    }
    tops
}

/// The bundles this process wrote, with what each carries. Cell membership
/// stays complete for the process session, while full row metadata stays
/// bounded.
#[derive(Default)]
pub(super) struct BundleIndex {
    bundles: BTreeMap<String, IndexedBundle>,
    by_cell: BTreeMap<String, BTreeSet<String>>,
    recent: std::collections::VecDeque<String>,
    /// What GC read from bundles of the session it did not index: their
    /// credit check failed, or their PUT failed after it landed. Kept apart
    /// from `bundles`, because no credited row lives in them and the
    /// compaction overlay must not read them.
    unindexed: BTreeMap<String, Tops>,
}

/// One cell epoch's view of the index. The rows and the evicted bundles
/// come from one lock: an eviction between two reads could drop a bundle
/// from both.
struct CellBundleRows {
    located: Vec<celld_ltx::LocatedRow>,
    /// The evicted bundles that carry the cell epoch, with its highest txid
    /// in each. A cell needs one only until its per-cell coverage reaches
    /// that txid, so a covered cell costs no bundle read.
    evicted: Vec<(String, u64)>,
}

impl BundleIndex {
    pub(super) fn insert(&mut self, key: String, rows: Vec<BundleRow>) {
        let tops = bundle_tops(&rows);
        for (cell, _) in tops.keys() {
            self.by_cell
                .entry(cell.clone())
                .or_default()
                .insert(key.clone());
        }
        self.recent.push_back(key.clone());
        let previous = self.bundles.insert(
            key.clone(),
            IndexedBundle {
                tops,
                rows: Some(rows),
            },
        );
        debug_assert!(
            previous.is_none(),
            "bundle keys are unique within a session"
        );
        while self.recent.len() > BUNDLE_ROW_INDEX_CAPACITY {
            let oldest = self
                .recent
                .pop_front()
                .expect("an over-capacity bundle row index is not empty");
            if let Some(bundle) = self.bundles.get_mut(&oldest) {
                bundle.rows = None;
            }
        }
    }

    pub(super) fn rows(&self, key: &str) -> Option<Vec<BundleRow>> {
        self.bundles.get(key).and_then(|bundle| bundle.rows.clone())
    }

    fn tops(&self, key: &str) -> Option<Tops> {
        (self.bundles.get(key).map(|bundle| &bundle.tops))
            .or_else(|| self.unindexed.get(key))
            .cloned()
    }

    pub(super) fn bundles_for(&self, cell: &str) -> Vec<(String, Option<Vec<BundleRow>>)> {
        self.by_cell.get(cell).map_or_else(Vec::new, |keys| {
            keys.iter()
                .filter_map(|key| {
                    self.bundles
                        .get(key)
                        .map(|bundle| (key.clone(), bundle.rows.clone()))
                })
                .collect()
        })
    }

    fn cell_rows(&self, cell: &str, epoch: u64) -> CellBundleRows {
        let mut located = Vec::new();
        let mut evicted = Vec::new();
        for key in self.by_cell.get(cell).into_iter().flatten() {
            let Some(bundle) = self.bundles.get(key) else {
                continue;
            };
            match &bundle.rows {
                Some(rows) => located.extend(
                    rows.iter()
                        .filter(|row| row.cell == cell && row.cell_epoch == epoch)
                        .map(|row| celld_ltx::LocatedRow {
                            source: key.clone(),
                            row: row.clone(),
                        }),
                ),
                None => {
                    if let Some(top) = bundle.tops.get(&(cell.to_string(), epoch)) {
                        evicted.push((key.clone(), *top));
                    }
                }
            }
        }
        CellBundleRows { located, evicted }
    }

    fn remove(&mut self, keys: &[String]) {
        let removed: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
        for key in &removed {
            self.unindexed.remove(*key);
            let Some(bundle) = self.bundles.remove(*key) else {
                continue;
            };
            for (cell, _) in bundle.tops.keys() {
                let empty = self.by_cell.get_mut(cell).is_some_and(|cell_keys| {
                    cell_keys.remove(*key);
                    cell_keys.is_empty()
                });
                if empty {
                    self.by_cell.remove(cell);
                }
            }
        }
        self.recent.retain(|key| !removed.contains(key.as_str()));
    }
}

/// A bundle's rows, or `None` when it is gone. Its trailer names the length
/// of the footer that holds them, so two small ranged reads replace a
/// download of every L0 the bundle carries.
async fn read_rows(bucket: &Bucket, key: &str) -> anyhow::Result<Option<Vec<BundleRow>>> {
    let trailer = BlobRange::Suffix(celld_ltx::bundle::TRAILER_LEN);
    let Some(trailer) = bucket.get_range(key, trailer).await? else {
        return Ok(None);
    };
    let len = celld_ltx::bundle::rows_tail_len(&trailer)?;
    let Some(tail) = bucket.get_range(key, BlobRange::Suffix(len)).await? else {
        return Ok(None);
    };
    anyhow::ensure!(
        tail.len() as u64 == len,
        "bundle {key} is shorter than its footer"
    );
    Ok(Some(celld_ltx::bundle::decode_rows(&tail)?))
}

impl NodeLogManager {
    pub async fn gc_bundles(&self) -> anyhow::Result<()> {
        // Bound both the listing and the work. Restarting at the prefix
        // every tick starved newer, covered bundles behind an undrained
        // prefix forever. Advance after every examination, even a failed GET,
        // and wrap only when the page reaches the end of the session.
        const TICK_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);
        let mut cursor = self.bundle_gc_cursor.lock().await;
        let started = mono_ms();
        let prefix = format!("log/{}/bundle/", self.session);
        let page = self
            .bucket
            .list_page(
                &prefix,
                cursor.as_deref(),
                BUNDLE_GC_EXAMINED_PER_TICK,
                None,
            )
            .await?;
        let mut covered: BTreeMap<(String, u64), u64> = BTreeMap::new();
        let mut deletable: Vec<String> = Vec::new();
        let mut exhausted = true;
        for (examined, meta) in page.objects.into_iter().enumerate() {
            // Always examine one object so a slow listing cannot prevent
            // progress. The budget can stop the remainder of the page.
            if examined > 0 && mono_ms().saturating_sub(started) > TICK_BUDGET.as_millis() as u64 {
                exhausted = false;
                break;
            }
            let key = meta.key;
            *cursor = Some(key.clone());
            #[cfg(all(test, celld_internal_tests))]
            self.planted_evicted_bundle_reread(&key).await;
            let Some(tops) = self.bundle_tops(&key).await else {
                continue;
            };
            // A cell epoch's highest row stands for its others: a watermark
            // that covers it covers every lower one.
            let mut paired = Vec::with_capacity(tops.len());
            for (cell_epoch, top) in tops {
                // A cached watermark answers only the rows it reaches; a
                // higher row asks again, because only that question may read
                // the retired mark.
                let watermark = match covered.get(&cell_epoch) {
                    Some(watermark) if *watermark >= top => *watermark,
                    cached => {
                        let cached = cached.copied().unwrap_or(0);
                        let (cell, epoch) = &cell_epoch;
                        let watermark = self.ltx.covered_txid(cell, *epoch, top).await.max(cached);
                        covered.insert(cell_epoch, watermark);
                        watermark
                    }
                };
                paired.push((top, watermark));
                // One uncovered row retains the whole bundle. Do not pay
                // for every other cell before reaching the same answer.
                if !log_tier::bundle_deletable([(top, watermark)]) {
                    break;
                }
            }
            if !log_tier::bundle_deletable(paired) {
                continue;
            }
            deletable.push(key);
        }
        if exhausted && !page.truncated {
            *cursor = None;
        }
        if deletable.is_empty() {
            return Ok(());
        }
        // One DeleteObjects request instead of one DELETE per bundle: the
        // lab priced the per-key path at 9k class A operations an hour.
        let gone = self.bucket.delete_many(&deletable).await;
        if !gone.is_empty() {
            self.bundle_index.lock().unwrap().remove(&gone);
            info!(
                bundles = gone.len(),
                "bundle GC: drained bundles deleted in one batch"
            );
        }
        Ok(())
    }

    /// What one bundle of the session carries, for GC: from the index, or
    /// read once from the footer of a bundle the index never held. `None`
    /// keeps the bundle this pass.
    async fn bundle_tops(&self, key: &str) -> Option<Tops> {
        if let Some(tops) = self.bundle_index.lock().unwrap().tops(key) {
            return Some(tops);
        }
        match read_rows(&self.bucket, key).await {
            Ok(Some(rows)) => {
                let tops = bundle_tops(&rows);
                let mut index = self.bundle_index.lock().unwrap();
                index.unindexed.insert(key.to_string(), tops.clone());
                Some(tops)
            }
            Ok(None) => None,
            Err(error) => {
                warn!(%error, key, "bundle GC: an unindexed bundle's rows are unreadable; kept");
                None
            }
        }
    }

    /// The simulator's planted bug (`Mutation::RereadEvictedBundles`): GC
    /// downloads a bundle that left the row index, as it did before the
    /// index kept what each bundle carries. The verdict is unchanged.
    #[cfg(all(test, celld_internal_tests))]
    async fn planted_evicted_bundle_reread(&self, key: &str) {
        let planted = self
            .reread_evicted_bundles
            .load(std::sync::atomic::Ordering::Relaxed);
        if planted && self.bundle_index.lock().unwrap().rows(key).is_none() {
            let _ = self.bucket.get(key).await;
        }
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn plant_evicted_bundle_rereads(&self) {
        self.reread_evicted_bundles
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// One cell epoch's retained bundle rows, for the compaction overlay.
    /// A slow cell can outlive the bounded row index, so a row that left the
    /// index is read from the persisted bundles that the membership names.
    pub(crate) async fn rows_for(
        &self,
        cell: &str,
        epoch: u64,
    ) -> anyhow::Result<Vec<celld_ltx::LocatedRow>> {
        let CellBundleRows {
            mut located,
            evicted,
        } = self.bundle_index.lock().unwrap().cell_rows(cell, epoch);
        let highest = evicted.iter().map(|(_, top)| *top).max().unwrap_or(0);
        // The cell is normally resident for the whole compaction, so the
        // answer is its per-cell watermark; see `LtxRepl::covered_txid`.
        let covered = self.ltx.covered_txid(cell, epoch, highest).await;
        // A cache is not the source of truth. A slow cell can lose its first
        // row long before it reaches the compaction threshold. Read the rows
        // of only the evicted bundles that carry one of the cell's rows above
        // its coverage, with bounded concurrency. A failed read must fail the
        // compaction; treating it as no rows would hide a gap or report false
        // completion.
        let uncovered = evicted
            .into_iter()
            .filter_map(|(key, top)| (top > covered).then_some(key));
        let fetches = uncovered.map(|key| async move {
            // GC removes only rows covered by the per-cell layout. A
            // concurrent deletion is safe to omit.
            let rows = read_rows(&self.bucket, &key).await?.unwrap_or_default();
            anyhow::Ok((key, rows))
        });
        let mut fetches =
            futures_util::stream::iter(fetches).buffer_unordered(COVERAGE_READ_CONCURRENCY);
        while let Some(fetched) = fetches.next().await {
            let (key, rows) = fetched?;
            located.extend(
                rows.into_iter()
                    .filter(|row| row.cell == cell && row.cell_epoch == epoch)
                    .map(|row| celld_ltx::LocatedRow {
                        source: key.clone(),
                        row,
                    }),
            );
        }
        // A folded L0 can cover several rows still in the index. The
        // overlay deduplicates file starts, not interior transactions;
        // returning those rows merges the same transaction twice.
        located.retain(|located| located.row.txid > covered);
        Ok(located)
    }

    pub(crate) async fn fetch_bundle(&self, source: &str) -> anyhow::Result<Vec<u8>> {
        {
            let cache = self.bundle_cache.lock().await;
            if let Some((key, bytes)) = cache.as_ref() {
                if key == source {
                    return Ok(bytes.as_ref().clone());
                }
            }
        }
        let Some((bytes, _)) = self.bucket.get(source).await? else {
            anyhow::bail!("bundle {source} vanished");
        };
        let bytes: Vec<u8> = bytes.to_vec();
        *self.bundle_cache.lock().await = Some((source.to_string(), Arc::new(bytes.clone())));
        Ok(bytes)
    }

    /// Compaction can encounter a snapshot row larger than its input budget.
    /// Read only that row's requested bytes, without cloning or caching its
    /// complete bundle. The compactor validates the assembled LTX checksum.
    pub(crate) async fn fetch_bundle_range(
        &self,
        located: &celld_ltx::LocatedRow,
        offset: u64,
        len: u64,
    ) -> anyhow::Result<Vec<u8>> {
        let len = len.min(located.row.len.saturating_sub(offset));
        if len == 0 {
            return Ok(Vec::new());
        }
        let offset = located
            .row
            .offset
            .checked_add(offset)
            .ok_or_else(|| anyhow!("bundle row range overflows"))?;
        let range = BlobRange::Bounded {
            offset,
            length: len,
        };
        let Some(bytes) = self.bucket.get_range(&located.source, range).await? else {
            anyhow::bail!("bundle {} vanished", located.source);
        };
        anyhow::ensure!(bytes.len() as u64 == len, "bundle row range is short");
        Ok(bytes)
    }
}

#[cfg(all(test, not(celld_internal_tests)))]
mod tests {
    use super::*;

    fn row(cell: &str, cell_epoch: u64, txid: u64) -> BundleRow {
        BundleRow {
            cell: cell.into(),
            cell_epoch,
            txid,
            offset: 0,
            len: 1,
        }
    }

    /// A bundle that left the row index still answers what it carries per
    /// cell epoch: GC judges it, and the compaction overlay learns which
    /// evicted bundles hold the epoch and how high, without a read.
    #[test]
    fn an_evicted_bundle_keeps_each_cell_epochs_highest_txid() {
        let mut index = BundleIndex::default();
        index.insert(
            "b0".into(),
            vec![
                row("a", 1, 9),
                row("a", 2, 3),
                row("a", 1, 5),
                row("b", 1, 7),
            ],
        );
        index.insert("b1".into(), vec![row("a", 2, 4)]);
        for n in 0..BUNDLE_ROW_INDEX_CAPACITY {
            index.insert(format!("c{n:04}"), vec![row("c", 1, n as u64)]);
        }
        index.insert("last".into(), vec![row("a", 1, 11)]);
        assert_eq!(index.rows("b0"), None, "b0 left the row index");
        assert_eq!(
            index.tops("b0"),
            Some(Tops::from([
                (("a".into(), 1), 9),
                (("a".into(), 2), 3),
                (("b".into(), 1), 7)
            ]))
        );
        // Epoch 1 of `a`: b0 is evicted with its highest row, b1 holds
        // only epoch 2 and is left out, and the resident row is located.
        let rows = index.cell_rows("a", 1);
        assert_eq!(rows.evicted, [("b0".to_string(), 9)]);
        let located: Vec<_> = rows
            .located
            .iter()
            .map(|l| (l.source.as_str(), l.row.txid))
            .collect();
        assert_eq!(located, [("last", 11)]);
        assert_eq!(
            index.cell_rows("a", 2).evicted,
            [("b0".to_string(), 3), ("b1".to_string(), 4)]
        );
        // What GC read from an unindexed bundle answers until it is gone.
        index
            .unindexed
            .insert("u".into(), Tops::from([(("a".into(), 1), 2)]));
        assert!(index.tops("u").is_some());
        assert!(index
            .cell_rows("a", 1)
            .evicted
            .iter()
            .all(|(key, _)| key != "u"));
        index.remove(&["b0".into(), "u".into()]);
        assert_eq!((index.tops("b0"), index.tops("u")), (None, None));
        assert_eq!(index.cell_rows("b", 1).evicted, []);
    }
}
