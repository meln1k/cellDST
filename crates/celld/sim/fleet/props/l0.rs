//! The properties of L0 GC (denoland/celld#303), judged from the bucket's
//! history of one run's LTX objects.
//!
//! L0 GC deletes, in an epoch its owner holds, the L0 objects that L1
//! objects of that epoch span. It keeps two: the newest L0 object, and a
//! paged epoch's marker.
//!
//! - **l0-deleted-uncovered**: a node deleted an L0 object of an epoch it
//!   claimed and still keeps that no L1 object of that epoch spanned: a hole
//!   in a level.
//! - **l0-tip-deleted**: a node deleted the newest L0 object of such an
//!   epoch.
//! - **l0-covered**: at the end of a run, an owner's epoch still lists L0
//!   objects that L1 objects cover, long after compaction last folded.
//!
//! A paged epoch's marker, and the fence against a successor that pages
//! from the epoch, are out of reach: the simulator restores no cell by
//! paging (`SimCellHost::restore_cell`).

use super::{Extras, Finding};
use celld_logic::l0_gc::{covers, is_marker, newest, spans};
use std::collections::BTreeMap;

/// `ltx/e<epoch>/<level>/<min>-<max>.ltx`, with hex level and txids, as
/// `(epoch, level, min, max)`.
fn ltx_object(rest: &str) -> Option<(u64, u32, u64, u64)> {
    let epoch = super::ltx_epoch(rest)?;
    let mut parts = rest.split('/').skip(2);
    let (level, name) = (parts.next()?, parts.next()?);
    let (min, max) = name.strip_suffix(".ltx")?.split_once('-')?;
    let hex = |txid| u64::from_str_radix(txid, 16).ok();
    let level = u32::from_str_radix(level, 16).ok()?;
    Some((epoch, level, hex(min)?, hex(max)?))
}

/// How long after compaction last folds an epoch its covered L0 objects
/// may stay: two maintenance ticks, one for a pass that failed, and half a
/// tick more for the pass itself.
const L0_GC_WITHIN_MS: i64 = crate::node_log::LOG_MAINTENANCE_TICK_MS as i64 * 5 / 2;

/// One run's LTX objects, as the bucket's changes leave them, and what
/// the end-of-run judgment of L0 GC needs besides.
#[derive(Default)]
pub(super) struct L0Ledger {
    /// Each cell's keys under `ltx/e<epoch>/` now, by the rest of the key
    /// after the cell, with when each landed.
    objects: BTreeMap<String, BTreeMap<String, i64>>,
    /// Each cell epoch's first txid: the lowest of the first object it got.
    bases: BTreeMap<(String, u64), u64>,
    /// Each node's process generation as its lease last named it, and when
    /// the lease first did.
    incarnations: BTreeMap<String, (String, i64)>,
}

impl L0Ledger {
    /// A key under `ltx/e<epoch>/` landed.
    pub(super) fn put(&mut self, cell: &str, rest: &str, at_ms: i64) {
        if let Some((epoch, _, min, _)) = ltx_object(rest) {
            (self.bases).entry((cell.to_string(), epoch)).or_insert(min);
        }
        let objects = self.objects.entry(cell.to_string()).or_default();
        objects.insert(rest.to_string(), at_ms);
    }

    /// Whether the bucket holds LTX for `cell` now.
    pub(super) fn has_ltx(&self, cell: &str) -> bool {
        self.objects
            .get(cell)
            .is_some_and(|objects| !objects.is_empty())
    }

    /// `node`'s lease named its process `generation` at `at_ms`.
    pub(super) fn lease(&mut self, node: &str, generation: &str, at_ms: i64) {
        if (self.incarnations.get(node)).is_none_or(|(last, _)| last != generation) {
            (self.incarnations).insert(node.to_string(), (generation.to_string(), at_ms));
        }
    }

    /// `cell`'s parsed objects of `epoch` now: level, range, and when each
    /// landed.
    fn epoch(&self, cell: &str, epoch: u64) -> Vec<(u32, (u64, u64), i64)> {
        (self.objects.get(cell).into_iter().flatten())
            .filter_map(|(rest, at_ms)| Some((ltx_object(rest)?, *at_ms)))
            .filter(|((e, ..), _)| *e == epoch)
            .map(|((_, level, min, max), at_ms)| (level, (min, max), at_ms))
            .collect()
    }

    /// A key under `ltx/e<epoch>/` went, deleted by `node`. `l0_gc` says
    /// the delete may be L0 GC's: the run has L0 GC, `node` claimed the
    /// epoch, and its newest claim is that epoch or the next. Returns the
    /// L0 findings when it is an L0 object of such an epoch, else `None`,
    /// for the caller to judge as epoch GC's.
    ///
    /// The epoch before the newest counts: a pass confirms the owner, then
    /// deletes, and the node can release the cell and claim the next epoch
    /// while the delete runs. That is safe for the same reason the order
    /// is the fence: the successor's listing follows its claim.
    pub(super) fn delete(
        &mut self,
        cell: &str,
        rest: &str,
        node: &str,
        l0_gc: bool,
        at_ms: i64,
    ) -> Option<Vec<Finding>> {
        if let Some(objects) = self.objects.get_mut(cell) {
            objects.remove(rest);
        }
        let (epoch, level, min, max) = ltx_object(rest)?;
        if level != 0 || !l0_gc {
            return None;
        }
        let objects = self.epoch(cell, epoch);
        let l1 = (objects.iter().filter(|(level, ..)| *level == 1)).map(|(_, range, _)| *range);
        let mut l0: Vec<(u64, u64)> = (objects.iter())
            .filter(|(level, ..)| *level == 0)
            .map(|(_, range, _)| *range)
            .collect();
        l0.push((min, max));
        let what = format!("{node} deleted {cell} e{epoch} L0 {min}..={max} at {at_ms}");
        let mut findings = Vec::new();
        if !covers(&spans(l1.collect()), (min, max)) {
            findings.push(("l0-deleted-uncovered", format!("{what}, which no L1 spans")));
        }
        if newest(&l0) == Some(l0.len() - 1) {
            findings.push(("l0-tip-deleted", format!("{what}, its newest L0")));
        }
        Some(findings)
    }

    /// **l0-covered** for every cell at the end of a run with `extras`:
    /// see [`L0Ledger::covered`]. Judged only where the record names a node
    /// whose lease still runs at the end, from when the record last changed
    /// or that node's process started, whichever came later, and only in a
    /// run with L0 GC and none of the faults that stall a node's
    /// maintenance passes past the window.
    pub(super) fn leftovers(
        &self,
        records: &BTreeMap<String, Vec<super::Record>>,
        leases: &BTreeMap<String, (String, u64, serde_json::Value)>,
        extras: Extras,
        end_ms: i64,
    ) -> Vec<Finding> {
        if !extras.compaction || extras.storage || extras.network || extras.hang {
            return Vec::new();
        }
        (self.owners(records, leases, end_ms).into_iter())
            .filter_map(|(cell, _, epoch, from_ms)| self.covered(cell, epoch, from_ms, end_ms))
            .collect()
    }

    /// Each cell whose record names a node whose lease still runs at
    /// `at_ms`: the cell, that node, the epoch, and when the node began to
    /// run it, which is when the record last changed or the node's process
    /// started, whichever came later.
    pub(super) fn owners<'a>(
        &self,
        records: &'a BTreeMap<String, Vec<super::Record>>,
        leases: &BTreeMap<String, (String, u64, serde_json::Value)>,
        at_ms: i64,
    ) -> Vec<(&'a str, &'a str, u64, i64)> {
        (records.iter())
            .filter_map(|(cell, history)| {
                let record = history.last().filter(|record| !record.node.is_empty())?;
                let alive = (leases.get(&record.node))
                    .is_some_and(|(_, expires_ms, _)| *expires_ms as i64 >= at_ms);
                let (_, since) = self.incarnations.get(&record.node).filter(|_| alive)?;
                let from_ms = (*since).max(record.at_ms);
                Some((cell.as_str(), record.node.as_str(), record.epoch, from_ms))
            })
            .collect()
    }

    /// The highest txid that a confirmed fold of `cell`'s `epoch` reached
    /// by `at_ms`, among the L1 objects that landed from `from_ms` on. A
    /// fold is confirmed as in [`L0Ledger::covered`], by a later L1 object
    /// above it: the round that uploaded it deleted its local L0 files
    /// before the next round began, so no wait is needed.
    pub(super) fn folded(&self, cell: &str, epoch: u64, from_ms: i64, at_ms: i64) -> Option<u64> {
        let l1: Vec<((u64, u64), i64)> = (self.epoch(cell, epoch).into_iter())
            .filter(|(level, _, landed_ms)| *level == 1 && *landed_ms <= at_ms)
            .map(|(_, range, landed_ms)| (range, landed_ms))
            .collect();
        let last_min = l1.iter().map(|((min, _), _)| *min).max()?;
        (l1.iter())
            .filter(|((_, max), landed_ms)| from_ms <= *landed_ms && *max < last_min)
            .map(|((_, max), _)| *max)
            .max()
    }

    /// **l0-covered**: at `end_ms`, `cell`'s `epoch`, which its owner ran
    /// from `from_ms` on, still lists L0 objects that confirmed L1 objects
    /// cover. An L1 object is confirmed when it landed after `from_ms` and
    /// at least [`L0_GC_WITHIN_MS`] before the end, and a later L1 object
    /// that starts above it landed that long before the end too: compaction
    /// seeks past what a round folded, so the later object shows that the
    /// round that uploaded this one finished, and L0 GC has had its window
    /// since.
    /// A round that fails after its upload folds the same txids again, and
    /// until one finishes L0 GC has nothing due.
    ///
    /// Three L0 objects may stay: the newest, the marker, and the highest
    /// one covered. A pass keeps the then newest object and decides the
    /// epoch through it, so once a newer object lands that one waits for
    /// the next fold. Only an L0 object that landed before the newest
    /// confirmed L1 object counts.
    fn covered(&self, cell: &str, epoch: u64, from_ms: i64, end_ms: i64) -> Option<Finding> {
        let objects = self.epoch(cell, epoch);
        let l1 = || objects.iter().filter(|(level, ..)| *level == 1);
        let confirmed: Vec<_> = l1()
            .filter(|(_, (_, max), at_ms)| {
                from_ms <= *at_ms
                    && *at_ms + L0_GC_WITHIN_MS <= end_ms
                    && l1().any(|(_, (later, _), later_ms)| {
                        later > max && *later_ms + L0_GC_WITHIN_MS <= end_ms
                    })
            })
            .collect();
        let folded_ms = confirmed.iter().map(|(.., at_ms)| *at_ms).max()?;
        let spans = spans(confirmed.iter().map(|(_, range, _)| *range).collect());
        let l0 = || objects.iter().filter(|(level, ..)| *level == 0);
        let ranges: Vec<(u64, u64)> = l0().map(|(_, range, _)| *range).collect();
        let tip = newest(&ranges).map(|index| ranges[index]);
        let base = self.bases.get(&(cell.to_string(), epoch)).copied()?;
        let mut covered: Vec<(u64, u64)> = l0()
            .filter(|(_, range, at_ms)| {
                *at_ms <= folded_ms
                    && Some(*range) != tip
                    && !is_marker(base, *range)
                    && covers(&spans, *range)
            })
            .map(|(_, range, _)| *range)
            .collect();
        covered.sort_unstable_by_key(|(_, max)| *max);
        covered.pop();
        let (first, last) = (covered.first()?, covered.last()?);
        Some((
            "l0-covered",
            format!(
                "{cell} e{epoch} keeps {} L0 objects ({}..={}) that an L1 covers at {end_ms}",
                covered.len(),
                first.0,
                last.1
            ),
        ))
    }
}
