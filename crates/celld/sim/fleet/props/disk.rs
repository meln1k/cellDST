//! The properties of what a node keeps on its own disk (denoland/celld#311),
//! judged from each machine's files as the clients listed them at the end
//! of a run. A node deletes the local L0 files a fold covered, and the live
//! databases of a cell's older epochs; one that kept them ran out of inodes.
//!
//! - **local-epoch-superseded**: a disk keeps a live database of a cell
//!   below a later epoch of that cell.
//! - **local-l0-covered** (compaction extra): the owner's disk keeps local
//!   L0 files of the epoch it runs that a fold of its process covered,
//!   other than the newest, which the capture reads.

use super::super::run::Disk;
use super::l0::L0Ledger;
use super::{Extras, Finding, Record};
use std::collections::BTreeMap;

/// What the disk checks found, and how many cases each judged: a check
/// that judged none passed without testing anything.
#[derive(Clone, Copy, Debug, Default)]
pub(in super::super) struct Judged {
    /// Owned epochs with local L0 files and a confirmed fold.
    pub(in super::super) l0: usize,
    /// Cells on a disk whose node held an earlier epoch of them, by their
    /// owner records, than the newest one the disk keeps: where an older
    /// live database can be left. A clean eviction leaves none, so this
    /// shows the check had cases, not that a prune ran.
    pub(in super::super) superseded: usize,
}

/// Judge every disk listing of a run.
pub(super) fn check(
    ledger: &L0Ledger,
    disks: &[Disk],
    records: &BTreeMap<String, Vec<Record>>,
    leases: &BTreeMap<String, (String, u64, serde_json::Value)>,
    extras: Extras,
) -> (Vec<Finding>, Judged) {
    let mut findings = Vec::new();
    let mut judged = Judged::default();
    for disk in disks {
        let local = LocalFiles::of(disk);
        judged.superseded += local.superseded(disk, records, &mut findings);
        if extras.compaction {
            judged.l0 += local.covered(disk, ledger, records, leases, &mut findings);
        }
    }
    (findings, judged)
}

/// What one disk listing holds of the cells' epochs.
#[derive(Default)]
struct LocalFiles<'a> {
    /// Each cell's epochs with a database, and whether it is live
    /// (`db.sqlite`) rather than an eviction copy.
    databases: BTreeMap<&'a str, BTreeMap<u64, bool>>,
    /// Each cell epoch's local L0 files, by max txid.
    l0: BTreeMap<(&'a str, u64), Vec<u64>>,
}

impl<'a> LocalFiles<'a> {
    /// Sort `disk`'s files under `<cell>/ltx/e<epoch>/`: its databases,
    /// and its L0 files under `.db.sqlite-litestream/ltx/0/`.
    fn of(disk: &'a Disk) -> Self {
        let mut local = Self::default();
        for file in &disk.files {
            let parts: Vec<&str> = file.split('/').collect();
            let [cell, "ltx", epoch, rest @ ..] = parts.as_slice() else {
                continue;
            };
            let Some(epoch) = (epoch.strip_prefix('e')).and_then(|epoch| epoch.parse().ok()) else {
                continue;
            };
            match rest {
                [name @ ("db.sqlite" | "db.evicted" | "db.hibernated")] => {
                    let live = local.databases.entry(cell).or_default();
                    *live.entry(epoch).or_default() |= *name == "db.sqlite";
                }
                [".db.sqlite-litestream", "ltx", "0", name] => {
                    if let Ok((_, max)) = celld_ltx::ltx::parse_filename(name) {
                        local.l0.entry((cell, epoch)).or_default().push(max.0);
                    }
                }
                _ => {}
            }
        }
        local
    }

    /// **local-epoch-superseded** on `disk`, and how many of its cells the
    /// disk's node held at an earlier epoch than its newest one here.
    fn superseded(
        &self,
        disk: &Disk,
        records: &BTreeMap<String, Vec<Record>>,
        findings: &mut Vec<Finding>,
    ) -> usize {
        let mut judged = 0;
        for (cell, epochs) in &self.databases {
            let Some(&newest) = epochs.keys().max() else {
                continue;
            };
            let held_earlier = (records.get(*cell).into_iter().flatten())
                .any(|record| record.node == disk.node && record.epoch < newest);
            judged += usize::from(held_earlier);
            for (epoch, _) in epochs
                .iter()
                .filter(|(epoch, live)| **live && **epoch < newest)
            {
                findings.push((
                    "local-epoch-superseded",
                    format!(
                        "{} keeps {cell} e{epoch} live below e{newest} at {}",
                        disk.node, disk.at_ms
                    ),
                ));
            }
        }
        judged
    }

    /// **local-l0-covered** on `disk`, and how many owned epochs it judged.
    fn covered(
        &self,
        disk: &Disk,
        ledger: &L0Ledger,
        records: &BTreeMap<String, Vec<Record>>,
        leases: &BTreeMap<String, (String, u64, serde_json::Value)>,
        findings: &mut Vec<Finding>,
    ) -> usize {
        let mut judged = 0;
        let owned = (ledger.owners(records, leases, disk.at_ms).into_iter())
            .filter(|(_, node, ..)| *node == disk.node);
        for (cell, node, epoch, from_ms) in owned {
            let maxes = self.l0.get(&(cell, epoch)).map_or(&[][..], Vec::as_slice);
            let Some((folded, newest)) =
                (ledger.folded(cell, epoch, from_ms, disk.at_ms)).zip(maxes.iter().max())
            else {
                continue;
            };
            judged += 1;
            let kept = (maxes.iter())
                .filter(|max| **max <= folded && *max != newest)
                .count();
            if kept > 0 {
                findings.push((
                    "local-l0-covered",
                    format!(
                        "{node} keeps {kept} local L0 files of {cell} e{epoch} at or below \
                         {folded}, which its folds covered, at {}",
                        disk.at_ms
                    ),
                ));
            }
        }
        judged
    }
}
