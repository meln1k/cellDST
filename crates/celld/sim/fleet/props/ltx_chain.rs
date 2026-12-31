//! Every LTX chain in the bucket is one lineage (watched). celld writes its
//! LTX objects without checksums (`HEADER_FLAG_NO_CHECKSUM`, both checksums
//! 0), so the objects are linked by their decoded pages and txid ranges,
//! never by checksum or raw bytes (WAL salts and timestamps vary).
//!
//! - **ltx-fork**: an object was put at a level and range whose earlier
//!   object there held other pages or another `commit`.
//! - **ltx-l1-mismatch**: an L1 object `[a, b]` holds other pages, or
//!   another `commit`, than the merge of the L0 objects the history put
//!   over `[a..b]`, later pages over earlier.
//! - **ltx-delete-gap**: a delete in a cell's newest epoch with an opener
//!   (TXID 1) left its live objects without a contiguous cover of
//!   `[1, tip]`.
//! - **ltx-hole**: at the end, an epoch's live objects leave a gap above
//!   the lowest of them, and the node that owned the epoch declared no
//!   loss of its log. An epoch below the cell's retired mark
//!   (`ltx/retired.json`) is garbage no restore reads: epoch GC records the
//!   mark before it deletes, and a pass a store fault cuts short leaves the
//!   rest for a later one.

use super::Finding;
use crate::sim::io::store::Mutation;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// One object's content: its pages by number, and its `commit`.
#[derive(Clone, PartialEq, Eq)]
struct Content {
    pages: Arc<BTreeMap<u32, Vec<u8>>>,
    commit: u32,
}

fn decode(body: &[u8]) -> Option<Content> {
    let file = celld_ltx::ltx::decode_file(body).ok()?;
    let pages = celld_ltx::ltx::decode_file_pages(body).ok()?;
    Some(Content {
        pages: Arc::new(pages.into_iter().collect()),
        commit: file.header.commit,
    })
}

/// `cells/<cell>/ltx/e<epoch>/<level>/<min>-<max>.ltx` as its parts.
fn parse(path: &str) -> Option<(String, u64, String, u64, u64)> {
    let (cell, rest) = path.strip_prefix("cells/")?.split_once('/')?;
    let rest = rest.strip_prefix("ltx/e")?;
    let mut parts = rest.split('/');
    let epoch = parts.next()?.parse().ok()?;
    let level = parts.next()?.to_string();
    let (min, max) = parts.next()?.strip_suffix(".ltx")?.split_once('-')?;
    let min = u64::from_str_radix(min, 16).ok()?;
    let max = u64::from_str_radix(max, 16).ok()?;
    Some((cell.to_string(), epoch, level, min, max))
}

/// A chain of L0 objects from `history` that covers exactly `[from, to]`,
/// oldest first.
fn chain(
    history: &BTreeMap<(u64, u64), Content>,
    from: u64,
    to: u64,
    depth: usize,
) -> Option<Vec<&Content>> {
    if depth > 256 {
        return None;
    }
    // The longest step first: a recovery's merged object over many small ones.
    let mut steps: Vec<_> = (history.range((from, from)..=(from, to)))
        .map(|((_, max), content)| (*max, content))
        .collect();
    steps.reverse();
    for (max, content) in steps {
        if max == to {
            return Some(vec![content]);
        }
        if let Some(mut rest) = chain(history, max + 1, to, depth + 1) {
            rest.insert(0, content);
            return Some(rest);
        }
    }
    None
}

/// Whether the ranges `live` cover `[from, to]` without a gap.
fn covers(live: &BTreeSet<(u64, u64)>, from: u64, to: u64) -> bool {
    let mut reached = from.saturating_sub(1);
    for (min, max) in live {
        if *min > reached + 1 {
            break;
        }
        reached = reached.max(*max);
    }
    reached >= to
}

/// What the check found, and how many L1 objects it judged.
pub(in super::super) fn check(changes: &[(Mutation, Option<Bytes>)]) -> (Vec<Finding>, u64) {
    let mut findings = Vec::new();
    let mut l1_judged = 0;
    // Each (cell, epoch)'s every L0 object ever put, by range.
    let mut l0: BTreeMap<(String, u64), BTreeMap<(u64, u64), Content>> = BTreeMap::new();
    // Each object's content as last put, by key.
    let mut put: BTreeMap<String, Content> = BTreeMap::new();
    // Each (cell, epoch)'s live ranges, of every level.
    let mut live: BTreeMap<(String, u64), BTreeMap<String, (u64, u64)>> = BTreeMap::new();
    // Who owned each (cell, epoch), and every node that declared a loss.
    let mut owners: BTreeMap<(String, u64), String> = BTreeMap::new();
    let mut declared: BTreeSet<String> = BTreeSet::new();
    // Each cell's highest retired mark: the epochs below it are retired.
    let mut retired: BTreeMap<String, u64> = BTreeMap::new();
    for (change, body) in changes {
        let path = change.path.as_str();
        if let Some(cell) =
            (path.strip_prefix("cells/")).and_then(|p| p.strip_suffix("/ltx/retired.json"))
        {
            let mark = (body.as_ref())
                .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                .and_then(|mark| mark["retired_below"].as_u64());
            if let Some(mark) = mark {
                let held = retired.entry(cell.to_string()).or_default();
                *held = (*held).max(mark);
            }
            continue;
        }
        if path.ends_with(".loss.json") {
            if let Some(leader) = (path.strip_prefix("log/")).and_then(|p| p.split('/').next()) {
                declared.insert(leader.to_string());
            }
            continue;
        }
        if let Some(cell) = (path.strip_prefix("cells/")).and_then(|p| p.strip_suffix("/own.json"))
        {
            let record = (body.as_ref())
                .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                .unwrap_or_default();
            if let (Some(node), Some(epoch)) = (record["node"].as_str(), record["epoch"].as_u64()) {
                owners.insert((cell.to_string(), epoch), node.to_string());
            }
            continue;
        }
        let Some((cell, epoch, level, min, max)) = parse(path) else {
            continue;
        };
        let at = (cell.clone(), epoch);
        let Some(body) = body else {
            live.entry(at.clone()).or_default().remove(path);
            // The newest epoch with an opener must still cover [1, tip].
            let newest = (live.iter())
                .filter(|((of, _), objects)| *of == cell && objects.values().any(|(m, _)| *m == 1))
                .map(|((_, epoch), _)| *epoch)
                .max();
            if newest == Some(epoch) {
                let ranges: BTreeSet<(u64, u64)> = live[&at].values().copied().collect();
                let tip = ranges.iter().map(|(_, max)| *max).max().unwrap_or(0);
                if !covers(&ranges, 1, tip) {
                    findings.push((
                        "ltx-delete-gap",
                        format!(
                            "{} deleted {path} at {}, and {cell} e{epoch} no longer covers \
                             [1, {tip}]: {ranges:?}",
                            change.domain, change.at_ms
                        ),
                    ));
                }
            }
            continue;
        };
        live.entry(at.clone())
            .or_default()
            .insert(path.to_string(), (min, max));
        let Some(content) = decode(body) else {
            continue;
        };
        if let Some(earlier) = put.get(path).filter(|earlier| **earlier != content) {
            findings.push((
                "ltx-fork",
                format!(
                    "{} put {path} at {} with other pages than its earlier object (commit {} \
                     against {})",
                    change.domain, change.at_ms, content.commit, earlier.commit
                ),
            ));
        }
        put.insert(path.to_string(), content.clone());
        if level == "0000" {
            l0.entry(at).or_default().insert((min, max), content);
            continue;
        }
        if level != "0001" {
            continue;
        }
        let Some(inputs) = l0.get(&at).and_then(|history| chain(history, min, max, 0)) else {
            continue;
        };
        l1_judged += 1;
        let mut merged: BTreeMap<u32, &Vec<u8>> = BTreeMap::new();
        for input in &inputs {
            merged.extend(input.pages.iter().map(|(pgno, data)| (*pgno, data)));
        }
        merged.retain(|pgno, _| *pgno <= content.commit);
        let last_commit = inputs.last().map_or(0, |input| input.commit);
        let same = last_commit == content.commit
            && merged.len() == content.pages.len()
            && (merged.iter()).all(|(pgno, data)| content.pages.get(pgno) == Some(*data));
        if !same {
            findings.push((
                "ltx-l1-mismatch",
                format!(
                    "{} put {path} at {} with {} pages and commit {}, but its {} L0 inputs merge \
                     to {} pages and commit {last_commit}",
                    change.domain,
                    change.at_ms,
                    content.pages.len(),
                    content.commit,
                    inputs.len(),
                    merged.len()
                ),
            ));
        }
    }
    for ((cell, epoch), objects) in &live {
        let ranges: BTreeSet<(u64, u64)> = objects.values().copied().collect();
        let (Some((lowest, _)), Some(tip)) =
            (ranges.first(), ranges.iter().map(|(_, max)| *max).max())
        else {
            continue;
        };
        let owner = owners.get(&(cell.clone(), *epoch));
        let garbage = retired.get(cell).is_some_and(|mark| epoch < mark);
        if !covers(&ranges, *lowest, tip)
            && !garbage
            && !owner.is_some_and(|owner| declared.contains(owner))
        {
            findings.push((
                "ltx-hole",
                format!("{cell} e{epoch} (owned by {owner:?}) ends with a gap: {ranges:?}"),
            ));
        }
    }
    (findings, l1_judged)
}
