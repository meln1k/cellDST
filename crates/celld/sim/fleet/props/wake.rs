//! **wake-delete-unretired** (watched): a delete of a wake entry
//! (`wake/entries/<minute>/<cell>/<id>`) applied while its cell's
//! retirement record (`wake/retired/<cell>.json`) did not retire `id`.
//! Both delete paths in `wake.rs` publish or read the record first, and the
//! record only rises by CAS, so each delete is judged against the version
//! current when it applied. An alarm whose entry goes early never wakes
//! its dormant cell.

use super::Finding;
use crate::sim::io::store::Mutation;
use bytes::Bytes;
use celld_logic::wake::{parse_entry_key, PublicationId, Retirement};
use std::collections::BTreeMap;

/// What the check found, and how many deletes it judged.
pub(in super::super) fn check(changes: &[(Mutation, Option<Bytes>)]) -> (Vec<Finding>, u64) {
    let mut findings = Vec::new();
    let mut judged = 0;
    let mut retired: BTreeMap<String, Retirement> = BTreeMap::new();
    for (change, body) in changes {
        let path = change.path.as_str();
        if let Some(cell) =
            (path.strip_prefix("wake/retired/")).and_then(|c| c.strip_suffix(".json"))
        {
            let record = (body.as_ref())
                .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok());
            let retirement = record.and_then(|record| {
                Some(Retirement {
                    id: PublicationId::parse(record["identity"].as_str()?)?,
                    at_ms: record["at_ms"].as_i64(),
                })
            });
            match retirement {
                Some(retirement) => retired.insert(cell.to_string(), retirement),
                None => retired.remove(cell),
            };
            continue;
        }
        if body.is_some() {
            continue;
        }
        let Some(entry) = parse_entry_key(path) else {
            continue;
        };
        if entry.id.epoch == 0 {
            continue;
        }
        judged += 1;
        let record = retired.get(&entry.cell);
        if !record.is_some_and(|record| record.retires(entry.id)) {
            findings.push((
                "wake-delete-unretired",
                format!(
                    "{} deleted {path} at {} while the retirement record was {record:?}",
                    change.domain, change.at_ms
                ),
            ));
        }
    }
    (findings, judged)
}

/// What [`uncollected`] found, and what it reached.
#[derive(Default)]
pub(in super::super) struct Collected {
    pub(in super::super) findings: Vec<Finding>,
    /// Deletes of an entry its cell's record had retired for at least two
    /// waker ticks: the collector's, not the eager path's.
    pub(in super::super) late_deletes: u64,
    /// Entries alive at the end that the check judged.
    pub(in super::super) judged: u64,
}

/// **wake-entry-uncollected** (watched): a wake entry alive at the end of
/// the run that its cell's retirement record had retired, and that was put,
/// at least `ceil(N / LIST_PAGE_KEYS) + 2` waker ticks before the end, with
/// N the most `wake/entries/` keys alive at once in the run: one lap of the
/// collector's pages, one more for an entry put behind its cursor, and a
/// tick of slack. The collector (`wake::Collector::pass`) is the backstop
/// for every entry the eager path misses, an epoch's orphans above all.
/// Excused while a hung request lasted into that window: a stalled node's
/// cleanup is behind by the stall.
pub(in super::super) fn uncollected(
    changes: &[(Mutation, Option<Bytes>)],
    tick_ms: i64,
    end_ms: i64,
    failed: &[crate::sim::io::store::Failed],
) -> Collected {
    use crate::sim::io::store::LIST_PAGE_KEYS;
    let mut collected = Collected::default();
    let mut retired: BTreeMap<String, Retirement> = BTreeMap::new();
    // Each live entry: when it was put, and since when its cell's record
    // has retired it.
    let mut alive: BTreeMap<String, (i64, Option<i64>)> = BTreeMap::new();
    let mut most = 0;
    for (change, body) in changes {
        let path = change.path.as_str();
        if let Some(cell) =
            (path.strip_prefix("wake/retired/")).and_then(|c| c.strip_suffix(".json"))
        {
            let record = (body.as_ref())
                .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok());
            let retirement = record.and_then(|record| {
                Some(Retirement {
                    id: PublicationId::parse(record["identity"].as_str()?)?,
                    at_ms: record["at_ms"].as_i64(),
                })
            });
            match retirement {
                Some(retirement) => retired.insert(cell.to_string(), retirement),
                None => retired.remove(cell),
            };
            for (key, (_, since)) in &mut alive {
                let Some(entry) = parse_entry_key(key).filter(|entry| entry.cell == cell) else {
                    continue;
                };
                if retired
                    .get(cell)
                    .is_some_and(|record| record.retires(entry.id))
                {
                    since.get_or_insert(change.at_ms);
                } else {
                    *since = None;
                }
            }
            continue;
        }
        let Some(entry) = parse_entry_key(path).filter(|entry| entry.id.epoch != 0) else {
            continue;
        };
        if body.is_some() {
            let since = (retired.get(&entry.cell))
                .is_some_and(|record| record.retires(entry.id))
                .then_some(change.at_ms);
            alive.insert(path.to_string(), (change.at_ms, since));
            most = most.max(alive.len());
        } else if let Some((_, since)) = alive.remove(path) {
            if since.is_some_and(|since| since + 2 * tick_ms <= change.at_ms) {
                collected.late_deletes += 1;
            }
        }
    }
    let laps = most.div_ceil(LIST_PAGE_KEYS) as i64 + 2;
    let cutoff = end_ms - laps * tick_ms;
    let hung = failed.iter().any(|failed| {
        failed.fate.starts_with("hang") && failed.at_ms >= cutoff && failed.sent_ms <= end_ms
    });
    for (key, (put_ms, since)) in &alive {
        let Some(since) = since.filter(|since| *since <= cutoff && *put_ms <= cutoff) else {
            continue;
        };
        collected.judged += 1;
        if hung {
            continue;
        }
        let cell = parse_entry_key(key)
            .map(|entry| entry.cell)
            .unwrap_or_default();
        collected.findings.push((
            "wake-entry-uncollected",
            format!(
                "{key}, put at {put_ms}, was retired by {cell}'s record from {since} and still \
                 there at {end_ms}, {laps} waker ticks after {cutoff}; at most {most} entries \
                 were alive at once",
            ),
        ));
    }
    collected
}
