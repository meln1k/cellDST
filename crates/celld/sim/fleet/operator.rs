//! The operator who loses an owner record (the `lost-record` extra), as
//! someone outside the fleet would.

use super::CELLS;
use crate::sim::io::store::SimStore;

/// How long an owner record must have stood before the lost-record extra
/// deletes it.
const LOST_RECORD_MIN_AGE_MS: i64 = 10_000;

pub(super) fn record_key(cell: &str) -> String {
    format!("cells/{cell}/own.json")
}

/// The lost-record extra's loss, at the world's wall time `wall_ms`:
/// delete one owner record, chosen by `pick` from those that qualify, as
/// someone outside the fleet would. Returns what to note, or `None` when
/// no record qualifies yet.
///
/// Only a record beside LTX: celld tells a lost record from a cell never
/// claimed by the LTX under the cell's prefix, and a loss before any LTX
/// starts the cell empty, as documented. And only a record unchanged for
/// `LOST_RECORD_MIN_AGE_MS`: a lifecycle rule or a cleanup deletes old
/// objects, not one a claim wrote a moment ago while a competing claim is
/// still in flight.
pub(super) fn lose_record(
    store: &SimStore,
    wall_ms: i64,
    pick: impl FnOnce(usize) -> usize,
) -> Option<String> {
    let mutations = store.mutations();
    let candidates: Vec<&'static str> = CELLS
        .into_iter()
        .filter(|cell| {
            let key = record_key(cell);
            let written_ms = mutations
                .iter()
                .rev()
                .find(|mutation| mutation.path == key)
                .map(|mutation| mutation.at_ms);
            store.object(&key).is_some()
                && written_ms.is_some_and(|at| wall_ms - at >= LOST_RECORD_MIN_AGE_MS)
                && !store.keys(&format!("cells/{cell}/ltx/")).is_empty()
        })
        .collect();
    if candidates.is_empty() {
        return None;
    }
    let key = record_key(candidates[pick(candidates.len())]);
    let record = store.object(&key).expect("a candidate has a record");
    store.outside_delete(&key, wall_ms);
    Some(format!(
        "operator: {key} is lost; it was {}",
        String::from_utf8_lossy(&record)
    ))
}
