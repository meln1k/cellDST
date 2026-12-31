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
