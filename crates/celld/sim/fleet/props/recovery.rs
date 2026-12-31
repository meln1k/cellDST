//! Who may finish a dead node's log, judged by the bucket's apply order.
//! Watched.
//!
//! A recoverer R holds the recovery of S's log from the version of
//! `nodes/<S>.json` that names it the claimant (`log.state: recovering`)
//! to the next version that names another claimant or seals the log.
//!
//! - **recovery-after-takeover**: R sealed S's log, or created a loss
//!   record of S's log (`log/<S>/….loss.json`), while the lease did not
//!   name R the claimant. Any loss record of a session licenses discarding
//!   rows past a hole (`node_log.rs`'s `discard_past_hole`), so a stale
//!   recoverer's declaration can outlive the tail its successor recovers.
//! - **recovery-upload-after-takeover**: R put LTX into an epoch S owned
//!   after its tenure over S ended. Uploads are idempotent per txid, so
//!   this is information for `ltx-chain-links`, not a loss.
//!
//! Only writers other than S are judged: a node folds its own
//! predecessor's log under its own name.

use super::Finding;
use crate::sim::io::store::Mutation;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};

/// What the recovery check found, and how often a claim moved between
/// recoverers.
#[derive(Default)]
pub(in super::super) struct Recoveries {
    pub(in super::super) findings: Vec<Finding>,
    /// Claims of a log taken over from another claimant.
    pub(in super::super) taken_over: u64,
    /// LTX puts into an epoch another node owned.
    pub(in super::super) foreign_puts: u64,
}

pub(in super::super) fn check(changes: &[(Mutation, Option<Bytes>)]) -> Recoveries {
    let mut judged = Recoveries::default();
    // Each leader's current claimant, if its log is being recovered.
    let mut claimant: BTreeMap<String, Option<String>> = BTreeMap::new();
    // Each (leader, recoverer) whose tenure ended.
    let mut ended: BTreeSet<(String, String)> = BTreeSet::new();
    // Each (cell, epoch) and the node a record named at it.
    let mut owners: BTreeMap<(String, u64), String> = BTreeMap::new();
    for (change, body) in changes {
        let path = change.path.as_str();
        if let Some(leader) = (path.strip_prefix("nodes/")).and_then(|n| n.strip_suffix(".json")) {
            let wire = (body.as_ref())
                .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                .unwrap_or_default();
            let state = wire["log"]["state"].as_str().unwrap_or_default();
            let now = (state == "recovering")
                .then(|| wire["log"]["claimant"].as_str().map(str::to_string))
                .flatten();
            let before = claimant.get(leader).cloned().flatten();
            // Only a seal that ends a recovery: a tombstone of a sealed
            // record, or a sweep's seal of a log nobody recovers, is not
            // a recoverer's.
            let sealing = state == "sealed" && before.is_some();
            if sealing && change.domain != leader && before.as_deref() != Some(&change.domain) {
                judged.findings.push((
                    "recovery-after-takeover",
                    format!(
                        "{} sealed {path} at {} while the claimant was {before:?}",
                        change.domain, change.at_ms
                    ),
                ));
            }
            if let Some(before) = before.filter(|before| now.as_ref() != Some(before)) {
                if now.is_some() {
                    judged.taken_over += 1;
                }
                ended.insert((leader.to_string(), before));
            }
            if let Some(now) = &now {
                ended.remove(&(leader.to_string(), now.clone()));
            }
            claimant.insert(leader.to_string(), now);
        } else if let Some(rest) = path.strip_prefix("log/") {
            let Some((leader, file)) = rest.split_once('/') else {
                continue;
            };
            let current = claimant.get(leader).cloned().flatten();
            if file.ends_with(".loss.json")
                && body.is_some()
                && change.domain != leader
                && current.as_deref() != Some(&change.domain)
            {
                judged.findings.push((
                    "recovery-after-takeover",
                    format!(
                        "{} declared {path} at {} while the claimant was {current:?}",
                        change.domain, change.at_ms
                    ),
                ));
            }
        } else if let Some((cell, rest)) =
            path.strip_prefix("cells/").and_then(|p| p.split_once('/'))
        {
            if rest == "own.json" {
                let record = (body.as_ref())
                    .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                    .unwrap_or_default();
                if let (Some(node), Some(epoch)) =
                    (record["node"].as_str(), record["epoch"].as_u64())
                {
                    owners.insert((cell.to_string(), epoch), node.to_string());
                }
                continue;
            }
            let Some(epoch) = (rest.strip_prefix("ltx/e"))
                .and_then(|rest| rest.split('/').next())
                .and_then(|epoch| epoch.parse::<u64>().ok())
            else {
                continue;
            };
            let Some(owner) = owners.get(&(cell.to_string(), epoch)) else {
                continue;
            };
            if body.is_none() || *owner == change.domain {
                continue;
            }
            judged.foreign_puts += 1;
            if ended.contains(&(owner.clone(), change.domain.clone())) {
                judged.findings.push((
                    "recovery-upload-after-takeover",
                    format!(
                        "{} put {path} at {} after its recovery of {owner}'s log ended",
                        change.domain, change.at_ms
                    ),
                ));
            }
        }
    }
    judged
}
