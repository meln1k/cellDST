// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Properties of a fleet run that the bucket's own history decides.
//!
//! The shell keeps several rules that no client can see break until much
//! later, if ever: the owner record only moves forward, a node writes LTX
//! only under an epoch it claimed, a runtime starts only for a claimed
//! epoch, and an answer leaves a node only while the record names it. Each
//! is a statement about the order of changes in the bucket, so each is
//! judged here from every change the simulated store applied, with the
//! bytes it left, against what the processes and the clients did.
//!
//! A property with a planted bug that it catches is enforced
//! ([`ENFORCED`]). The others are watched: a hit prints and fails nothing,
//! until a sweep has shown what the hits are.

use super::storage::Runtimes;
use crate::conformance_sim_store::Mutation;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};

/// The kinds that fail a run. Every other kind is watched.
pub(super) const ENFORCED: [&str; 2] = ["epoch-reuse", "ack-unowned"];

/// One answer that passed a node's output gate.
#[derive(Clone, Debug)]
pub(super) struct Answer {
    pub(super) cell: String,
    pub(super) node: String,
    /// The epoch of the runtime that ran the handler.
    pub(super) epoch: u64,
    pub(super) write: bool,
    /// When the client sent the request and when it had the answer, on the
    /// simulation's wall clock, which also stamps the bucket's changes.
    pub(super) start_ms: i64,
    pub(super) end_ms: i64,
}

/// One version of a cell's owner record.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Record {
    at_ms: i64,
    writer: String,
    /// The owner, or the empty string for a released record.
    node: String,
    epoch: u64,
}

/// A finding: its kind, then what happened.
pub(super) type Finding = (&'static str, String);

/// `cells/<cell>/<rest>` as `(cell, rest)`.
fn cell_key(path: &str) -> Option<(&str, &str)> {
    path.strip_prefix("cells/")?.split_once('/')
}

/// `ltx/e<epoch>/…` as the epoch.
fn ltx_epoch(rest: &str) -> Option<u64> {
    let epoch = rest.strip_prefix("ltx/e")?.split('/').next()?;
    epoch.parse().ok()
}

/// Judge one run: every change the bucket applied, every runtime each
/// process started, and every answer a client had.
pub(super) fn check(
    changes: &[(Mutation, Option<Bytes>)],
    processes: &[(String, Runtimes)],
    answers: &[Answer],
) -> Vec<Finding> {
    let mut findings: Vec<Finding> = Vec::new();
    let mut records: BTreeMap<String, Vec<Record>> = BTreeMap::new();
    // Each (cell, node, epoch) a record ever named, with when it first did.
    let mut claims: BTreeMap<(String, String, u64), i64> = BTreeMap::new();
    let mut leases: BTreeMap<String, (String, u64)> = BTreeMap::new();

    for (change, body) in changes {
        if let Some((cell, rest)) = cell_key(&change.path) {
            if rest == "own.json" {
                let Some(body) = body else {
                    findings.push((
                        "owner-record-deleted",
                        format!(
                            "{} deleted {} at {}",
                            change.domain, change.path, change.at_ms
                        ),
                    ));
                    continue;
                };
                let Ok(wire) = serde_json::from_slice::<serde_json::Value>(body) else {
                    findings.push((
                        "owner-record-unreadable",
                        format!("{} wrote an unreadable {}", change.domain, change.path),
                    ));
                    continue;
                };
                let record = Record {
                    at_ms: change.at_ms,
                    writer: change.domain.clone(),
                    node: wire["node"].as_str().unwrap_or_default().to_string(),
                    epoch: wire["epoch"].as_u64().unwrap_or_default(),
                };
                let history = records.entry(cell.to_string()).or_default();
                if let Some(last) = history.last() {
                    if record.epoch < last.epoch {
                        findings.push((
                            "epoch-regress",
                            format!("{cell}: {record:?} follows {last:?}"),
                        ));
                    }
                    // Within one epoch the record may only be released by
                    // the node it names. Anything else gives the epoch a
                    // second owner.
                    let released = record.node.is_empty() && record.writer == last.node;
                    if record.epoch == last.epoch && !released {
                        findings.push((
                            "epoch-reuse",
                            format!("{cell}: {record:?} follows {last:?} in one epoch"),
                        ));
                    }
                }
                if !record.node.is_empty() {
                    if record.node != record.writer {
                        findings.push((
                            "claim-for-another",
                            format!("{cell}: {} wrote {record:?}", change.domain),
                        ));
                    }
                    claims
                        .entry((cell.to_string(), record.node.clone(), record.epoch))
                        .or_insert(record.at_ms);
                }
                history.push(record);
            } else if let Some(epoch) = ltx_epoch(rest) {
                // A claim writes the record before any LTX, and the epoch
                // in the key is the fence: a node only ever writes under an
                // epoch the record named it at.
                let claimed = claims
                    .get(&(cell.to_string(), change.domain.clone(), epoch))
                    .is_some_and(|at_ms| *at_ms <= change.at_ms);
                if !claimed {
                    findings.push((
                        "ltx-without-claim",
                        format!(
                            "{} {} {} at {} without a record naming it at epoch {epoch}",
                            change.domain, change.op, change.path, change.at_ms
                        ),
                    ));
                }
            }
        } else if let Some(node) = change
            .path
            .strip_prefix("nodes/")
            .and_then(|name| name.strip_suffix(".json"))
        {
            let Some(body) = body else {
                continue;
            };
            if change.domain != node {
                findings.push((
                    "lease-foreign-writer",
                    format!(
                        "{} wrote {} at {}",
                        change.domain, change.path, change.at_ms
                    ),
                ));
            }
            let Ok(wire) = serde_json::from_slice::<serde_json::Value>(body) else {
                findings.push((
                    "lease-unreadable",
                    format!("{} wrote an unreadable {}", change.domain, change.path),
                ));
                continue;
            };
            let generation = wire["ownership_index_generation"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let expires_ms = wire["expires_ms"].as_u64().unwrap_or_default();
            if let Some((last_generation, last_expires_ms)) = leases.get(node) {
                if *last_generation == generation && expires_ms < *last_expires_ms {
                    findings.push((
                        "lease-expiry-regress",
                        format!(
                            "{node}: generation {generation} renewed from {last_expires_ms} \
                             back to {expires_ms} at {}",
                            change.at_ms
                        ),
                    ));
                }
            }
            leases.insert(node.to_string(), (generation, expires_ms));
        }
    }

    for (process, runtimes) in processes {
        let node = process.split('#').next().unwrap_or(process);
        let mut started = BTreeSet::new();
        for runtime in runtimes.lock().unwrap().iter() {
            let (cell, epoch) = (&runtime.cell, &runtime.epoch);
            // Every activation advances the epoch, so one process starts
            // one epoch of a cell once. An eviction taken back is not an
            // activation: it resumes the epoch the process still holds.
            if !started.insert((cell.clone(), *epoch)) && !runtime.resumed {
                findings.push((
                    "runtime-restarted",
                    format!("{process} started {cell} at epoch {epoch} twice"),
                ));
            }
            if !claims.contains_key(&(cell.clone(), node.to_string(), *epoch)) {
                findings.push((
                    "runtime-without-claim",
                    format!("{process} started {cell} at epoch {epoch}, which no record gave it"),
                ));
            }
        }
    }

    // The acknowledgement rule: an answer that reveals a write leaves only
    // while the record names the node at the epoch that ran the handler. A
    // clean read takes no such proof; an unowned one is the stale read of
    // docs/testing.md, watched here.
    for answer in answers {
        let history = records.get(&answer.cell).map_or(&[][..], Vec::as_slice);
        let owned = history.iter().enumerate().any(|(index, record)| {
            record.node == answer.node
                && record.epoch == answer.epoch
                && record.at_ms <= answer.end_ms
                && history
                    .get(index + 1)
                    .is_none_or(|next| next.at_ms >= answer.start_ms)
        });
        if !owned {
            let kind = if answer.write {
                "ack-unowned"
            } else {
                "read-unowned"
            };
            findings.push((
                kind,
                format!(
                    "{answer:?} left while the record never named {} at epoch {}",
                    answer.node, answer.epoch
                ),
            ));
        }
    }
    findings
}
