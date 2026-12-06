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

use super::node::{Adoption, Runtimes};
use crate::sim::io::store::{Mutation, OUTSIDE};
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

/// One loss of a cell's owner record to someone outside the fleet.
struct Loss {
    at_ms: i64,
    /// When a record was next written, by the repair or by a claim.
    written_ms: Option<i64>,
    /// Whether the bucket held LTX for the cell when the record went.
    beside_ltx: bool,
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

/// `ltx/e<epoch>/<level>/<min>-<max>.ltx`, with hex txids, as
/// `(epoch, level, min, max)`.
fn ltx_object(rest: &str) -> Option<(u64, u32, u64, u64)> {
    let epoch = ltx_epoch(rest)?;
    let mut parts = rest.split('/').skip(2);
    let (level, name) = (parts.next()?, parts.next()?);
    let (min, max) = name.strip_suffix(".ltx")?.split_once('-')?;
    let hex = |txid| u64::from_str_radix(txid, 16).ok();
    Some((epoch, level.parse().ok()?, hex(min)?, hex(max)?))
}

/// The txid spans that adjacent L1 objects cover together, from their
/// ranges.
fn l1_spans(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    ranges.sort_unstable();
    let mut spans: Vec<(u64, u64)> = Vec::new();
    for (min, max) in ranges {
        match spans.last_mut() {
            Some(span) if min <= span.1.saturating_add(1) => span.1 = span.1.max(max),
            _ => spans.push((min, max)),
        }
    }
    spans
}

/// Whether the L1 objects of `epoch` in `objects` (a cell's LTX keys)
/// together span `min..=max`.
fn l1_covers(objects: &BTreeSet<String>, epoch: u64, min: u64, max: u64) -> bool {
    let ranges = (objects.iter())
        .filter_map(|path| ltx_object(cell_key(path)?.1))
        .filter(|(e, level, ..)| *e == epoch && *level == 1)
        .map(|(_, _, lo, hi)| (lo, hi))
        .collect();
    (l1_spans(ranges).iter()).any(|(lo, hi)| *lo <= min && max <= *hi)
}

/// What [`check`] found.
pub(super) struct Judged {
    pub(super) findings: Vec<Finding>,
    /// The index of each answer that left while the record did not name
    /// its node at its epoch.
    pub(super) unowned: BTreeSet<usize>,
}

/// Judge one run: every change the bucket applied, every runtime each
/// process started, and every answer a client had. `bucket_proofs` says
/// that every acknowledgement took a bucket proof (`CELLD_DURABILITY=bucket`).
pub(super) fn check(
    changes: &[(Mutation, Option<Bytes>)],
    processes: &[(String, Runtimes)],
    answers: &[Answer],
    bucket_proofs: bool,
) -> Judged {
    let mut unowned = BTreeSet::new();
    let mut findings: Vec<Finding> = Vec::new();
    let mut records: BTreeMap<String, Vec<Record>> = BTreeMap::new();
    // Each (cell, node, epoch) a record ever named, with when it first did.
    let mut claims: BTreeMap<(String, String, u64), i64> = BTreeMap::new();
    // Each (leader, recoverer): a node that claimed the recovery of a
    // leader's log, which uploads the leader's tail under the leader's
    // epochs.
    let mut recoverers: BTreeSet<(String, String)> = BTreeSet::new();
    // Each node's lease as last written: generation, expiry, and the whole
    // record without its folded log.
    let mut leases: BTreeMap<String, (String, u64, serde_json::Value)> = BTreeMap::new();
    // Each time someone outside the fleet deleted a cell's record.
    let mut losses: BTreeMap<String, Vec<Loss>> = BTreeMap::new();
    // Each cell's LTX objects in the bucket now.
    let mut ltx: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for (change, body) in changes {
        if let Some((cell, rest)) = cell_key(&change.path) {
            if rest == "own.json" {
                let Some(body) = body else {
                    if change.domain == OUTSIDE {
                        losses.entry(cell.to_string()).or_default().push(Loss {
                            at_ms: change.at_ms,
                            written_ms: None,
                            beside_ltx: ltx.get(cell).is_some_and(|ltx| !ltx.is_empty()),
                        });
                        continue;
                    }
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
                // The repair of a lost record (`read_owner_for_claim`): a
                // node writes a record, naming the epoch's owner or none,
                // while the loss is open. The only claim that can land on a
                // missing record is a first one, at epoch 1 for its writer,
                // so every other record then is the repair. It must land
                // above every epoch the lost record could have given out;
                // one below gives a later claim an epoch that may have run,
                // which **one-writer** judges.
                let open_loss = (losses.get_mut(cell))
                    .and_then(|losses| losses.last_mut())
                    .filter(|loss| loss.written_ms.is_none());
                let first_claim = record.epoch == 1 && record.node == record.writer;
                if let Some(loss) = open_loss.filter(|_| !first_claim) {
                    loss.written_ms = Some(record.at_ms);
                    if let Some(last) = history.last().filter(|last| record.epoch <= last.epoch) {
                        findings.push((
                            "repair-below-record",
                            format!("{cell}: {record:?} repairs the loss of {last:?}"),
                        ));
                    }
                    history.push(record);
                    continue;
                }
                // A missing record beside LTX is a lost record, and no node
                // may claim the cell as a new one over it. Without LTX the
                // loss cannot be told from a cell never claimed
                // (docs/guarantees.md).
                if let Some(loss) = losses.get_mut(cell).and_then(|losses| losses.last_mut()) {
                    if loss.written_ms.is_none() && loss.beside_ltx {
                        findings.push((
                            "claim-over-lost-record",
                            format!("{cell}: {record:?} was written over a lost record"),
                        ));
                    }
                    loss.written_ms.get_or_insert(record.at_ms);
                }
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
                let objects = ltx.entry(cell.to_string()).or_default();
                if body.is_some() {
                    objects.insert(change.path.clone());
                } else {
                    objects.remove(&change.path);
                }
                // A claim writes the record before any LTX, and the epoch
                // in the key is the fence: a node only ever writes under an
                // epoch the record named it at.
                let own = claims
                    .get(&(cell.to_string(), change.domain.clone(), epoch))
                    .is_some_and(|at_ms| *at_ms <= change.at_ms);
                let recovered = || {
                    claims.keys().any(|(claimed, leader, at)| {
                        claimed == cell
                            && *at == epoch
                            && recoverers.contains(&(leader.clone(), change.domain.clone()))
                    })
                };
                // L0 GC (denoland/celld#303) deletes an L0 object that the
                // L1 objects of its epoch span, in any epoch; anything else
                // it deletes is a hole in a level.
                let l0_gc = (ltx_object(rest))
                    .filter(|(_, level, ..)| *level == 0)
                    .map(|(_, _, min, max)| l1_covers(objects, epoch, min, max));
                if body.is_none() && l0_gc != Some(true) {
                    // Epoch GC keeps the owner's epoch and the one before.
                    let newest = claims
                        .iter()
                        .filter(|((claimed, node, _), at_ms)| {
                            claimed == cell && *node == change.domain && **at_ms <= change.at_ms
                        })
                        .map(|((_, _, epoch), _)| *epoch)
                        .max();
                    if newest.is_none_or(|newest| epoch + 1 >= newest) {
                        findings.push((
                            if l0_gc.is_some() {
                                "l0-deleted-uncovered"
                            } else {
                                "gc-kept-epoch"
                            },
                            format!(
                                "{} deleted {} at {} while its newest epoch was {newest:?}",
                                change.domain, change.path, change.at_ms
                            ),
                        ));
                    }
                } else if body.is_some() && !own && !recovered() {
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
            let Ok(mut wire) = serde_json::from_slice::<serde_json::Value>(body) else {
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
            if wire["log"]["state"] == "recovering" {
                if let Some(claimant) = wire["log"]["claimant"].as_str() {
                    recoverers.insert((node.to_string(), claimant.to_string()));
                }
            }
            if let Some(record) = wire.as_object_mut() {
                record.remove("log");
            }
            // Another node writes a lease only to recover its folded log,
            // or, as dead-node GC, to fence an expired one before it
            // deletes it: a tombstone, `expires_ms: 0` and nothing else
            // changed. Everything else stays as its owner left it.
            let kept = leases.get(node).is_some_and(|(_, _, last)| *last == wire);
            let without_expiry = |record: &serde_json::Value| {
                let mut record = record.clone();
                if let Some(record) = record.as_object_mut() {
                    record.remove("expires_ms");
                }
                record
            };
            let tombstone = change.domain != node
                && expires_ms == 0
                && leases
                    .get(node)
                    .is_some_and(|(_, _, last)| without_expiry(last) == without_expiry(&wire));
            if change.domain != node && !kept && !tombstone {
                findings.push((
                    "lease-foreign-writer",
                    format!(
                        "{} changed more than the log of {} at {}",
                        change.domain, change.path, change.at_ms
                    ),
                ));
            }
            // **lease-tombstoned-live**: dead-node GC fences only a lease
            // that has run out.
            if let Some((_, last_expires_ms, _)) = leases.get(node).filter(|_| tombstone) {
                if change.at_ms < *last_expires_ms as i64 {
                    findings.push((
                        "lease-tombstoned-live",
                        format!(
                            "{} fenced {} at {}, while it ran to {last_expires_ms}",
                            change.domain, change.path, change.at_ms
                        ),
                    ));
                }
            }
            if let Some((last_generation, last_expires_ms, _)) = leases.get(node) {
                if *last_generation == generation && expires_ms < *last_expires_ms && !tombstone {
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
            leases.insert(node.to_string(), (generation, expires_ms, wire));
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
    for (index, answer) in answers.iter().enumerate() {
        let history = records.get(&answer.cell).map_or(&[][..], Vec::as_slice);
        let owned = history.iter().enumerate().any(|(index, record)| {
            record.node == answer.node
                && record.epoch == answer.epoch
                && record.at_ms <= answer.end_ms
                && history
                    .get(index + 1)
                    .is_none_or(|next| next.at_ms >= answer.start_ms)
        });
        // A bucket proof reads the record, so nothing is acknowledged on
        // one while the record is lost.
        let record_lost = (losses.get(&answer.cell).into_iter().flatten()).any(|loss| {
            loss.at_ms < answer.start_ms && loss.written_ms.is_none_or(|at| answer.end_ms < at)
        });
        if bucket_proofs && answer.write && record_lost {
            findings.push((
                "ack-record-lost",
                format!("{answer:?} was acknowledged while the record was lost"),
            ));
        }
        if !owned {
            unowned.insert(index);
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
    Judged { findings, unowned }
}

/// The handoffs one donor process completed, against the bucket.
///
/// - **handoff-unclaimed**: the donor took a successor for a released cell
///   when no owner record had ever named that successor at that epoch. The
///   donor then routes the cell to a node that does not own it.
/// - **handoff-epoch**: the successor's epoch is not above the released
///   one.
pub(super) fn handoffs(
    changes: &[(Mutation, Option<Bytes>)],
    process: &str,
    adoptions: &[Adoption],
) -> Vec<Finding> {
    let mut findings = Vec::new();
    for adoption in adoptions {
        if adoption.epoch <= adoption.released_epoch {
            findings.push((
                "handoff-epoch",
                format!("{process} took {adoption:?}, not above the released epoch"),
            ));
        }
        let key = format!("cells/{}/own.json", adoption.cell);
        let claimed = changes.iter().any(|(change, body)| {
            change.path == key
                && change.at_ms <= adoption.at_ms
                && body
                    .as_ref()
                    .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                    .is_some_and(|record| {
                        record["node"] == adoption.successor.as_str()
                            && record["epoch"] == adoption.epoch
                    })
        });
        if !claimed {
            findings.push((
                "handoff-unclaimed",
                format!("{process} took {adoption:?}, which no owner record ever named"),
            ));
        }
    }
    findings
}

/// **drain-token-overlap**: a node claimed the fleet's drain token
/// (`drain/token.json`) while another node's claim was live, so two donors
/// drained at once. The token is advisory, and a donor whose clock runs
/// ahead reads a live claim as expired.
pub(super) fn drain_token(changes: &[(Mutation, Option<Bytes>)]) -> Vec<Finding> {
    let mut findings = Vec::new();
    let mut held: Option<(String, i64)> = None;
    for (change, body) in changes {
        if change.path != crate::drain_token::TOKEN_KEY {
            continue;
        }
        let token = body
            .as_ref()
            .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
            .unwrap_or_default();
        let node = token["node"].as_str().unwrap_or_default().to_string();
        let expires_ms = token["expires_ms"].as_i64().unwrap_or_default();
        if let Some((holder, until)) = &held {
            if *holder != node && change.at_ms < *until && expires_ms > change.at_ms {
                findings.push((
                    "drain-token-overlap",
                    format!(
                        "{node} claimed the drain token at {} while {holder} held it until {until}",
                        change.at_ms
                    ),
                ));
            }
        }
        held = Some((node, expires_ms));
    }
    findings
}

/// How long after an L1 object lands its covered L0 objects may stay: one
/// maintenance tick (`LOG_MAINTENANCE_TICK_MS`, 30 s), with time for the
/// pass itself.
const L0_GC_WITHIN_MS: i64 = 45_000;

/// **l0-covered**: at the end of a run, the epoch a cell's owner record
/// names still lists an L0 object that an L1 object of that epoch covers,
/// and that L1 landed long enough ago for L0 GC to have run
/// (denoland/celld#303). Judged only from the bucket as the run left it.
pub(super) fn l0_covered(changes: &[(Mutation, Option<Bytes>)]) -> Vec<Finding> {
    let end_ms = changes.iter().map(|(c, _)| c.at_ms).max().unwrap_or(0);
    // Each cell's objects as the run left them, with when each landed, and
    // the epoch its last record names a node at.
    let mut objects: BTreeMap<&str, BTreeMap<(u64, u32, u64, u64), i64>> = BTreeMap::new();
    let mut owned: BTreeMap<&str, Option<u64>> = BTreeMap::new();
    for (change, body) in changes {
        let Some((cell, rest)) = cell_key(&change.path) else {
            continue;
        };
        if rest == "own.json" {
            let record = body
                .as_ref()
                .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok());
            let named = record.filter(|r| r["node"].as_str().is_some_and(|n| !n.is_empty()));
            owned.insert(cell, named.and_then(|r| r["epoch"].as_u64()));
        } else if let Some(key) = ltx_object(rest) {
            let cell = objects.entry(cell).or_default();
            match body {
                Some(_) => cell.insert(key, change.at_ms),
                None => cell.remove(&key),
            };
        }
    }
    let mut findings = Vec::new();
    for (cell, objects) in &objects {
        let Some(Some(epoch)) = owned.get(cell) else {
            continue;
        };
        let settled = l1_spans(
            (objects.iter())
                .filter(|((e, level, ..), at_ms)| {
                    e == epoch && *level == 1 && **at_ms + L0_GC_WITHIN_MS <= end_ms
                })
                .map(|((_, _, min, max), _)| (*min, *max))
                .collect(),
        );
        let covered: Vec<_> = (objects.keys())
            .filter(|(e, level, min, max)| {
                e == epoch && *level == 0 && settled.iter().any(|(lo, hi)| lo <= min && max <= hi)
            })
            .collect();
        if let (Some(first), Some(last)) = (covered.first(), covered.last()) {
            findings.push((
                "l0-covered",
                format!(
                    "{cell} e{epoch} keeps {} L0 objects ({}..={}) that an L1 covers at {end_ms}",
                    covered.len(),
                    first.2,
                    last.3
                ),
            ));
        }
    }
    findings
}
