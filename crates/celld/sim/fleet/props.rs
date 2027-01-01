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

mod disk;
mod l0;

pub(super) use disk::Judged as DisksJudged;

use super::core_view::{Adoption, CoreView};
use super::options::Extras;
use super::run::Disk;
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

/// What [`check`] found.
pub(super) struct Judged {
    pub(super) findings: Vec<Finding>,
    /// The index of each answer that left while the record did not name
    /// its node at its epoch.
    pub(super) unowned: BTreeSet<usize>,
    /// How many cases the checks of each machine's disk judged.
    pub(super) disks: disk::Judged,
}

/// Judge one run: every change the bucket applied, every runtime each
/// process started, every answer a client had, and each machine's disk at
/// the end. `bucket_proofs` says that every acknowledgement took a bucket
/// proof (`CELLD_DURABILITY=bucket`), and `extras` what the nodes ran
/// beyond the base.
pub(super) fn check(
    changes: &[(Mutation, Option<Bytes>)],
    cores: &[CoreView],
    answers: &[Answer],
    disks: &[Disk],
    bucket_proofs: bool,
    extras: Extras,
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
    // Each cell's LTX objects in the bucket now, for L0 GC's checks too.
    let mut ledger = l0::L0Ledger::default();

    for (change, body) in changes {
        if let Some((cell, rest)) = cell_key(&change.path) {
            if rest == "own.json" {
                let Some(body) = body else {
                    if change.domain == OUTSIDE {
                        losses.entry(cell.to_string()).or_default().push(Loss {
                            at_ms: change.at_ms,
                            written_ms: None,
                            beside_ltx: ledger.has_ltx(cell),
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
                // The repair of a lost record (`Effect::RepairOwner`): a
                // node writes a record while the loss is open. A live owner
                // restores the lost record as it was, its node at its
                // epoch, and only that owner may write it so; any other
                // repair names the newest epoch's owner or none. The only
                // claim that can land on a missing record is a first one,
                // at epoch 1 for its writer, so every other record then is
                // the repair. It must restore the lost record
                // or land above every epoch it could have given out; one
                // below gives a later claim an epoch that may have run,
                // which **one-writer** judges.
                let open_loss = (losses.get_mut(cell))
                    .and_then(|losses| losses.last_mut())
                    .filter(|loss| loss.written_ms.is_none());
                let restores = record.writer == record.node
                    && (history.last())
                        .is_some_and(|last| last.node == record.node && last.epoch == record.epoch);
                let first_claim = record.epoch == 1 && record.node == record.writer && !restores;
                if let Some(loss) = open_loss.filter(|_| !first_claim) {
                    loss.written_ms = Some(record.at_ms);
                    if let Some(last) = (history.last()).filter(|last| {
                        record.epoch < last.epoch || (record.epoch == last.epoch && !restores)
                    }) {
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
                if body.is_some() {
                    ledger.put(cell, rest, change.at_ms);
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
                if body.is_none() {
                    let newest = claims
                        .iter()
                        .filter(|((claimed, node, _), at_ms)| {
                            claimed == cell && *node == change.domain && **at_ms <= change.at_ms
                        })
                        .map(|((_, _, epoch), _)| *epoch)
                        .max();
                    // Epoch GC keeps the deleting node's epoch and the one
                    // before. In a run with L0 GC, an L0 object of such an
                    // epoch that the node claimed is L0 GC's to delete
                    // (`l0.rs`), and only a bad one of those is also a
                    // delete from a kept epoch.
                    let kept_epoch = newest.is_some_and(|n| epoch + 1 >= n);
                    let l0_gc_epoch = extras.compaction && own && kept_epoch;
                    let l0_findings =
                        ledger.delete(cell, rest, &change.domain, l0_gc_epoch, change.at_ms);
                    let bad = l0_findings.as_ref().is_none_or(|found| !found.is_empty());
                    findings.extend(l0_findings.into_iter().flatten());
                    if bad && (newest.is_none() || kept_epoch) {
                        findings.push((
                            "gc-kept-epoch",
                            format!(
                                "{} deleted {} at {} while its newest epoch was {newest:?}",
                                change.domain, change.path, change.at_ms
                            ),
                        ));
                    }
                } else if !own && !recovered() {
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
            // changed. Everything else stays as its owner left it. Any
            // node's GC fences, the restarted node's own included: its
            // predecessor's lease is a dead record like any other.
            let kept = leases.get(node).is_some_and(|(_, _, last)| *last == wire);
            let without_expiry = |record: &serde_json::Value| {
                let mut record = record.clone();
                if let Some(record) = record.as_object_mut() {
                    record.remove("expires_ms");
                }
                record
            };
            let tombstone = expires_ms == 0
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
            ledger.lease(node, &generation, change.at_ms);
            leases.insert(node.to_string(), (generation, expires_ms, wire));
        } else if change.path.starts_with(celld_logic::wake::ENTRY_PREFIX)
            && body.is_some()
            && celld_logic::wake::parse_entry_key(&change.path).is_none()
        {
            // The collector and the due scan skip a wake entry they cannot
            // classify, so no retirement ever deletes it.
            findings.push((
                "wake-entry-unclassified",
                format!(
                    "{} put {} at {}, which no collector pass can classify",
                    change.domain, change.path, change.at_ms
                ),
            ));
        }
    }

    for core in cores {
        let (process, node) = (&core.process, core.node.as_str());
        let mut started = BTreeSet::new();
        for runtime in core.started.lock().unwrap().iter() {
            let (cell, epoch) = (&runtime.cell, &runtime.epoch);
            // Every activation advances the epoch, so one process starts
            // one epoch of a cell once. A restart in place
            // (`Fact::StartRuntime::in_place`) is not an activation.
            if !started.insert((cell.clone(), *epoch)) && !runtime.in_place {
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
    let end_ms = changes.iter().map(|(c, _)| c.at_ms).max().unwrap_or(0);
    findings.extend(ledger.leftovers(&records, &leases, extras, end_ms));
    let (local, disks) = disk::check(&ledger, disks, &records, &leases, extras);
    findings.extend(local);
    Judged {
        findings,
        unowned,
        disks,
    }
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
