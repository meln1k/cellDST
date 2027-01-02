//! The node leases (`nodes/<n>.json`) against the bucket's history, the
//! run's fault timeline and what each core was told of its writes. All
//! watched.
//!
//! - **lease-deleted-live**, **lease-log-erased**: a delete of a lease
//!   removed a version other than a tombstone (`expires_ms: 0`) its own
//!   deleter wrote last; *log-erased* when that version carried a log.
//!   object_store has no conditional delete, so only the history can say
//!   what a delete removed (`dead_node_gc.rs`'s `retire_dead_node`).
//! - **renewal-late**: an owner renewal landed when the node's own wall
//!   clock had already reached the previous version's `expires_ms − ttl/3`,
//!   though the node was neither paused, partitioned nor stopping, its
//!   clock did not step forward, and no request it made to its lease met
//!   a bucket fault, since that version landed. Every vouching argument
//!   assumes the margin (`celld_logic`'s `node_authoritative`).
//! - **lease-expiry-regress**: an owner renewal lowered `expires_ms` by Δ
//!   while its writer's clock stepped back by no more than Δ in all since
//!   the version two back landed. A renewal is sampled after the version it
//!   replaces landed, so `expires_ms` net of the writer's offset strictly
//!   rises; a step between a sample and its landing is the only slack.
//! - **cas-misreported**: the shell told the core a lease write applied
//!   (`Applied { etag }`) that no mutation of its etag shows, or that one
//!   was rejected or did not commit while a write of its own to its lease
//!   applied between issue and completion. `Ambiguous` is always allowed.
//!
//! Owner renewals are the versions the lease's own node wrote that change
//! a non-zero `expires_ms` within one generation: a recovery claimant's
//! stamp keeps the expiry, and dead-node GC writes 0.

use super::super::core_view::CoreView;
use super::super::timeline::Timeline;
use super::Finding;
use crate::core_audit::LeaseCasOutcome;
use crate::sim::io::store::{Failed, Mutation};
use bytes::Bytes;
use std::collections::BTreeMap;

/// One landed version of a lease.
struct Version {
    at_ms: i64,
    writer: String,
    generation: String,
    expires_ms: i64,
    log: bool,
}

/// What the lease checks found, and how often they judged.
#[derive(Default)]
pub(in super::super) struct Leases {
    pub(in super::super) findings: Vec<Finding>,
    /// Deletes of a lease.
    pub(in super::super) deletes: u64,
    /// Owner renewals judged with no excuse.
    pub(in super::super) renewals_judged: u64,
    /// Owner renewals after a backward step of their writer.
    pub(in super::super) after_back_step: u64,
    /// Lease writes reported ambiguous that applied.
    pub(in super::super) ambiguous_applied: u64,
}

/// Judge every lease in `changes`.
pub(in super::super) fn check(
    changes: &[(Mutation, Option<Bytes>)],
    cores: &[CoreView],
    timeline: &Timeline,
    failed: &[Failed],
    ttl_ms: &dyn Fn(&str) -> u64,
) -> Leases {
    let mut judged = Leases::default();
    let mut versions: BTreeMap<String, Vec<Version>> = BTreeMap::new();
    for (change, body) in changes {
        let Some(node) = (change.path.strip_prefix("nodes/")).and_then(|n| n.strip_suffix(".json"))
        else {
            continue;
        };
        let history = versions.entry(node.to_string()).or_default();
        // A delete of a missing key records nothing, so the last version
        // is the one a delete removed.
        let Some(body) = body else {
            judged.deletes += 1;
            if let Some(last) = history.last() {
                if last.expires_ms != 0 || last.writer != change.domain {
                    let kind = if last.log {
                        "lease-log-erased"
                    } else {
                        "lease-deleted-live"
                    };
                    judged.findings.push((
                        kind,
                        format!(
                            "{} deleted {} at {}, whose last version {} wrote at {} with \
                             expires_ms {}",
                            change.domain,
                            change.path,
                            change.at_ms,
                            last.writer,
                            last.at_ms,
                            last.expires_ms
                        ),
                    ));
                }
            }
            continue;
        };
        let Ok(wire) = serde_json::from_slice::<serde_json::Value>(body) else {
            continue;
        };
        history.push(Version {
            at_ms: change.at_ms,
            writer: change.domain.clone(),
            generation: (wire["ownership_index_generation"].as_str())
                .unwrap_or_default()
                .to_string(),
            expires_ms: wire["expires_ms"].as_i64().unwrap_or_default(),
            log: wire.get("log").is_some_and(|log| !log.is_null()),
        });
    }
    // The checks over each lease's owner renewals, in landing order.
    for (node, history) in &versions {
        let mut owner: Vec<&Version> = Vec::new();
        for (index, version) in history.iter().enumerate() {
            let changed = index == 0 || history[index - 1].expires_ms != version.expires_ms;
            if version.writer != *node || version.expires_ms == 0 || !changed {
                continue;
            }
            if owner
                .last()
                .is_some_and(|last| last.generation != version.generation)
            {
                owner.clear();
            }
            owner.push(version);
            if owner.len() >= 2 {
                let renewal = Renewal::last_of(node, &owner);
                renewal.expiry_regress(timeline, &mut judged);
                renewal.late(timeline, failed, ttl_ms(node), &mut judged);
            }
        }
    }
    for core in cores {
        lease_outcomes(core, changes, &mut judged);
    }
    judged
}

/// One owner renewal of `node`'s lease: the version that landed, the one
/// it replaced, and the one before that, if any.
struct Renewal<'a> {
    node: &'a str,
    before: Option<&'a Version>,
    previous: &'a Version,
    version: &'a Version,
}

impl<'a> Renewal<'a> {
    /// The last of `owner`, one generation's owner renewals so far (at
    /// least two).
    fn last_of(node: &'a str, owner: &[&'a Version]) -> Self {
        let n = owner.len();
        Self {
            node,
            before: (n >= 3).then(|| owner[n - 3]),
            previous: owner[n - 2],
            version: owner[n - 1],
        }
    }

    /// **lease-expiry-regress**, net of the writer's backward steps since
    /// the version two back landed (or ever, for the second version).
    fn expiry_regress(&self, timeline: &Timeline, judged: &mut Leases) {
        let (node, previous, version) = (self.node, self.previous, self.version);
        let to = version.at_ms;
        let since = self.before.map_or(i64::MIN, |before| before.at_ms);
        let back = timeline.steps_back(node, since, to);
        if back > 0 {
            judged.after_back_step += 1;
        }
        let regress = previous.expires_ms - version.expires_ms;
        if regress > 0 && back <= regress {
            judged.findings.push((
                "lease-expiry-regress",
                format!(
                    "{node}: generation {:.8} renewed from {} back to {} at {to}, {regress} ms, \
                     while its clock stepped back {back} ms since {since}",
                    version.generation, previous.expires_ms, version.expires_ms
                ),
            ));
        }
    }

    /// **renewal-late**: the node's own clock when it landed, against the
    /// previous version's margin for a lease of `ttl_ms`.
    fn late(&self, timeline: &Timeline, failed: &[Failed], ttl_ms: u64, judged: &mut Leases) {
        let node = self.node;
        let (from, to) = (self.previous.at_ms, self.version.at_ms);
        let margin_ms = self.previous.expires_ms - (ttl_ms / 3) as i64;
        let seen_ms = to + timeline.offset_at(node, to);
        let lease_key = format!("nodes/{node}.json");
        let faulted = (failed.iter()).any(|failed| {
            failed.domain == node && failed.path == lease_key && failed.overlaps(from, to)
        });
        if faulted || timeline.excuses(node, from, to) {
            return;
        }
        judged.renewals_judged += 1;
        if seen_ms >= margin_ms {
            judged.findings.push((
                "renewal-late",
                format!(
                    "{node}: generation {:.8} renewed at {to} (its clock read {seen_ms}), past the \
                     margin {margin_ms} of the version from {from}",
                    self.version.generation
                ),
            ));
        }
    }
}

/// **cas-misreported** for one process's lease writes.
fn lease_outcomes(core: &CoreView, changes: &[(Mutation, Option<Bytes>)], judged: &mut Leases) {
    let key = format!("nodes/{}.json", core.node);
    let own = |change: &Mutation, body: &Option<Bytes>| {
        change.path == key
            && change.domain == core.node
            && (body.as_ref())
                .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                .is_some_and(|record| record["expires_ms"] != 0)
    };
    for cas in core.leases.lock().unwrap().iter() {
        let (Some(done_ms), Some(outcome)) = (cas.completed_ms, &cas.outcome) else {
            continue;
        };
        let applied_between = (changes.iter()).any(|(change, body)| {
            own(change, body) && cas.issued_ms <= change.at_ms && change.at_ms <= done_ms
        });
        let finding = match outcome {
            LeaseCasOutcome::Applied { etag } => {
                let landed = (changes.iter()).any(|(change, _)| {
                    change.path == key && change.e_tag.as_deref() == Some(etag.as_str())
                });
                (!landed).then(|| format!("no write of etag {etag} landed"))
            }
            LeaseCasOutcome::Ambiguous => {
                judged.ambiguous_applied += u64::from(applied_between);
                None
            }
            LeaseCasOutcome::Rejected | LeaseCasOutcome::NotCommitted => {
                applied_between.then(|| "a write of its own landed in its window".to_string())
            }
        };
        if let Some(finding) = finding {
            judged.findings.push((
                "cas-misreported",
                format!(
                    "{}: lease op {} issued at {} and completed at {done_ms} as {outcome}, but \
                     {finding}",
                    core.process, cas.op, cas.issued_ms
                ),
            ));
        }
    }
}
