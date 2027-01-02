//! The checks over what the shell decided outside its core
//! (`asyncrt::ShellNote`, through each process's `Watch`) and what each
//! process's listener answered its peers (`core_view::HeardPeer`). All
//! watched.

use super::super::core_view::{CoreView, HeardPeer};
use super::super::node::ttl_of;
use super::super::options::NodeOptions;
use super::super::timeline::Timeline;
use crate::asyncrt::ShellNote;
use crate::sim::io::store::{Failed, Fate, Mutation};
use bytes::Bytes;
use std::collections::BTreeMap;

/// What the shell checks found, and how often each judged situation came.
#[derive(Default)]
pub(super) struct Judged {
    pub(super) findings: Vec<(&'static str, String)>,
    pub(super) situations: BTreeMap<&'static str, u64>,
}

impl Judged {
    fn hit(&mut self, kind: &'static str, finding: String) {
        self.findings.push((kind, finding));
    }

    fn count(&mut self, situation: &'static str) {
        *self.situations.entry(situation).or_default() += 1;
    }
}

/// How long a restarted process may take to install its lease past its
/// predecessor's expiry or its own boot: one recovery round and slack.
const BOOT_BOUND_MS: i64 = 20_000;

/// The maintenance ticker's cadence bound: two 30 s ticks, and slack.
const TICKER_BOUND_MS: i64 = 65_000;

/// Everything the shell checks read.
pub(super) struct Input<'a> {
    pub(super) cores: &'a [CoreView],
    pub(super) timeline: &'a Timeline,
    pub(super) changes: &'a [(Mutation, Option<Bytes>)],
    pub(super) failed: &'a [Failed],
    pub(super) options: NodeOptions,
    /// When the faults healed, and when the run ended, on the world's wall
    /// clock.
    pub(super) healed_ms: i64,
    pub(super) end_ms: i64,
}

/// Judge every shell check.
pub(super) fn check(input: &Input<'_>) -> Judged {
    let mut judged = Judged::default();
    follower_acks(input, &mut judged);
    fleet_credits(input, &mut judged);
    maintenance(input, &mut judged);
    own_log(input, &mut judged);
    boot_recovery(input, &mut judged);
    peer_answers(input, &mut judged);
    storage(input, &mut judged);
    departures(input, &mut judged);
    preserves(input, &mut judged);
    judged
}

/// preserve-keeps-clean-reload and preserve-resume-after-claim, over the
/// preserve extra's stops and the boots after them.
fn preserves(input: &Input<'_>, judged: &mut Judged) {
    let timeline = input.timeline;
    for stop in &timeline.preserves {
        judged.count("preserve-stop");
        let preserved = &stop.preserved;
        if preserved.local.iter().any(|cell| !cell.live) {
            judged.count("preserve-with-snapshot");
        }
        // The next process on the node that read for a marker: one killed
        // before it read did not.
        let next = (timeline.incarnations.iter()).find(|life| {
            life.node == stop.node
                && life.boot_ms >= stop.exit_ms
                && (timeline.resumed.iter()).any(|(process, _)| *process == life.process)
        });
        // The marker is written without a sync, as `main` writes it: a
        // crash that loses unsynced writes or a wipe before the read loses
        // it, and the replacement recovers as after any crash.
        let wiped = next.is_some_and(|next| {
            (timeline.kills.iter()).any(|(node, cause, at)| {
                *node == stop.node
                    && cause != "kill_keep_cache"
                    && (stop.exit_ms..=next.boot_ms).contains(at)
            })
        });
        match &preserved.marker {
            Err(cause) if cause.starts_with("ineligible") => judged.count("preserve-ineligible"),
            // The node lost its lease, the shutdown deadline cut it, or a
            // bucket fault failed a final upload: the preserve did not
            // upload every prepared cell.
            Err(cause)
                if cause.contains("authority")
                    || cause.contains("deadline")
                    || cause.contains("SimStore error") =>
            {
                judged.count("preserve-abandoned-excused");
            }
            Err(cause) => {
                judged.count("preserve-abandoned");
                judged.hit(
                    "clean-reload-abandoned",
                    format!(
                        "{}'s preserve at {} (drained {}, sealed {}) kept {:?} over local {:?} \
                         and wrote no marker: {cause}",
                        stop.process,
                        stop.sigterm_ms,
                        preserved.drained,
                        preserved.sealed,
                        preserved.kept,
                        preserved.local
                    ),
                );
            }
            Ok(()) => {
                judged.count("preserve-marker-written");
                let Some(next) = next else { continue };
                let resumed = (timeline.resumed.iter())
                    .any(|(process, from_marker)| *process == next.process && *from_marker);
                if resumed {
                    judged.count("preserve-resumed");
                    resume_after_claim(input, judged, stop, &next.process);
                } else if !wiped {
                    judged.hit(
                        "clean-reload-unused",
                        format!(
                            "{} found no marker {} left at {}",
                            next.process, stop.process, stop.exit_ms
                        ),
                    );
                }
            }
        }
    }
}

/// A process that resumed from `stop`'s marker starts each kept cell only
/// at an epoch above the kept one, after its own claim of that epoch
/// applied.
fn resume_after_claim(
    input: &Input<'_>,
    judged: &mut Judged,
    stop: &super::super::timeline::PreserveStop,
    process: &str,
) {
    let Some(core) = input.cores.iter().find(|core| core.process == process) else {
        return;
    };
    let boot_ms = boot_of(input.timeline, process).unwrap_or(i64::MIN);
    let starts = core.started.lock().unwrap().clone();
    for (cell, kept_epoch) in &stop.preserved.kept {
        let Some(start) = starts.iter().find(|start| start.cell == *cell) else {
            continue;
        };
        judged.count("preserve-resume-judged");
        if start.epoch <= *kept_epoch {
            judged.hit(
                "resume-at-old-epoch",
                format!(
                    "{process} started {cell} at epoch {} at {}, not above the epoch {kept_epoch} {} kept",
                    start.epoch, start.at_ms, stop.process
                ),
            );
        }
        let key = format!("cells/{cell}/own.json");
        let claimed = (input.changes.iter()).any(|(change, body)| {
            change.path == key
                && change.domain == core.node
                && (boot_ms..=start.at_ms).contains(&change.at_ms)
                && body
                    .as_ref()
                    .and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                    .is_some_and(|wire| {
                        wire["node"] == core.node.as_str() && wire["epoch"] == start.epoch
                    })
        });
        if !claimed {
            judged.hit(
                "resume-unclaimed",
                format!(
                    "{process} started {cell} at epoch {} at {} with no claim of its own applied since its boot",
                    start.epoch, start.at_ms
                ),
            );
        }
    }
}

fn notes(core: &CoreView) -> Vec<(i64, ShellNote)> {
    core.shell.lock().unwrap().clone()
}

fn heard(core: &CoreView) -> Vec<HeardPeer> {
    core.heard.lock().unwrap().clone()
}

/// When `process` booted.
fn boot_of(timeline: &Timeline, process: &str) -> Option<i64> {
    (timeline.incarnations.iter())
        .find(|life| life.process == process)
        .map(|life| life.boot_ms)
}

/// When `process` ended, if it did.
fn end_of(timeline: &Timeline, process: &str) -> Option<i64> {
    (timeline.incarnations.iter())
        .find(|life| life.process == process)
        .and_then(|life| life.end_ms)
}

/// Whether `leader`'s fragment at `epoch` is closed
/// (`log_tier::fragment_closed`) on the last version of its lease record
/// that landed by `at_ms`, as fragment GC (`node_log.rs`) reads it: a
/// record of another generation closes nothing.
fn fragment_closed_by(input: &Input<'_>, leader: &str, epoch: u64, at_ms: i64) -> bool {
    let (node, generation) = leader.split_once('/').unwrap_or((leader, ""));
    let key = format!("nodes/{node}.json");
    let Some(body) = (input.changes.iter())
        .filter(|(change, _)| change.path == key && change.at_ms <= at_ms)
        .last()
        .and_then(|(_, body)| body.as_ref())
    else {
        return false;
    };
    let Ok(wire) = serde_json::from_slice::<crate::ownership_store::NodeLeaseWire>(body) else {
        return false;
    };
    if !generation.is_empty() && wire.generation != generation {
        return false;
    }
    let (Some(log), Some(state)) = (
        wire.log.as_ref(),
        crate::ownership_store::log_state_from_wire(&wire.log),
    ) else {
        return false;
    };
    let record = celld_logic::log_tier::LogRecord {
        epoch: log.epoch,
        ensemble: log.ensemble.iter().cloned().collect(),
        tiered: log.tiered,
        state,
        claimant: log.claimant.clone(),
        claimed_ms: log.claimed_ms,
    };
    celld_logic::log_tier::fragment_closed(&record, epoch)
}

/// follower-ack-survives-crash: a follower process's first read of a
/// leader's fragment from its disk holds every end the previous process of
/// its machine confirmed for that leader, unless the machine was wiped
/// since, or the leader's record closed that epoch's fragment before the
/// reload (fragment GC and `adopt` may remove a closed fragment).
fn follower_acks(input: &Input<'_>, judged: &mut Judged) {
    for core in input.cores {
        let Some(boot_ms) = boot_of(input.timeline, &core.process) else {
            continue;
        };
        let Some(previous) = (input.timeline.incarnations.iter())
            .filter(|life| life.node == core.node && life.boot_ms < boot_ms)
            .max_by_key(|life| life.boot_ms)
            .map(|life| life.process.as_str())
        else {
            continue;
        };
        for (at_ms, note) in notes(core) {
            let ShellNote::FollowerLoaded {
                leader,
                fragment_epoch,
                base,
                end,
            } = note
            else {
                continue;
            };
            let wiped_since = |ack_ms: i64| {
                (input.timeline.kills.iter()).any(|(node, cause, kill_ms)| {
                    *node == core.node && cause.contains("wipe") && ack_ms <= *kill_ms
                })
            };
            // The newest confirmation the previous process of this machine
            // gave the leader: its epoch, then its end.
            let confirmed = (input.cores.iter())
                .filter(|earlier| earlier.process == previous)
                .flat_map(heard)
                .filter(|heard| heard.at_ms < boot_ms && !wiped_since(heard.at_ms))
                .filter_map(|heard| heard.confirmed.map(|confirmed| (heard.at_ms, confirmed)))
                .filter(|(_, (session, _, _))| *session == leader)
                .max_by_key(|(_, (_, epoch, end))| (*epoch, *end));
            let Some((ack_ms, (_, epoch, acked))) = confirmed else {
                continue;
            };
            if fragment_closed_by(input, &leader, epoch, at_ms) {
                judged.count("follower-reload-fragment-closed");
                continue;
            }
            judged.count("follower-reload-judged");
            let lost =
                fragment_epoch < epoch || (fragment_epoch == epoch && end < acked && acked > base);
            if lost {
                judged.hit(
                    "follower-ack-lost",
                    format!(
                        "{} reloaded {leader}'s fragment at epoch {fragment_epoch} through \
                         {end} (base {base}) at {at_ms}, but its machine confirmed epoch \
                         {epoch} through {acked} at {ack_ms}",
                        core.process
                    ),
                );
            }
        }
    }
}

/// fleet-ack-backed-by-ensemble: every fleet credit names a non-empty
/// ensemble without its leader, and each member confirmed the credited end
/// at the credited epoch before it.
fn fleet_credits(input: &Input<'_>, judged: &mut Judged) {
    let confirmations: Vec<(String, HeardPeer)> = (input.cores.iter())
        .flat_map(|core| heard(core).into_iter().map(|h| (core.node.clone(), h)))
        .filter(|(_, heard)| heard.confirmed.is_some())
        .collect();
    for core in input.cores {
        for (at_ms, note) in notes(core) {
            let ShellNote::FleetCredit {
                leader,
                epoch,
                members,
                last,
            } = note
            else {
                continue;
            };
            judged.count("fleet-credit-judged");
            if members.len() >= 2 {
                judged.count("fleet-credit-two-members");
            }
            let leader_node = leader.split('/').next().unwrap_or_default();
            if members.is_empty() {
                judged.hit(
                    "fleet-ack-no-follower",
                    format!(
                        "{} credited {leader} e{epoch} through {last} at {at_ms} with no member",
                        core.process
                    ),
                );
            }
            if members.iter().any(|member| member == leader_node) {
                judged.hit(
                    "fleet-ack-leader-member",
                    format!("{} credited {leader} e{epoch} on an ensemble {members:?} that names its leader", core.process),
                );
            }
            for member in &members {
                let backed = (confirmations.iter()).any(|(node, heard)| {
                    node == member
                        && heard.at_ms <= at_ms
                        && heard
                            .confirmed
                            .as_ref()
                            .is_some_and(|(session, at_epoch, end)| {
                                *session == leader && *at_epoch == epoch && *end >= last
                            })
                });
                if !backed {
                    judged.hit(
                        "fleet-ack-unbacked",
                        format!(
                            "{} credited {leader} e{epoch} through {last} at {at_ms}, but \
                             member {member} confirmed no end that far",
                            core.process
                        ),
                    );
                }
            }
        }
    }
}

/// maintenance-phases-return: no maintenance phase outlives its 60 s
/// watchdog, and a process that is neither paused nor partitioned starts a
/// pass at least every two ticks.
fn maintenance(input: &Input<'_>, judged: &mut Judged) {
    let timeline = input.timeline;
    for core in input.cores {
        let notes = notes(core);
        let mut passes = Vec::new();
        for (at_ms, note) in &notes {
            match note {
                ShellNote::MaintenancePass => passes.push(*at_ms),
                ShellNote::MaintenancePhase { took_ms, .. } if *took_ms > 15_000 => {
                    judged.count("maintenance-phase-near-miss");
                }
                ShellNote::MaintenanceStuck { phase, stuck_ms } => {
                    judged.count("maintenance-phase-stuck");
                    // The stall extra's held listing is a call without its
                    // timeout: a phase behind it is the extra's.
                    let stalled = (input.failed.iter()).any(|failed| {
                        failed.fate == Fate::Stall
                            && failed.domain == core.node
                            && failed.sent_ms <= *at_ms
                            && failed.at_ms >= at_ms - 60_000
                    });
                    if !stalled && !timeline.cut_off(&core.node, at_ms - 60_000, *at_ms) {
                        judged.hit(
                            "maintenance-phase-stuck",
                            format!(
                                "{}'s {phase} phase had not returned {stuck_ms} ms in, at {at_ms}",
                                core.process
                            ),
                        );
                    }
                }
                _ => {}
            }
        }
        judged.situations.insert(
            "maintenance-pass",
            judged
                .situations
                .get("maintenance-pass")
                .copied()
                .unwrap_or(0)
                + passes.len() as u64,
        );
        let Some(first) = passes.first().copied() else {
            continue;
        };
        let until = end_of(timeline, &core.process)
            .unwrap_or(input.end_ms)
            .min(input.end_ms);
        let mut previous = first;
        for next in passes.iter().copied().skip(1).chain([until]) {
            if next - previous > TICKER_BOUND_MS && !timeline.cut_off(&core.node, previous, next) {
                judged.hit(
                    "maintenance-ticker-stalled",
                    format!(
                        "{} started no maintenance pass from {previous} to {next}",
                        core.process
                    ),
                );
            }
            previous = next;
        }
    }
}

/// Whether `node`'s window `[from, to]` holds an excuse for a slow lease
/// write: a pause or partition, a faulted bucket request of its own, a
/// stop, or a lease write by another domain over its record.
fn lease_write_excused(input: &Input<'_>, node: &str, from_ms: i64, to_ms: i64) -> bool {
    let timeline = input.timeline;
    let lease_key = format!("nodes/{node}.json");
    timeline.cut_off(node, from_ms, to_ms)
        || timeline.stopping(node, from_ms, to_ms)
        || (input.failed.iter()).any(|failed| {
            failed.domain == node && failed.sent_ms <= to_ms && failed.at_ms >= from_ms
        })
        || (input.changes.iter()).any(|(change, _)| {
            change.path == lease_key
                && change.domain != node
                && (from_ms..=to_ms).contains(&change.at_ms)
        })
}

/// own-log-publish-lands-when-healthy: once healed, every `OwnLog::write`
/// lands within its 10 s, and within a third of a lease and a second.
fn own_log(input: &Input<'_>, judged: &mut Judged) {
    for core in input.cores {
        let ttl_ms = ttl_of(&input.options, &core.node) as i64;
        for (at_ms, note) in notes(core) {
            let ShellNote::OwnLogWrite { took_ms, error } = note else {
                continue;
            };
            judged.count("own-log-write");
            let took_ms = took_ms as i64;
            if took_ms > 5_000 {
                judged.count("own-log-write-near-miss");
            }
            if at_ms - took_ms < input.healed_ms {
                continue;
            }
            judged.count("own-log-write-healed");
            if lease_write_excused(input, &core.node, at_ms - took_ms - 1_000, at_ms) {
                continue;
            }
            match error {
                Some(error) => judged.hit(
                    "own-log-publish-failed",
                    format!(
                        "{}'s own-log write failed after {took_ms} ms at {at_ms}: {error}",
                        core.process
                    ),
                ),
                None if took_ms > ttl_ms / 3 + 1_000 => judged.hit(
                    "own-log-publish-slow",
                    format!(
                        "{}'s own-log write took {took_ms} ms, landing at {at_ms}",
                        core.process
                    ),
                ),
                None => {}
            }
        }
    }
}

/// boot-recovery-within-bound: a process that boots installs its lease
/// within `BOOT_BOUND_MS` of its boot or its predecessor's expiry, whichever
/// is later, and never gives up its recovery ladder.
fn boot_recovery(input: &Input<'_>, judged: &mut Judged) {
    let timeline = input.timeline;
    for core in input.cores {
        for (at_ms, note) in notes(core) {
            match note {
                ShellNote::BootRecoveryFailed { attempt, error } => {
                    judged.count("boot-recovery-attempt-failed");
                    if error.contains("lease is live again") {
                        judged.count("boot-refused-live-predecessor");
                    }
                    let _ = attempt;
                }
                ShellNote::BootRecoveryEnded {
                    attempts,
                    recovered: false,
                } if attempts >= 4 => judged.hit(
                    "boot-recovery-gave-up",
                    format!("{} gave its recovery ladder up at {at_ms}", core.process),
                ),
                _ => {}
            }
        }
        let Some(boot_ms) = boot_of(timeline, &core.process) else {
            continue;
        };
        let lease_key = format!("nodes/{}.json", core.node);
        let lease_puts = (input.changes.iter())
            .filter(|(change, body)| change.path == lease_key && body.is_some());
        let predecessor_expiry = lease_puts
            .clone()
            .filter(|(change, _)| change.at_ms < boot_ms)
            .last()
            .and_then(|(_, body)| {
                let wire: serde_json::Value = serde_json::from_slice(body.as_ref()?).ok()?;
                wire["expires_ms"].as_i64()
            })
            .unwrap_or(0);
        // The predecessor's expiry is on its writer's clock: a step of
        // at most 2 s each way stays inside the slack.
        let from_ms = boot_ms.max(predecessor_expiry);
        // A follower of the predecessor's log that is down or cut off
        // holds recovery for the member-fate grace (`node_log.rs`).
        let peers_out = (input.cores.iter())
            .map(|other| other.node.as_str())
            .filter(|node| *node != core.node)
            .any(|node| {
                timeline.down(node, from_ms, from_ms + BOOT_BOUND_MS)
                    || timeline.cut_off(node, from_ms, from_ms + BOOT_BOUND_MS)
            });
        let grace_ms = if peers_out {
            (3 * ttl_of(&input.options, &core.node) as i64).max(20_000)
        } else {
            0
        };
        let deadline_ms = from_ms + BOOT_BOUND_MS + grace_ms;
        let ended = end_of(timeline, &core.process).unwrap_or(i64::MAX);
        let installed = lease_puts
            .filter(|(change, _)| change.domain == core.node && change.at_ms >= boot_ms)
            .map(|(change, _)| change.at_ms)
            .next();
        if deadline_ms > ended.min(input.end_ms) && installed.is_none_or(|at| at > ended) {
            continue;
        }
        judged.count("boot-judged");
        if predecessor_expiry > boot_ms {
            judged.count("boot-against-live-predecessor");
        }
        let late = installed.is_none_or(|at| at > deadline_ms);
        let until = installed.unwrap_or(deadline_ms).min(deadline_ms);
        // The stall extra's held request stands for a call without its
        // timeout: a boot behind one, its own or a peer's, is the
        // extra's, not the ladder's.
        let stalled = (input.failed.iter()).any(|failed| {
            failed.fate == Fate::Stall && failed.sent_ms <= until && failed.at_ms >= boot_ms
        });
        if late && !stalled && !timeline.cut_off(&core.node, boot_ms, until) {
            judged.hit(
                "boot-recovery-slow",
                format!(
                    "{} booted at {boot_ms} over a lease expiring at {predecessor_expiry}, \
                     and installed its own lease {}",
                    core.process,
                    installed.map_or("never".to_string(), |at| format!("at {at}"))
                ),
            );
        }
    }
}

/// recovery-surface-stale and peer-auth-no-member-refused, at each
/// process's listener.
fn peer_answers(input: &Input<'_>, judged: &mut Judged) {
    let timeline = input.timeline;
    for core in input.cores {
        for heard in heard(core) {
            if heard.status == 503 && heard.answer.contains("predecessor recovery in progress") {
                judged.count("peer-refused-recovering");
                if heard.recovered && heard.path.starts_with("/peer/") {
                    judged.hit(
                        "recovery-surface-stale",
                        format!(
                            "{} refused {} as recovering at {}, after it recovered",
                            core.process, heard.path, heard.at_ms
                        ),
                    );
                }
                continue;
            }
            let auth = [
                "peer authentication failed",
                "peer request replay rejected",
                "peer replay cache is full",
            ];
            if !auth.iter().any(|message| heard.answer.contains(message)) {
                continue;
            }
            judged.count("peer-auth-refused");
            let Some(source) = heard.source.as_deref() else {
                continue;
            };
            // The skew excuse: clocks a third of a lease apart.
            let skew = (timeline.offset_at(source, heard.at_ms)
                - timeline.offset_at(&core.node, heard.at_ms))
            .abs();
            let ttl_ms = ttl_of(&input.options, &core.node).min(ttl_of(&input.options, source));
            if skew >= ttl_ms as i64 / 3 {
                continue;
            }
            // A request that waited out a long pause of either end is
            // older than the 30 s window when it is read: no clock is at
            // fault.
            let paused_long = (timeline.faults.iter()).any(|span| {
                (span.node == source || span.node == core.node)
                    && span.kind == super::super::timeline::FaultKind::Pause
                    && span.overlaps(heard.at_ms - 60_000, heard.at_ms)
                    && span.end_ms.unwrap_or(heard.at_ms) - span.start_ms >= 20_000
            });
            if paused_long {
                continue;
            }
            judged.hit(
                "peer-auth-refused",
                format!(
                    "{} refused {source}'s {} at {} ({}), clocks {skew} ms apart",
                    core.process, heard.path, heard.at_ms, heard.answer
                ),
            );
        }
    }
}

/// storage-fault-classified: a database that lost committed frames is a
/// storage failure, and no failure is called one without a storage fault.
fn storage(input: &Input<'_>, judged: &mut Judged) {
    for core in input.cores {
        // A dead process's remains fail their storage calls as abandoned.
        let ended = end_of(input.timeline, &core.process).unwrap_or(i64::MAX);
        for (at_ms, note) in notes(core).into_iter().filter(|(at_ms, _)| *at_ms < ended) {
            let ShellNote::StorageJudged {
                failure,
                lost_frames,
                error,
            } = note
            else {
                continue;
            };
            judged.count("storage-judged");
            if failure {
                judged.count("storage-judged-failure");
            }
            if lost_frames {
                judged.count("storage-lost-frames");
                if !failure {
                    judged.hit(
                        "storage-lost-frames-kept",
                        format!(
                            "{} kept a database that lost frames at {at_ms}: {error}",
                            core.process
                        ),
                    );
                }
            }
            if failure && !input.options.extras.storage {
                judged.hit(
                    "storage-failure-without-fault",
                    format!(
                        "{} judged a storage failure at {at_ms} with no storage fault injected: {error}",
                        core.process
                    ),
                );
            }
        }
    }
}

/// departed-member-released: within the member-fate grace, a maintenance
/// tick and slack of a node's departure, no cell record names it, no
/// open ensemble names it, and with dead-node GC its lease is a tombstone
/// or gone unless it still carries an open log.
fn departures(input: &Input<'_>, judged: &mut Judged) {
    let mut last: BTreeMap<&str, Option<serde_json::Value>> = BTreeMap::new();
    for (change, body) in input.changes {
        let value = body
            .as_ref()
            .and_then(|body| serde_json::from_slice(body).ok());
        last.insert(change.path.as_str(), value);
    }
    for (departed, at_ms) in &input.timeline.departures {
        let ttl_ms = ttl_of(&input.options, departed) as i64;
        let bound_ms = (3 * ttl_ms).max(20_000) + 30_000 + 10_000;
        if at_ms + bound_ms > input.end_ms {
            judged.count("departure-unjudged");
            continue;
        }
        judged.count("departure-judged");
        for (path, value) in &last {
            let Some(value) = value else { continue };
            if path.ends_with("/own.json") && value["node"] == departed.as_str() {
                judged.hit(
                    "departed-cell-held",
                    format!("{path} still names {departed}, which left at {at_ms}"),
                );
            }
            if let Some(other) = path
                .strip_prefix("nodes/")
                .and_then(|p| p.strip_suffix(".json"))
            {
                let log = &value["log"];
                let names = log["ensemble"]
                    .as_array()
                    .is_some_and(|members| members.iter().any(|m| m == departed.as_str()));
                if other != departed && log["state"] == "open" && names {
                    judged.hit(
                        "departed-in-ensemble",
                        format!("{other}'s open log still names {departed}, which left at {at_ms}"),
                    );
                }
                let live_record = value["expires_ms"].as_i64().is_some_and(|ms| ms > 0);
                let open_log = log["state"] == "open";
                if other == departed && input.options.extras.alarms && live_record && !open_log {
                    judged.hit(
                        "departed-lease-kept",
                        format!(
                            "{path} is no tombstone {bound_ms} ms after its node left at {at_ms}"
                        ),
                    );
                }
            }
        }
    }
}
