// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! What a fleet run reached, counted.
//!
//! A property over code that no run executes passes and proves nothing, so
//! a sweep reports what its seeds covered and, at its end, what none of
//! them did. The classes:
//!
//! - **effect**: each `Effect` the core gave the shell to carry out, which
//!   is each arm of the actor's effect loop that ran.
//! - **event**: each `Event` the shell sent the core.
//! - **timer-scheduled**, **timer-fired**: each kind of timer.
//! - **probe**: each rare branch of the core (`celld_logic::Probe`).
//! - **phase**: each cell phase, by the core's operator name; its count is
//!   the events after which some cell of the process was in it.
//! - **peer-request**: each node-log request a live peer's router took.
//! - **hint**: each `hint!` in shipped code where moonpool's attrition
//!   rebooted the process.
//! - **bucket**: each kind of change the bucket applied, by operation and
//!   the shape of its key. This class is open: it has no list of the kinds
//!   there could be, so it has no never-reached line.
//! - **fault**: each fault injected, by kind: the injector's pauses,
//!   partitions and steps, the operator's stops and lost records, the
//!   bucket's faulted requests, moonpool's kills by cause, its other fault
//!   events by kind (`moonpool-<kind>`), and the processes that exited.
//!   **fault-enabled** counts, per kind, the seeds whose configuration
//!   enables it, so the report names each enabled kind no seed fired
//!   (`NEVER fault`) and each that fired in fewer than half the seeds
//!   enabling it (`THIN fault`).
//! - **situation**: each situation a check judges, counted where the check
//!   judges it (`SITUATIONS`), so a check over one no seed reached shows on
//!   the `NEVER situation` line.
//!
//! Counting draws nothing and records nothing in the trace, so it changes
//! no run.

use crate::core_audit::{Applied, EFFECTS, EVENTS, TIMERS};
use celld_logic::Probe;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Every name `State::phase_census` can give. The core does not export the
/// list, so [`Tally::observe`] panics on a name that is not here.
pub(super) const PHASES: &[&str] = &[
    "inactive",
    "waiting_activation",
    "reading_owner",
    "reading_node_lease",
    "recovering_owner_log",
    "waiting_owner_log_recovery",
    "reading_capacity",
    "waiting_capacity",
    "acquiring",
    "reconciling_acquire",
    "restoring",
    "starting",
    "publishing",
    "ensuring_durability",
    "swapping",
    "cleaning",
    "dormant",
    "adopting",
    "resident",
    "remote",
    "fenced",
];

/// The endpoints a peer serves through `peer_routes`.
const PEER_REQUESTS: &[&str] = &[
    "/peer/log/append",
    "/peer/log/seal",
    "/peer/log/tail",
    "/peer/handoff",
];

/// The `hint!` labels in shipped code, where moonpool's attrition strikes.
/// Shipped code writes them with `crate::asyncrt::hint!`, which counts each hit.
pub(super) const HINTS: &[&str] = &[
    "ltx sync: uploaded, not credited",
    "ltx activation: restored, not installed",
    "follower append: batch synced, not answered",
    "node log: epoch published, not installed",
    "recovery: rows past a hole discarded",
    "ltx activation: reused local snapshot",
];

/// The situations the checks judge, each named for what it feeds.
pub(super) const SITUATIONS: &[&str] = &[
    // lease-delete-only-tombstone
    "lease-delete",
    // lease-renewal-cadence: renewals judged with no excuse.
    "renewal-judged",
    // lease-expiry-regress: renewals after a backward step.
    "renewal-after-back-step",
    // cas-outcome-matches-bucket: an ambiguous lease write that applied.
    "lease-cas-ambiguous-applied",
    // recovery-claim-exclusive
    "recovery-claim-taken-over",
    // ltx-chain-links: a put into an epoch another node owned, and an L1
    // object judged against its L0 inputs.
    "foreign-epoch-ltx-put",
    "l1-judged",
    // wake-delete-retired-only
    "wake-entry-delete",
    // alarm-consumption-not-repeated
    "alarm-fired",
    // client-op-bounded-response
    "op-judged-healed",
    // drain-left-record-taken-over
    "left-record-judged",
    // drain-token-released-by-stop: a stop moonpool cut at the chaos end,
    // which no stop check judges.
    "stop-cut-by-chaos-end",
    // grace-work-not-cut: a grace that ended with pre-SIGTERM work running,
    // and work the core cut once the grace was over.
    "grace-ended-with-work",
    "grace-cut-long-work",
    // A stop moonpool killed after its own deadline.
    "stop-killed-past-deadline",
    // wake-obsolete-entries-collected: a delete of an entry retired for two
    // ticks or more, and an obsolete entry judged at the end.
    "wake-obsolete-collected",
    "wake-entry-judged-at-end",
    // bucket-restore-holds-acks: a cell restored from the final bucket and
    // judged, and one whose LTX lost an object after an ack.
    "bucket-restore-judged",
    "bucket-restore-after-gc",
    // paged-restore-matches-full: a page map that takes a page from an
    // object before the plan's last.
    "paged-page-from-earlier-object",
    // opened-db-holds-acked: a runtime start judged against acks.
    "start-judged-against-acks",
    // The dup extra: a late copy landed, and one landed over a newer write.
    "dup-landed",
    "dup-over-newer-write",
    // follower-ack-survives-crash: a follower's reload judged against what
    // its machine confirmed, and one excused as its fragment closed.
    "follower-reload-judged",
    "follower-reload-fragment-closed",
    // fleet-ack-backed-by-ensemble: a fleet credit judged, and one on two
    // members.
    "fleet-credit-judged",
    "fleet-credit-two-members",
    // maintenance-phases-return: passes started, a phase that ran over
    // 15 s and returned, and one past its watchdog.
    "maintenance-pass",
    "maintenance-phase-near-miss",
    "maintenance-phase-stuck",
    // own-log-publish-lands-when-healthy: writes, writes over 5 s, and
    // writes judged once healed.
    "own-log-write",
    "own-log-write-near-miss",
    "own-log-write-healed",
    // boot-recovery-within-bound: boots judged, boots over a live
    // predecessor lease, and the recovery ladder's refusals of one.
    "boot-judged",
    "boot-against-live-predecessor",
    "boot-recovery-attempt-failed",
    "boot-refused-live-predecessor",
    // recovery-surface-stale and peer-auth-no-member-refused.
    "peer-refused-recovering",
    "peer-auth-refused",
    // storage-fault-classified.
    "storage-judged",
    "storage-judged-failure",
    "storage-lost-frames",
    // departed-member-released (the scale extra).
    "departure-judged",
    "departure-unjudged",
    // mixed-ttl-fleet-safe (the mixed-ttl extra).
    "mixed-ttl-run",
    // preserve-keeps-clean-reload and preserve-resume-after-claim (the
    // preserve extra).
    "preserve-stop",
    "preserve-with-snapshot",
    "preserve-ineligible",
    "preserve-abandoned",
    "preserve-abandoned-excused",
    "preserve-marker-written",
    "preserve-resumed",
    "preserve-resume-judged",
];

/// Every class with a closed list of names, in report order.
fn closed_classes() -> [(&'static str, Vec<&'static str>); 9] {
    [
        ("effect", EFFECTS.to_vec()),
        ("event", EVENTS.to_vec()),
        ("timer-scheduled", TIMERS.to_vec()),
        ("timer-fired", TIMERS.to_vec()),
        (
            "probe",
            Probe::ALL.iter().map(|probe| probe.name()).collect(),
        ),
        ("phase", PHASES.to_vec()),
        ("peer-request", PEER_REQUESTS.to_vec()),
        ("hint", HINTS.to_vec()),
        ("situation", SITUATIONS.to_vec()),
    ]
}

/// What one process reached.
#[derive(Default)]
pub(super) struct Tally {
    counts: BTreeMap<(&'static str, &'static str), u64>,
    /// The core's own probe counters as of the last event, in `Probe::ALL`
    /// order. They count from the process's start, so the last is the sum.
    probes: Vec<u64>,
}

/// One process's tally, shared with its core observer and its peers.
pub(super) type SharedTally = Arc<Mutex<Tally>>;

impl Tally {
    fn count(&mut self, class: &'static str, name: &'static str) {
        *self.counts.entry((class, name)).or_default() += 1;
    }

    /// Count a strike at the `hint!` labelled `label`.
    pub(super) fn hint(&mut self, label: &str) {
        let known = HINTS.iter().find(|known| **known == label);
        self.count(
            "hint",
            known.copied().expect("a hint label listed in HINTS"),
        );
    }

    /// Count one event the core applied, the effects it returned, and the
    /// state it left.
    pub(super) fn observe(&mut self, applied: &Applied) {
        self.count("event", applied.event);
        if let Some(timer) = applied.timer {
            self.count("timer-fired", timer);
        }
        for effect in &applied.effects {
            self.count("effect", effect);
        }
        for timer in &applied.timers {
            self.count("timer-scheduled", timer);
        }
        let mut seen_phases = [false; PHASES.len()];
        for (_, phase) in &applied.cells {
            let index = (PHASES.iter().position(|known| known == phase))
                .unwrap_or_else(|| panic!("phase {phase} is not in PHASES"));
            if !seen_phases[index] {
                seen_phases[index] = true;
                self.count("phase", PHASES[index]);
            }
        }
        self.probes.clear();
        self.probes.resize(Probe::COUNT, 0);
        for (probe, count) in &applied.probes {
            self.probes[*probe as usize] = *count;
        }
    }

    /// How many times the process's core has taken the branch `probe`.
    pub(super) fn probe(&self, probe: Probe) -> u64 {
        self.probes.get(probe as usize).copied().unwrap_or(0)
    }

    /// Count one peer request this process's router took.
    pub(super) fn peer_request(&mut self, path: &str) {
        let known = PEER_REQUESTS.iter().find(|known| **known == path);
        self.count("peer-request", known.copied().unwrap_or("unknown"));
    }
}

/// How many times a run reached each thing, by class and name.
pub(super) type Coverage = BTreeMap<(&'static str, String), u64>;

/// The fault kinds a run of `options` enables, which each should fire in at
/// least half the seeds that enable them.
pub(super) fn enabled_faults(options: super::options::NodeOptions) -> Vec<&'static str> {
    let mut kinds = vec![
        "pause",
        "partition",
        "step-back",
        "step-forward",
        "kill-crash",
        "kill-crash_and_wipe",
        "store-unavailable",
        "store-lost-response",
        "store-slow",
        "store-partitioned",
    ];
    let extras = options.extras;
    if extras.drain {
        kinds.push("drain-stop");
    }
    if extras.lost_record {
        kinds.push("lost-record");
    }
    if extras.hang {
        kinds.push("store-hang");
    }
    if extras.dup {
        kinds.push("store-duplicate");
    }
    if extras.stall {
        kinds.extend(["bucket-stall", "long-pause"]);
    }
    if extras.preserve {
        kinds.push("preserve-stop");
    }
    if extras.scale {
        kinds.extend(["departure", "join"]);
    }
    kinds
}

/// The coverage of one run: every process's tally, and every change the
/// bucket applied, as `(operation, key)`.
pub(super) fn of_run<'a>(
    tallies: &[SharedTally],
    changes: impl Iterator<Item = (&'a str, &'a str)>,
) -> Coverage {
    let mut coverage = Coverage::new();
    let mut add = |class: &'static str, name: String, times: u64| {
        if times > 0 {
            *coverage.entry((class, name)).or_default() += times;
        }
    };
    for tally in tallies {
        let tally = tally.lock().unwrap();
        for ((class, name), times) in &tally.counts {
            add(class, name.to_string(), *times);
        }
        for (probe, times) in Probe::ALL.iter().zip(&tally.probes) {
            add("probe", probe.name().to_string(), *times);
        }
    }
    for (op, key) in changes {
        add("bucket", format!("{op} {}", key_shape(key)), 1);
    }
    coverage
}

/// A bucket key with what varies from run to run replaced by `#`: every
/// run of digits, and every run of eight or more hex digits, so
/// `cells/do:c3/ltx/e12/0000/…0013-…0013.ltx` is
/// `cells/do:c#/ltx/e#/#/#-#.ltx`.
fn key_shape(key: &str) -> String {
    let mut shape = String::with_capacity(key.len());
    let mut rest = key;
    while let Some(first) = rest.chars().next() {
        let hex = rest
            .find(|c: char| !(c.is_ascii_digit() || ('a'..='f').contains(&c)))
            .unwrap_or(rest.len());
        if hex >= 8 {
            shape.push('#');
            rest = &rest[hex..];
        } else if first.is_ascii_digit() {
            shape.push('#');
            rest = rest.trim_start_matches(|c: char| c.is_ascii_digit());
        } else {
            shape.push(first);
            rest = &rest[first.len_utf8()..];
        }
    }
    shape
}

/// The coverage of a sweep: per thing, the seeds that reached it and how
/// often in all.
#[derive(Default)]
pub(super) struct Swept {
    reached: BTreeMap<(&'static str, String), (u64, u64)>,
}

impl Swept {
    pub(super) fn add(&mut self, run: &Coverage) {
        for (key, times) in run {
            let (seeds, total) = self.reached.entry(key.clone()).or_default();
            *seeds += 1;
            *total += times;
        }
    }

    /// The report. `NEVER` lines name what no seed reached, per closed
    /// class. With `full`, `COVER` lines first give every count, as
    /// `COVER<tab>class<tab>name<tab>seeds<tab>times`, with a zero line for
    /// each thing never reached, so the lines of a sweep's shards add up.
    pub(super) fn report(&self, full: bool) -> Vec<String> {
        let mut lines = Vec::new();
        let mut rows = self.reached.clone();
        for (class, names) in closed_classes() {
            for name in names {
                rows.entry((class, name.to_string())).or_default();
            }
        }
        // Each fault kind some seed enabled has a row, reached or not.
        let enabled: Vec<(String, u64)> = (self.reached.iter())
            .filter(|((class, _), _)| *class == "fault-enabled")
            .map(|((_, name), (seeds, _))| (name.clone(), *seeds))
            .collect();
        for (name, _) in &enabled {
            rows.entry(("fault", name.clone())).or_default();
        }
        if full {
            for ((class, name), (seeds, times)) in &rows {
                lines.push(format!("COVER\t{class}\t{name}\t{seeds}\t{times}"));
            }
        }
        for (class, _) in closed_classes() {
            let never: Vec<&str> = rows
                .iter()
                .filter(|((of, _), (seeds, _))| *of == class && *seeds == 0)
                .map(|((_, name), _)| name.as_str())
                .collect();
            lines.push(format!("NEVER {class}: {}", never.join(" ")));
        }
        let fault = |name: &String| {
            rows.get(&("fault", name.clone()))
                .map_or(0, |(seeds, _)| *seeds)
        };
        let never: Vec<&str> = (enabled.iter())
            .filter(|(name, _)| fault(name) == 0)
            .map(|(name, _)| name.as_str())
            .collect();
        lines.push(format!("NEVER fault: {}", never.join(" ")));
        let thin: Vec<String> = (enabled.iter())
            .filter(|(name, seeds)| 2 * fault(name) < *seeds)
            .map(|(name, seeds)| format!("{name} {}/{seeds}", fault(name)))
            .collect();
        lines.push(format!("THIN fault: {}", thin.join(" ")));
        lines
    }
}

#[test]
fn a_key_shape_drops_what_varies() {
    for (key, shape) in [
        (
            "cells/do:c3/ltx/e12/0000/0000000000000013-0000000000000013.ltx",
            "cells/do:c#/ltx/e#/#/#-#.ltx",
        ),
        ("cells/do:c0/own.json", "cells/do:c#/own.json"),
        (
            "cells/do:c5/ltx/retired.json",
            "cells/do:c#/ltx/retired.json",
        ),
        ("nodes/n2.json", "nodes/n#.json"),
        ("fleet/capacity-v1.json", "fleet/capacity-v#.json"),
        (
            "log/n0/a457724aa904ef70d39644ee9c67ac2d86080c7a0425fc3b11dce5be923e8888.e1.loss.json",
            "log/n#/#.e#.loss.json",
        ),
    ] {
        assert_eq!(key_shape(key), shape);
    }
}
