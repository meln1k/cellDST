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
//! - **bucket**: each kind of change the bucket applied, by operation and
//!   the shape of its key. This class is open: it has no list of the kinds
//!   there could be, so it has no never-reached line.
//!
//! Counting draws nothing and records nothing in the trace, so it changes
//! no run.

use celld_logic::{Effect, Event, Probe, State, Timer};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// The names of an enum's variants, and the name of a value's variant.
/// The match is exhaustive, so a new variant stops the build until it is
/// listed, and a listed one is reported when no run reaches it.
macro_rules! variant_names {
    ($all:ident, $name:ident, $ty:ident: $($variant:ident)*) => {
        const $all: &[&str] = &[$(stringify!($variant),)*];

        fn $name(value: &$ty) -> &'static str {
            match value {
                $($ty::$variant { .. } => stringify!($variant),)*
            }
        }
    };
}

variant_names!(EFFECTS, effect_name, Effect:
    EvictionAdmission EvictionFinished ScheduleTimer ReadSelfNodeLease CasNodeLease
    ReadLocalCells ReadOwner RepairOwner ReadNodeLease RecoverNodeLog ReadCapacityPeers
    CasOwner ReconcileWakeEntry ReleaseOwner AdoptReleased CancelCellActivity Restore StartRuntime
    Publish EnsureDurable AwaitDurable VerifyOwnership StopRuntime AbandonEvictionStop
    FireAlarm Complete Release CompleteWorker CloseWebSocket Halt
);

variant_names!(EVENTS, event_name, Event:
    StartNodeLease SelfNodeLeaseRead NodeLeaseCasCompleted LocalCellsRead TimerFired Request
    RequestAt CapacityRequestAt HandoffRequestAt WebSocketRequestAt GateRequestAt
    WorkerRequest BeginPreserve Cancel ActivityFinished Output OutputAt DurableReached
    OwnershipVerified WebSocketOpened WebSocketClosed AlarmObserved AlarmFinished WakeHint
    WakeHintAt OwnerRead OwnerLost OwnerRepaired NodeLogRecovered NudgeNodeLease NodeLeaseRead
    CapacityPeersRead OwnerCasCompleted OwnerReleased SuccessorAdopted RestoreCompleted RuntimeStarted
    GenerationChanged Published DurabilityChecked RuntimeStopped RuntimeStopFailed
    RuntimeStopCancelled Evict EvictRequested LoadSampled HeapsCondemned InvalidateRemote NodeFenced
    ReleaseAll Rebalance
);

variant_names!(TIMERS, timer_name, Timer:
    NodeLeaseRenew NodeLeaseFence CellAlarm OperationDeadline QueuedActivation
    OwnerLogRecoveryRetry DrainGrace
);

/// Every name `State::phase_census` can give. The core does not export the
/// list, so [`Tally::observe`] panics on a name that is not here.
const PHASES: &[&str] = &[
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

/// The endpoints a peer's router serves (`peers.rs`).
const PEER_REQUESTS: &[&str] = &[
    "/peer/log/append",
    "/peer/log/seal",
    "/peer/log/tail",
    "/peer/handoff",
];

/// Every class with a closed list of names, in report order.
fn closed_classes() -> [(&'static str, Vec<&'static str>); 7] {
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

    /// Count one event the core applied, the effects it returned, and the
    /// state it left.
    pub(super) fn observe(&mut self, state: &State, event: &Event, effects: &[Effect]) {
        self.count("event", event_name(event));
        if let Event::TimerFired { timer, .. } = event {
            self.count("timer-fired", timer_name(timer));
        }
        for effect in effects {
            self.count("effect", effect_name(effect));
            if let Effect::ScheduleTimer { timer, .. } = effect {
                self.count("timer-scheduled", timer_name(timer));
            }
        }
        for (phase, _) in state.phase_census() {
            assert!(PHASES.contains(&phase), "phase {phase} is not in PHASES");
            self.count("phase", phase);
        }
        self.probes.clear();
        self.probes.extend(state.probes().map(|(_, times)| times));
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
