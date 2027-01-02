//! When the run's faults and processes came and went, on the simulation's
//! wall clock, for the checks that excuse what a fault explains or judge a
//! bound from a heal. Everything here stays out of the trace: the trace
//! keeps the fault notes' text, and these records only say when.

use std::collections::BTreeMap;

/// What a fault did to a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FaultKind {
    /// The node's process stopped running (`ProcessGate`).
    Pause,
    /// The node reached nothing in the bucket.
    Partition,
    /// The node's wall clock moved by this many milliseconds, for good.
    Step(i64),
    /// The drain extra's operator sent the node SIGTERM.
    Stop,
}

/// One fault the injector drew, from its start to its heal.
#[derive(Clone, Debug)]
pub(super) struct FaultSpan {
    pub(super) kind: FaultKind,
    pub(super) node: String,
    pub(super) start_ms: i64,
    /// When it healed; a step never does, and a stop ends with its process.
    pub(super) end_ms: Option<i64>,
}

impl FaultSpan {
    /// Whether the fault lasted into `[from_ms, to_ms]`.
    pub(super) fn overlaps(&self, from_ms: i64, to_ms: i64) -> bool {
        self.start_ms <= to_ms && self.end_ms.is_none_or(|end| end >= from_ms)
    }
}

/// One process's life: when it booted and when it ended, and how.
#[derive(Clone, Debug)]
pub(super) struct Incarnation {
    pub(super) node: String,
    /// `n0#2`, as `CoreView::process` names it.
    pub(super) process: String,
    pub(super) boot_ms: i64,
    pub(super) end_ms: Option<i64>,
    /// Why it ended: its exit reason, or moonpool's kill cause.
    pub(super) end: String,
}

/// One SIGTERM a process took, and the drain grace it ran with.
#[derive(Clone, Debug)]
pub(super) struct Sigterm {
    pub(super) process: String,
    pub(super) node: String,
    pub(super) at_ms: i64,
    pub(super) grace_ms: u64,
}

/// One owner record a drained process left naming its node as it exited.
#[derive(Clone, Debug)]
pub(super) struct LeftRecord {
    pub(super) cell: String,
    pub(super) node: String,
    pub(super) epoch: u64,
    pub(super) exit_ms: i64,
}

/// A request a client loop sent and has not heard back from.
#[derive(Clone, Debug)]
pub(super) struct Outstanding {
    pub(super) cell: &'static str,
    pub(super) node: String,
    pub(super) since_ms: i64,
}

/// What the run recorded about time, beside its trace.
#[derive(Clone, Debug, Default)]
pub(super) struct Timeline {
    pub(super) faults: Vec<FaultSpan>,
    pub(super) incarnations: Vec<Incarnation>,
    /// moonpool's kills, as (node, cause, at_ms).
    pub(super) kills: Vec<(String, String, i64)>,
    pub(super) sigterms: Vec<Sigterm>,
    pub(super) left: Vec<LeftRecord>,
    /// Each client loop's request in flight, by loop.
    pub(super) outstanding: BTreeMap<usize, Outstanding>,
    /// The node each recorded operation asked first, in `ops` order.
    pub(super) asked: Vec<String>,
    /// The scale extra's nodes that left for good, and when.
    pub(super) departures: Vec<(String, i64)>,
    /// The preserve extra's stops, as each process's stop came to them.
    pub(super) preserves: Vec<PreserveStop>,
    /// The processes that booted with the preserve extra on, and whether
    /// each found a clean-reload marker naming a predecessor generation.
    pub(super) resumed: Vec<(String, bool)>,
}

/// One preserve stop of a process.
#[derive(Clone, Debug)]
pub(super) struct PreserveStop {
    pub(super) process: String,
    pub(super) node: String,
    pub(super) sigterm_ms: i64,
    pub(super) exit_ms: i64,
    pub(super) preserved: super::shutdown::Preserved,
}

impl Timeline {
    /// A fault on `node` begins.
    pub(super) fn begin(&mut self, kind: FaultKind, node: &str, at_ms: i64) {
        let instant = matches!(kind, FaultKind::Step(_));
        self.faults.push(FaultSpan {
            kind,
            node: node.to_string(),
            start_ms: at_ms,
            end_ms: instant.then_some(at_ms),
        });
    }

    /// The open fault of `kind`'s shape on `node` heals at `at_ms`.
    pub(super) fn heal(&mut self, kind: FaultKind, node: &str, at_ms: i64) {
        if let Some(span) = (self.faults.iter_mut().rev())
            .find(|span| span.kind == kind && span.node == node && span.end_ms.is_none())
        {
            span.end_ms = Some(at_ms);
        }
    }

    /// Every pause and partition still open heals at `at_ms`.
    pub(super) fn heal_all(&mut self, at_ms: i64) {
        for span in &mut self.faults {
            if matches!(span.kind, FaultKind::Pause | FaultKind::Partition) {
                span.end_ms.get_or_insert(at_ms);
            }
        }
    }

    /// `process` of `node` ends at `at_ms`, for `why`, unless it already
    /// ended.
    pub(super) fn end(&mut self, process: &str, at_ms: i64, why: &str) {
        if let Some(life) = (self.incarnations.iter_mut())
            .find(|life| life.process == process && life.end_ms.is_none())
        {
            life.end_ms = Some(at_ms);
            life.end = why.to_string();
        }
    }

    /// moonpool killed `node` at `at_ms` for `cause`: the process alive on
    /// it then ends, unless it exited first.
    pub(super) fn killed(&mut self, node: &str, cause: &str, at_ms: i64) {
        self.kills
            .push((node.to_string(), cause.to_string(), at_ms));
        if let Some(life) = (self.incarnations.iter_mut().rev())
            .find(|life| life.node == node && life.boot_ms <= at_ms)
        {
            if life.end_ms.is_none_or(|end| end > at_ms) {
                life.end_ms = Some(at_ms);
                life.end = cause.to_string();
            }
        }
    }

    /// The sum of `node`'s backward steps in `(after_ms, until_ms]`, as a
    /// positive number of milliseconds.
    pub(super) fn steps_back(&self, node: &str, after_ms: i64, until_ms: i64) -> i64 {
        (self.faults.iter())
            .filter(|span| span.node == node && span.start_ms > after_ms)
            .filter(|span| span.start_ms <= until_ms)
            .map(|span| match span.kind {
                FaultKind::Step(ms) if ms < 0 => -ms,
                _ => 0,
            })
            .sum()
    }

    /// `node`'s wall-clock offset at `at_ms`: every step up to then.
    pub(super) fn offset_at(&self, node: &str, at_ms: i64) -> i64 {
        (self.faults.iter())
            .filter(|span| span.node == node && span.start_ms <= at_ms)
            .map(|span| match span.kind {
                FaultKind::Step(ms) => ms,
                _ => 0,
            })
            .sum()
    }

    /// Whether a pause or a partition of `node` lasted into `[from, to]`.
    pub(super) fn cut_off(&self, node: &str, from_ms: i64, to_ms: i64) -> bool {
        (self.faults.iter()).any(|span| {
            span.node == node
                && matches!(span.kind, FaultKind::Pause | FaultKind::Partition)
                && span.overlaps(from_ms, to_ms)
        })
    }

    /// Whether `node` was down, killed or between processes, in `[from, to]`.
    pub(super) fn down(&self, node: &str, from_ms: i64, to_ms: i64) -> bool {
        let lives: Vec<&Incarnation> = (self.incarnations.iter())
            .filter(|life| life.node == node)
            .collect();
        let ended = lives.iter().any(|life| {
            life.end_ms
                .is_some_and(|end| from_ms <= end && end <= to_ms)
        });
        let alive = |at: i64| {
            lives
                .iter()
                .any(|life| life.boot_ms <= at && life.end_ms.is_none_or(|end| at < end))
        };
        ended || !alive(from_ms) || !alive(to_ms)
    }

    /// Whether a fault of `node`'s own explains a late or slow act of it
    /// in `[from_ms, to_ms]`: a pause or a partition, a SIGTERM, a crash or
    /// a restart, or a forward step of its wall clock after `from_ms`,
    /// which moves its reading past a margin without the act running late.
    pub(super) fn excuses(&self, node: &str, from_ms: i64, to_ms: i64) -> bool {
        let stepped_forward = (self.faults.iter()).any(|span| {
            span.node == node
                && (span.start_ms > from_ms && span.start_ms <= to_ms)
                && matches!(span.kind, FaultKind::Step(ms) if ms > 0)
        });
        stepped_forward
            || self.cut_off(node, from_ms, to_ms)
            || self.stopping(node, from_ms, to_ms)
            || self.down(node, from_ms, to_ms)
    }

    /// Whether `node` took SIGTERM at or before `to_ms`, in the process
    /// alive at `from_ms`.
    pub(super) fn stopping(&self, node: &str, from_ms: i64, to_ms: i64) -> bool {
        (self.faults.iter()).any(|span| {
            span.node == node && span.kind == FaultKind::Stop && span.overlaps(from_ms, to_ms)
        }) || (self.sigterms.iter()).any(|term| {
            term.node == node && term.at_ms <= to_ms && {
                let life = (self.incarnations.iter()).find(|life| life.process == term.process);
                life.is_some_and(|life| life.end_ms.is_none_or(|end| end >= from_ms))
            }
        })
    }
}
