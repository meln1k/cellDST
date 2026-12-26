//! Each process's core, as moonpool's timeline has it: the `core_audit`
//! events the actor emits, read back into the facts the checks judge.

use super::core_view::CoreView;
use super::coverage::probe_names;
use super::coverage::PHASES;
use crate::core_audit::{Applied, Fact, EFFECTS, EVENTS, NAMES, TIMERS};
use crate::sim::moonpool::clock::WALL_EPOCH_MS;
use celld_logic::Probe;
use moonpool_sim::{TraceEvent, TraceQuery, SIM_FAULT_EVENT_NAME};
use std::cell::Cell;
use std::collections::BTreeMap;

/// The event moonpool's hint sink logs, in the struck process, when a
/// `hint!` reboots it.
const HINT_STRUCK: &str = "hint: rebooting the process at its own hint";

/// What has been read of the run's audit, and whose core each address runs.
pub(super) struct Audit {
    /// One cursor per name in [`NAMES`].
    cursors: Vec<Cell<usize>>,
    /// The view of the process that booted at each address last.
    views: BTreeMap<String, CoreView>,
    /// How far moonpool's own faults have been read.
    faults: Cell<usize>,
    /// How far moonpool's hint strikes have been read.
    hints: Cell<usize>,
    /// Whether core facts arrive directly from the process's domain
    /// ([`crate::asyncrt::AuditHook`]) instead of the moonpool timeline.
    pub(super) direct: bool,
}

impl Default for Audit {
    fn default() -> Self {
        Self {
            cursors: NAMES.iter().map(|_| Cell::new(0)).collect(),
            views: BTreeMap::new(),
            faults: Cell::new(0),
            hints: Cell::new(0),
            direct: false,
        }
    }
}

impl Audit {
    /// A process booted at `ip`: what its predecessor emitted goes to the
    /// predecessor, and what it emits to `view`.
    pub(super) fn boot(&mut self, trace: &dyn TraceQuery, ip: &str, view: CoreView) {
        self.catch_up(trace);
        self.views.insert(ip.to_string(), view);
    }

    /// Apply every audit event captured since the last call, in the order
    /// the cores emitted them.
    pub(super) fn catch_up(&mut self, trace: &dyn TraceQuery) {
        let events: Vec<TraceEvent> = if self.direct {
            Vec::new()
        } else {
            let mut events: Vec<TraceEvent> = (NAMES.iter().zip(&self.cursors))
                .flat_map(|(name, cursor)| trace.since(name, cursor))
                .collect();
            events.sort_by_key(|event| event.seq);
            events
        };
        if !self.direct {
            for strike in trace.since(HINT_STRUCK, &self.hints) {
                let view = (self.views.get(&strike.source))
                    .unwrap_or_else(|| panic!("a hint strike in no process: {strike:?}"));
                let label = strike.str("label").expect("a hint strike names its label");
                view.tally.lock().unwrap().hint(label);
            }
        }
        for event in events {
            let view = (self.views.get(&event.source))
                .unwrap_or_else(|| panic!("an audit event from no process: {event:?}"));
            let fact =
                parse(&event).unwrap_or_else(|| panic!("an unreadable audit event: {event:?}"));
            view.apply(&fact, WALL_EPOCH_MS + event.time_ms as i64);
        }
    }
}

impl Audit {
    /// moonpool's kills since the last call: the address of each, why
    /// (`crash`, `crash_and_wipe`, `kill_keep_cache`, ...), and when.
    pub(super) fn kills(&self, trace: &dyn TraceQuery) -> Vec<(String, String, u64)> {
        (trace.since(SIM_FAULT_EVENT_NAME, &self.faults).iter())
            .filter(|event| event.str("kind") == Some("process_force_kill"))
            .filter_map(|event| {
                Some((
                    event.str("ip")?.to_string(),
                    event.str("cause")?.to_string(),
                    event.time_ms,
                ))
            })
            .collect()
    }
}

/// The fact `event` carries, as `core_audit::emit` wrote it.
fn parse(event: &TraceEvent) -> Option<Fact> {
    let text = |key| event.str(key).map(str::to_string);
    Some(match event.name.as_str() {
        "core_release_all" => Fact::ReleaseAll,
        "core_successor_adopted" => Fact::SuccessorAdopted {
            op: event.u64("op")?,
            node: text("node")?,
            epoch: event.u64("epoch")?,
        },
        "core_adopt_released" => Fact::AdoptReleased {
            op: event.u64("op")?,
            cell: text("cell")?,
            released_epoch: event.u64("released_epoch")?,
        },
        "core_cas_owner" => Fact::CasOwner {
            cell: text("cell")?,
            epoch: event.u64("epoch")?,
            takeover: event.bool("takeover")?,
            absent: event.bool("absent")?,
            guard: text("guard")?,
        },
        "core_read_owner" => Fact::ReadOwner {
            cell: text("cell")?,
        },
        "core_start_runtime" => Fact::StartRuntime {
            cell: text("cell")?,
            epoch: event.u64("epoch")?,
            in_place: event.bool("in_place")?,
        },
        "core_event" => {
            let names = |key, known: &[&'static str]| -> Option<Vec<&'static str>> {
                (list(event.str(key)?))
                    .map(|name| named(known, name))
                    .collect()
            };
            let probes = probe_names();
            Fact::Applied(Applied {
                event: named(EVENTS, event.str("event")?)?,
                timer: match event.str("timer")? {
                    "" => None,
                    timer => Some(named(TIMERS, timer)?),
                },
                effects: names("effects", EFFECTS)?,
                timers: names("timers", TIMERS)?,
                cells: (list(event.str("cells")?))
                    .map(|pair| {
                        let (cell, phase) = pair.rsplit_once('=')?;
                        Some((cell.to_string(), named(PHASES, phase)?))
                    })
                    .collect::<Option<_>>()?,
                probes: (list(event.str("probes")?))
                    .map(|pair| {
                        let (probe, count) = pair.rsplit_once('=')?;
                        Some((named(probes, probe)?, count.parse().ok()?))
                    })
                    .collect::<Option<_>>()?,
                detail: text("detail")?,
            })
        }
        _ => return None,
    })
}

/// The items of a comma-separated list.
fn list(text: &str) -> impl Iterator<Item = &str> {
    text.split(',').filter(|item| !item.is_empty())
}

/// `name` from `known`, which outlives the run.
fn named(known: &[&'static str], name: &str) -> Option<&'static str> {
    known.iter().copied().find(|known| *known == name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core_audit::emit;
    use moonpool_sim::SimulationLayer;

    /// Every fact the actor emits comes back from the timeline as it was,
    /// in order, and every name in [`NAMES`] carries one.
    #[test]
    fn every_fact_survives_the_timeline() {
        let probe = Probe::ALL[0].name();
        let facts = vec![
            Fact::ReleaseAll,
            Fact::SuccessorAdopted {
                op: 7,
                node: "n2".into(),
                epoch: 3,
            },
            Fact::AdoptReleased {
                op: 8,
                cell: "app/c=1".into(),
                released_epoch: 4,
            },
            Fact::CasOwner {
                cell: "app/c2".into(),
                epoch: 5,
                takeover: true,
                absent: false,
                guard: "Match(\"t\")".into(),
            },
            Fact::ReadOwner {
                cell: "app/c3".into(),
            },
            Fact::StartRuntime {
                cell: "app/c4".into(),
                epoch: 6,
                in_place: true,
            },
            Fact::Applied(Applied {
                event: "TimerFired",
                timer: Some(TIMERS[2]),
                effects: vec![EFFECTS[2], EFFECTS[10]],
                timers: vec![TIMERS[2]],
                cells: vec![("app/c=1".into(), PHASES[1]), ("app/c2".into(), PHASES[0])],
                probes: vec![(probe, 3)],
                detail: "TimerFired { a: [1, 2], b: x=y } => []".into(),
            }),
            Fact::Applied(Applied {
                event: "ReleaseAll",
                timer: None,
                effects: vec![],
                timers: vec![],
                cells: vec![],
                probes: vec![],
                detail: String::new(),
            }),
        ];
        let (handle, _guard) = SimulationLayer::new().install();
        tracing::info_span!("process", ip = "10.0.0.1").in_scope(|| emit(&facts));

        let mut events: Vec<TraceEvent> = (NAMES.iter())
            .flat_map(|name| {
                let read = handle.since(name, &Cell::new(0));
                assert!(!read.is_empty(), "no fact emits {name}");
                read
            })
            .collect();
        events.sort_by_key(|event| event.seq);
        let read: Vec<Fact> = (events.iter())
            .map(|event| parse(event).unwrap_or_else(|| panic!("unreadable: {event:?}")))
            .collect();
        assert_eq!(read, facts);
    }
}
