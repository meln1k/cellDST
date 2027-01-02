//! moonpool's kills, read back from its timeline. The cores' facts reach the
//! checks directly, through each process's `Watch`; the test below keeps the
//! `celld::core_audit` events operators read in step with them.

use moonpool_sim::{TraceQuery, SIM_FAULT_EVENT_NAME};
use std::cell::Cell;

/// How far moonpool's kills have been read.
#[derive(Default)]
pub(super) struct Kills(Cell<usize>);

impl Kills {
    /// moonpool's kills since the last call: the address of each, why
    /// (`crash`, `crash_and_wipe`, `kill_keep_cache`, ...), and when.
    pub(super) fn since(&self, trace: &dyn TraceQuery) -> Vec<(String, String, u64)> {
        (trace.since(SIM_FAULT_EVENT_NAME, &self.0).iter())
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

/// How far moonpool's other fault events have been read.
#[derive(Default)]
pub(super) struct SimFaults(Cell<usize>);

impl SimFaults {
    /// The kind of each fault event moonpool injected since the last call,
    /// but a kill ([`Kills`] reads those): a clog, a partition, a storage
    /// fault, a graceful shutdown.
    pub(super) fn since(&self, trace: &dyn TraceQuery) -> Vec<String> {
        (trace.since(SIM_FAULT_EVENT_NAME, &self.0).iter())
            .filter_map(|event| event.str("kind"))
            .filter(|kind| *kind != "process_force_kill")
            .map(str::to_string)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::coverage::PHASES;
    use crate::core_audit::{emit, Applied, Fact, LeaseCasOutcome, EFFECTS, EVENTS, NAMES, TIMERS};
    use celld_logic::Probe;
    use moonpool_sim::{SimulationLayer, TraceEvent, TraceQuery};
    use std::cell::Cell;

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
            "core_cas_node_lease" => Fact::CasNodeLease {
                op: event.u64("op")?,
            },
            "core_node_lease_cas_completed" => Fact::NodeLeaseCasCompleted {
                op: event.u64("op")?,
                outcome: match event.str("outcome")? {
                    "rejected" => LeaseCasOutcome::Rejected,
                    "not-committed" => LeaseCasOutcome::NotCommitted,
                    "ambiguous" => LeaseCasOutcome::Ambiguous,
                    applied => LeaseCasOutcome::Applied {
                        etag: applied.strip_prefix("applied ")?.to_string(),
                    },
                },
            },
            "core_cancel_cell_activity" => Fact::CancelCellActivity {
                cell: text("cell")?,
                with_requests: event.bool("with_requests")?,
            },
            "core_stop_runtime" => Fact::StopRuntime {
                cell: text("cell")?,
                epoch: event.u64("epoch")?,
                reset: event.bool("reset")?,
            },
            "core_event" => {
                let names = |key, known: &[&'static str]| -> Option<Vec<&'static str>> {
                    (list(event.str(key)?))
                        .map(|name| named(known, name))
                        .collect()
                };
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
                            let probe = Probe::ALL.iter().find(|known| known.name() == probe)?;
                            Some((*probe, count.parse().ok()?))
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

    /// Every fact the actor emits comes back from the timeline as it was,
    /// in order, and every name in [`NAMES`] carries one.
    #[test]
    fn every_fact_survives_the_timeline() {
        let probe = Probe::ALL[0];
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
            Fact::CasNodeLease { op: 9 },
            Fact::NodeLeaseCasCompleted {
                op: 9,
                outcome: LeaseCasOutcome::Applied {
                    etag: "\"e1\"".into(),
                },
            },
            Fact::NodeLeaseCasCompleted {
                op: 10,
                outcome: LeaseCasOutcome::NotCommitted,
            },
            Fact::CancelCellActivity {
                cell: "app/c5".into(),
                with_requests: true,
            },
            Fact::StopRuntime {
                cell: "app/c6".into(),
                epoch: 7,
                reset: true,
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
