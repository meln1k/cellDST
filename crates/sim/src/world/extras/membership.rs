//! Nodes that leave for good, and nodes that join (`departed-member-held`).

use std::collections::BTreeSet;

use super::super::shutdown::{Mode, ShutdownWork};
use super::super::{Item, Machine, Time, Work, World};
use crate::departure_bound_ms;

/// A node that left for good, while its departure is judged.
pub(in crate::world) struct Departure {
    pub(in crate::world) node: usize,
    pub(in crate::world) at: Time,
    /// When the fleet takes its member fate as decided.
    gone: Time,
    /// Cells a request reached a live, authoritative ingress for after
    /// that.
    pub(in crate::world) requested: BTreeSet<String>,
}

impl World {
    /// A node leaves for good once the fleet has settled: its process
    /// crashes, or drains and exits, and no supervisor starts it again.
    pub(in crate::world) fn depart(&mut self) {
        let after = self.config.extras.scale_in.expect("scale-in").after_ms;
        if !self.calm_for(after, Item::Depart) {
            return;
        }
        if self.t >= self.config.run_ms() {
            // The fleet settled too late for it: the departure would fall
            // in the probe, and a crashed node's recovery claims hold its
            // log for longer than the probe waits (swarm 208).
            return;
        }
        let up: Vec<usize> = (0..self.machines.len())
            .filter(|&n| {
                let m = &self.machines[n];
                m.up() && !m.retired && m.proc().shutdown.is_none()
            })
            .collect();
        // Someone must stay, and someone who can keep a lease: the
        // slow-mono node cannot (swarm 4434). Without a slow-mono node
        // this keeps every node up.
        let slow = self.config.extras.slow_mono.map(|slow| slow.node);
        let up: Vec<usize> = (up.iter().copied())
            .filter(|&n| up.iter().any(|&o| o != n && Some(o) != slow))
            .collect();
        if up.is_empty() {
            return;
        }
        let r = &mut self.extra_rngs.scale_in;
        let node = *r.pick(&up).unwrap();
        let drain = r.chance(0.5);
        let ttl = self.config.ttl_of(node);
        let gone = self.t + ttl + (3 * ttl).max(20_000);
        let m = &mut self.machines[node];
        m.retired = true;
        m.gone_from = Some(gone);
        self.stats.departures += 1;
        let how = if drain {
            "drains and leaves"
        } else {
            "crashes and leaves"
        };
        self.note(|| format!("n{node} {how} for good; its fate is decided at {gone}"));
        // Whatever touches it from now on is excused by its absence.
        self.fault_span(Some(node), Time::MAX);
        match drain {
            true => {
                let work = Work::Shutdown(ShutdownWork::Begin(Mode::Drain));
                self.work(node, 0, work);
            }
            false => self.crash(node, false),
        }
        self.departures.push(Departure {
            node,
            at: self.t,
            gone,
            requested: BTreeSet::new(),
        });
        let departure = self.departures.len() - 1;
        self.after(departure_bound_ms(ttl), Item::DepartureJudged { departure });
    }

    /// A request for `cell` reached a live, authoritative ingress.
    pub(in crate::world) fn departed_cell_requested(&mut self, cell: &str) {
        let t = self.t;
        for departure in self.departures.iter_mut().filter(|d| t >= d.gone) {
            departure.requested.insert(cell.to_string());
        }
    }

    /// A node with a name the fleet has not seen joins.
    pub(in crate::world) fn join_fleet(&mut self) {
        let node = self.machines.len();
        let skew = self.config.faults.max_skew_ms;
        let offset = self.extra_rngs.scale_out.range(0, 2 * skew) as i64 - skew as i64;
        self.machines.push(Machine::new(node, offset));
        self.stats.joins += 1;
        self.note(|| format!("n{node} joins the fleet"));
        self.restart(node);
    }
}
