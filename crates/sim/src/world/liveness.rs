//! The end of a run: does the fleet still work once the faults are gone?
//!
//! Safety checks run all along. They pass trivially for a fleet that
//! refuses everything, so a run ends with two liveness phases:
//!
//! 1. **Probe.** The workload stops, every fault has healed and every
//!    restart it caused has happened, and every cell must take a write
//!    within `PROBE_WINDOW_MS`.
//! 2. **Audit.** Every machine retires: its process dies and never comes
//!    back, so nothing on its disk can help. One fresh node joins and must
//!    serve every cell, restoring it from the bucket alone.
//!    It can only take a cell over once its old owner's lease has expired,
//!    so its window is a few lease lifetimes longer. Each of those restores
//!    is also checked for lost writes, like any other.
//!
//! A phase is a set of goals: one per cell, retried until it is served or
//! its deadline passes. A goal that is never served is a violation.

use super::bucket::STORE_TIMEOUT_MS;
use super::{Item, Machine, Time, World};

/// How long every cell has to take a write once the probe starts.
pub(super) const PROBE_WINDOW_MS: u64 = 30_000;

/// How long past the workload's end the probe waits at most for the
/// many-cells tail's reads to settle.
const TAIL_DRAIN_MAX_MS: u64 = 120_000;

/// The most lease lifetimes the supervisor waits to restart a process a
/// fault killed (`schedule_restart`).
pub(super) const RESTART_LEASES_MAX: u64 = 3;

/// When the fleet settles at the latest, as `World::settled_from` reckons
/// it for a run whose chaos ends at `chaos_ms`: a bucket call lost before
/// then, waited out for a whole timeout, or a restart the chaos caused, up
/// to `RESTART_LEASES_MAX` of the longest lease, `ttl_ms`, after it.
pub(crate) fn latest_settle_ms(chaos_ms: u64, ttl_ms: u64) -> u64 {
    chaos_ms + STORE_TIMEOUT_MS.max(RESTART_LEASES_MAX * ttl_ms)
}

/// One thing the fleet must manage before a deadline.
pub(super) struct Goal {
    phase: &'static str,
    cell: String,
    write: bool,
    /// The one node to send to, or `None` for any node that is up.
    ingress: Option<usize>,
    deadline: Time,
    served: bool,
}

impl World {
    /// The probe comes once the workload ends; each phase schedules the
    /// next when it begins.
    pub(super) fn start_liveness(&mut self) {
        self.after(self.config.run_ms(), Item::Probe);
    }

    /// A fault, or the restart that follows it, still disturbs the fleet
    /// until `until`: the probe must not start before then.
    pub(super) fn disturbed_until(&mut self, until: Time) {
        self.quiet_from = self.quiet_from.max(until);
    }

    /// Whether nothing a fault started can still be under way: the faults,
    /// the restarts they caused, and a bucket call lost before the chaos
    /// ended, which its caller waits out for a whole timeout. The watched
    /// properties that need a quiet fleet judge only after this.
    pub(super) fn settled(&self) -> bool {
        self.t >= self.settled_from()
    }

    /// The instant `settled` turns true, as far as the faults so far tell.
    pub(super) fn settled_from(&self) -> Time {
        self.quiet_from.max(self.config.chaos_ms + STORE_TIMEOUT_MS)
    }

    /// Whether a read of a tail cell (`Extra::ManyCells`) has not settled
    /// yet, for at most `TAIL_DRAIN_MAX_MS` after the workload ends. A
    /// fleet with one activation slot per node drains a backlog of tail
    /// reads for longer than the tail stops before the end (swarm 4951).
    fn tail_in_flight(&self) -> bool {
        self.config.extras.many_cells.is_some()
            && self.t < self.config.run_ms() + TAIL_DRAIN_MAX_MS
            && self
                .ops
                .values()
                .any(|op| self.tail_names.contains(&op.cell))
    }

    fn audit_window(&self) -> u64 {
        4 * self.config.longest_ttl() + PROBE_WINDOW_MS
    }

    pub(super) fn probe(&mut self) {
        if self.t < self.quiet_from {
            // A late pause, partition or restart is still under way. What
            // the fleet does before it ends is the fault's doing.
            self.after(self.quiet_from - self.t, Item::Probe);
            return;
        }
        if self.tail_in_flight() {
            // The many-cells tail's last reads still queue, bounce and
            // retry behind each other: a probe cell would wait behind the
            // workload, not the fleet.
            self.after(1_000, Item::Probe);
            return;
        }
        self.judge_bucket_budget();
        self.note(|| "probe: every cell must take a write".into());
        let mut window = PROBE_WINDOW_MS;
        for cell in 0..self.config.cells {
            // A lost record is held for a lease from the read that first
            // finds it, and a dead owner's lease runs out within one too.
            let lost = self.store.is_lost(&format!("c{cell}"));
            let cell_window = PROBE_WINDOW_MS + if lost { self.config.longest_ttl() } else { 0 };
            window = window.max(cell_window);
            self.add_goal("probe", cell, true, None, self.t + cell_window);
        }
        self.after(window, Item::Audit);
    }

    pub(super) fn audit(&mut self) {
        // The probe is over: every alarm due well before now has fired.
        self.judge_alarms(false);
        self.note(|| "audit: the fleet dies; a fresh node restores every cell".into());
        for node in 0..self.machines.len() {
            self.machines[node].retired = true;
            self.crash(node, false);
        }
        let node = self.machines.len();
        self.machines.push(Machine::new(node, 0));
        self.restart(node);
        let deadline = self.t + self.audit_window();
        for cell in 0..self.config.cells {
            self.add_goal("audit", cell, false, Some(node), deadline);
        }
        self.after(self.audit_window(), Item::End);
    }

    fn add_goal(
        &mut self,
        phase: &'static str,
        cell: usize,
        write: bool,
        ingress: Option<usize>,
        deadline: Time,
    ) {
        let goal = self.goals.len();
        self.goals.push(Goal {
            phase,
            cell: format!("c{cell}"),
            write,
            ingress,
            deadline,
            served: false,
        });
        let delay = self.work_rng.range(1, 100);
        self.after(delay, Item::GoalSend { goal });
    }

    /// One attempt at a goal.
    pub(super) fn goal_send(&mut self, goal: usize) {
        let g = &self.goals[goal];
        if g.served {
            return;
        }
        let (cell, write, ingress) = (g.cell.clone(), g.write, g.ingress);
        let ingress = match ingress {
            Some(node) => self.machines[node].up().then_some(node),
            None => self.pick_ingress(),
        };
        self.send(cell, write, ingress, Some(goal));
    }

    /// An attempt at a goal finished. A failed one is tried again, a little
    /// later, until the deadline.
    pub(super) fn goal_settled(&mut self, goal: usize, served: bool) {
        let g = &mut self.goals[goal];
        if served {
            g.served = true;
        } else if self.t < g.deadline {
            let delay = self.work_rng.range(200, 500);
            self.after(delay, Item::GoalSend { goal });
        }
    }

    /// Every goal that was never served is a violation.
    pub(super) fn judge_goals(&mut self) {
        for g in &self.goals {
            if !g.served {
                self.checker.unserved(g.deadline, g.phase, &g.cell);
            }
        }
    }
}
