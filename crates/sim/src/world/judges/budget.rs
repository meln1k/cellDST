//! A quiet fleet's bucket calls stay within budget (`bucket-ops-over-
//! budget`).

use celld_logic::Effect;

use super::super::{Time, World};
use crate::checks::Watched;

/// The background record reads a core has issued (`refresh_ownership`).
fn refreshes(state: &celld_logic::State) -> u64 {
    (state.probes())
        .find(|(probe, _)| *probe == celld_logic::Probe::OwnershipRefreshIssued)
        .map_or(0, |(_, times)| times)
}

/// What a process had done when its quiet window began
/// (`judge_bucket_budget`).
#[derive(Clone, Copy)]
pub(in crate::world) struct QuietMark {
    at: Time,
    refreshes: u64,
    lease_writes: u64,
    nudges: u64,
}

impl World {
    /// A process takes `effect`: count what the bucket budget judges.
    pub(in crate::world) fn count_bucket_work(&mut self, node: usize, effect: &Effect) {
        let watch = &mut self.machines[node].proc_mut().watch;
        match effect {
            Effect::CasNodeLease { .. } => watch.lease_writes += 1,
            Effect::VerifyOwnership { cell, .. }
                if watch.quiet.is_some() && !watch.quiet_cells.contains(cell) =>
            {
                watch.quiet_cells.insert(cell.clone());
            }
            _ => {}
        }
    }

    /// Watched: **a quiet fleet's bucket calls stay within budget**
    /// (`docs/guarantees.md`): over a quiet window of at least three
    /// leases, a process renews its lease a third of a lease apart, and
    /// once more per nudge it was sent, and reads each resident cell's
    /// record in the background about once per renewal: at most three per
    /// lease. The cells it read any record of in the window bound how many
    /// were resident at a renewal. Marked at each load sample once the fleet
    /// settled, judged when the probe starts.
    pub(in crate::world) fn mark_quiet(&mut self, node: usize) {
        if !self.settled() {
            return;
        }
        let t = self.t;
        let p = self.machines[node].proc_mut();
        let refreshes = refreshes(&p.state);
        let watch = &mut p.watch;
        if watch.quiet.is_none() {
            watch.quiet = Some(QuietMark {
                at: t,
                refreshes,
                lease_writes: watch.lease_writes,
                nudges: watch.nudges,
            });
        }
    }

    /// The probe starts: judge every process's quiet window
    /// (`mark_quiet`).
    pub(in crate::world) fn judge_bucket_budget(&mut self) {
        let t = self.t;
        for node in 0..self.machines.len() {
            // Each node renews on its own lease.
            let ttl = self.config.ttl_of(node);
            let Some(p) = self.machines[node].proc.as_ref() else {
                continue;
            };
            let Some(mark) = p.watch.quiet else {
                continue;
            };
            let window = t - mark.at;
            if window < 3 * ttl {
                continue;
            }
            let leases = window / ttl + 1;
            let nudges = p.watch.nudges - mark.nudges;
            let writes = p.watch.lease_writes - mark.lease_writes;
            let reads = refreshes(&p.state) - mark.refreshes;
            let residents = p.watch.quiet_cells.len() as u64;
            let write_budget = 3 * leases + nudges + 2;
            let read_budget = residents * (write_budget + 1);
            let who = self.who(node);
            self.stats.judged.quiet_windows += 1;
            if writes > write_budget || reads > read_budget {
                let detail = format!(
                    "{who} made {writes} lease writes (budget {write_budget}) and {reads} \
                     background record reads (budget {read_budget}) in a quiet window of {window} \
                     ms, with {nudges} nudges, reading {residents} cells"
                );
                self.checker
                    .watch(t, Watched::BucketOpsOverBudget, who, detail);
            }
        }
    }
}
