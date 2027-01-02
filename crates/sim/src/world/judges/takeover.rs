//! A dead or departed owner's cells are served elsewhere (`takeover-slow`,
//! `departed-member-held`).

use celld_logic::Epoch;

use super::super::{Time, World};
use crate::checks::Watched;

/// How long past a lease a dead owner's cell may wait to be served
/// elsewhere (`judge_takeovers`): the takeover read, claim, restore and
/// start at sim latency.
const TAKEOVER_SLACK_MS: u64 = 5_000;

/// A cell whose owner died: served elsewhere within a lease of the first
/// request after the owner's lease expired.
pub(in crate::world) struct TakeoverWatch {
    cell: String,
    owner: String,
    epoch: Epoch,
    /// The dead owner's published expiry.
    expires_ms: u64,
    /// The first request after the expiry that reached a live,
    /// authoritative ingress: when, and which ingress.
    first: Option<(Time, usize)>,
}

impl World {
    /// The process on `node` is about to die: every cell the bucket names
    /// it the owner of must be served elsewhere once its lease expires
    /// (`judge_takeovers`). The audit's retirement is the audit's own goal.
    pub(in crate::world) fn watch_takeovers(&mut self, node: usize) {
        let m = &self.machines[node];
        // A machine that left for good is judged; one the audit retired
        // has the audit's goal.
        if m.retired && m.gone_from.is_none() {
            return;
        }
        let Some(lease) = self.store.lease_record(&m.name) else {
            return;
        };
        let expires_ms = lease.expires_ms;
        for cell in &self.cell_names {
            if let Some((Some(owner), epoch)) = self.store.recorded_owner(cell) {
                if owner == m.name {
                    self.takeovers.push(TakeoverWatch {
                        cell: cell.clone(),
                        owner: owner.to_string(),
                        epoch,
                        expires_ms,
                        first: None,
                    });
                }
            }
        }
    }

    /// A request for `cell` reached a live process on `node`: the judges
    /// of departures and takeovers count it if that process is
    /// authoritative.
    pub(in crate::world) fn authoritative_request(&mut self, node: usize, cell: &str) {
        if self.takeovers.is_empty() && self.departures.is_empty() {
            return;
        }
        if !self.machines[node].proc().state.node_authoritative() {
            return;
        }
        self.departed_cell_requested(cell);
        self.takeover_requested(node, cell);
    }

    /// A request for `cell` reached a live, authoritative process on
    /// `node`: if the cell's dead owner's lease has expired on that
    /// ingress's clock, the takeover clock starts.
    fn takeover_requested(&mut self, node: usize, cell: &str) {
        let (t, wall) = (self.t, self.wall(node));
        for watch in self.takeovers.iter_mut().filter(|w| w.cell == cell) {
            if watch.first.is_none() && wall >= watch.expires_ms {
                watch.first = Some((t, node));
            }
        }
    }

    /// `cell` started at `epoch` on `node`: a takeover of a dead owner's
    /// epoch below it is done.
    pub(in crate::world) fn takeover_served(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let name = &self.machines[node].name;
        let t = self.t;
        let mut judged = 0;
        self.takeovers.retain(|w| {
            let served = w.cell == cell && (epoch > w.epoch || *name != w.owner);
            if served && w.first.is_some_and(|(first, _)| first <= t) {
                judged += 1;
            }
            !served
        });
        self.stats.judged.takeovers += judged;
    }

    /// Watched: **a dead owner's cell is served elsewhere** within a lease
    /// and `TAKEOVER_SLACK_MS` of the first request after its lease expired
    /// that reached a live, authoritative ingress; within two leases for a
    /// lost record. Excused: a fault touching the ingress or the bucket in
    /// the window, and in the fleet posture any machine down, which can
    /// hold the dead session's log recovery.
    pub(in crate::world) fn judge_takeovers(&mut self) {
        let (t, ttl) = (self.t, self.config.longest_ttl());
        // A machine that left for good holds a dead session's recovery
        // only until its member fate is decided (`Machine::gone_from`).
        let decided = |m: &super::super::Machine| m.gone_from.is_some_and(|gone| t >= gone);
        let fleet_down = self.config.fleet && self.machines.iter().any(|m| !m.up() && !decided(m));
        let mut hits = Vec::new();
        for (i, watch) in self.takeovers.iter().enumerate() {
            let Some((first, ingress)) = watch.first else {
                continue;
            };
            // In the fleet posture the clock starts no earlier than the
            // departed members' fates are decided.
            let first = match self.config.fleet {
                true => (self.machines.iter())
                    .filter_map(|m| m.gone_from)
                    .fold(first, Time::max),
                false => first,
            };
            let lost = self.store.is_lost(&watch.cell);
            let bound = if lost { 2 * ttl } else { ttl } + TAKEOVER_SLACK_MS;
            if t < first + bound || fleet_down || self.fault_end(ingress, first, t).is_some() {
                continue;
            }
            hits.push((i, ingress, first));
        }
        for (i, ingress, first) in hits.into_iter().rev() {
            let watch = self.takeovers.remove(i);
            self.stats.judged.takeovers += 1;
            let detail = format!(
                "{} of dead {} at epoch {} unserved {} ms after the first request past its \
                 lease reached n{ingress}",
                watch.cell,
                watch.owner,
                watch.epoch,
                t - first
            );
            self.checker
                .watch(t, Watched::TakeoverSlow, watch.cell.clone(), detail);
        }
    }

    /// Watched: **a departed member is released** within the member-fate
    /// bound (`departure_bound_ms`): no record names it for a cell a
    /// request reached the fleet for after its fate was decided, and no
    /// live log's ensemble names it while it ships or has a peer to reopen
    /// with (`log_holds_member`). Excused: a fault elsewhere in the window,
    /// and a lost record.
    pub(in crate::world) fn judge_departure(&mut self, departure: usize) {
        let t = self.t;
        let d = &self.departures[departure];
        let disturbed = (self.fault_spans.iter())
            .any(|(n, from, until)| *n != Some(d.node) && *from <= t && *until >= d.at);
        if disturbed {
            return;
        }
        self.stats.judged.departures += 1;
        let (node, name) = (d.node, self.machines[d.node].name.clone());
        let mut hits = Vec::new();
        for cell in self.cell_names.iter().chain(&self.tail_names) {
            if !d.requested.contains(cell) || self.store.is_lost(cell) {
                continue;
            }
            if let Some((Some(owner), epoch)) = self.store.recorded_owner(cell) {
                if owner == name {
                    hits.push((
                        format!("{name} {cell}"),
                        format!(
                            "{cell}'s record still names {name} at epoch {epoch}, {} ms after \
                             it left for good",
                            t - d.at
                        ),
                    ));
                }
            }
        }
        for leader in (0..self.machines.len()).filter(|&n| n != node) {
            if self.log_holds_member(leader, node) {
                hits.push((
                    format!("{name} ensemble n{leader}"),
                    format!(
                        "n{leader}'s log still names {name} in its ensemble, with a peer to \
                         reopen with, {} ms after it left for good",
                        t - d.at
                    ),
                ));
            }
        }
        for (subject, detail) in hits {
            self.checker
                .watch(t, Watched::DepartedMemberHeld, subject, detail);
        }
    }
}
