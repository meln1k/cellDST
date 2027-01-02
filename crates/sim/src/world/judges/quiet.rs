//! A healthy fleet fails no request (`quiet-failure`).

use celld_logic::RequestError;

use super::super::{World, LOAD_SAMPLE_MS, OPERATION_DEADLINE_MS};
use crate::checks::Watched;

impl World {
    /// Watched: **a healthy fleet fails no request** (`quiet-failure`). A
    /// request sent in the quiet window that the core refuses with a
    /// failure kind is a hit unless: a fault (a crash, pause, partition,
    /// disk, surge or bucket fault, or a departure) touched its ingress,
    /// the refusing node, the cell's owner or the bucket since it was sent;
    /// an operator act reached one of them within an operation deadline
    /// before, or one is shutting down; the cell's open database there has
    /// a bad sector; its record is lost (`Faults::lost_records`, held a
    /// lease before a repair); in the fleet posture, a fault touched any
    /// machine, which may follow the logs a restore folds; two live
    /// machines' wall clocks are a third of the shortest lease apart, which
    /// lets a peer take a live owner's cell; or, for
    /// `CapacityExhausted`, the refusing node was
    /// full or shedding at a load sample since the request was sent, as a
    /// request waiting for capacity is (an approximation: a request that
    /// waited for an activation permit on a node full at some sample is
    /// excused too).
    pub(in crate::world) fn judge_quiet_failure(
        &mut self,
        node: usize,
        op: u64,
        error: RequestError,
    ) {
        let judged = matches!(
            error,
            RequestError::NodeUnavailable
                | RequestError::ResolveFailed
                | RequestError::AcquireFailed
                | RequestError::RestoreFailed
                | RequestError::RuntimeFailed
                | RequestError::PublishFailed
                | RequestError::CapacityExhausted
                | RequestError::DurabilityUnproven
        );
        let Some((ingress, cell, sent_at)) = self.op_quiet(op) else {
            return;
        };
        if !judged || !self.quiet_sent(sent_at) {
            return;
        }
        let t = self.t;
        let owner = match self.store.recorded_owner(&cell) {
            Some((Some(owner), _)) => self.machines.iter().position(|m| m.name == owner),
            _ => None,
        };
        // In the fleet posture any machine may follow the logs a restore
        // folds, so a fault on any of them counts.
        let involved: Vec<usize> = match self.config.fleet {
            true => (0..self.machines.len()).collect(),
            false => [Some(node), Some(ingress), owner]
                .into_iter()
                .flatten()
                .collect(),
        };
        let faulted = involved
            .iter()
            .any(|&n| self.fault_end(n, sent_at, t).is_some());
        let operated = involved.iter().any(|&n| {
            let acted = self.operator_acts.get(&n);
            acted.is_some_and(|at| at + OPERATION_DEADLINE_MS >= sent_at)
                || (self.machines[n].proc.as_ref()).is_some_and(|p| p.shutdown.is_some())
        });
        let p = self.machines[node].proc();
        let sector = (p.replicas.iter()).any(|((c, _), r)| *c == cell && r.bad_sector.is_some());
        // Waiting for capacity: the refusing node was full at a sample
        // since the request was sent.
        let full = error == RequestError::CapacityExhausted
            && p.watch
                .last_full
                .is_some_and(|at| at + LOAD_SAMPLE_MS >= sent_at);
        // Clocks a step or skew left apart by the ownership margin of the
        // shortest lease, as after the chaos they stay: a peer may take a
        // live owner's cell.
        let offsets = (self.machines.iter())
            .filter(|m| m.up())
            .map(|m| m.wall_offset_ms);
        let (low, high) = offsets.fold((i64::MAX, i64::MIN), |(l, h), o| (l.min(o), h.max(o)));
        let apart = high.saturating_sub(low) >= (self.config.shortest_ttl() / 3) as i64;
        let lost = self.store.is_lost(&cell);
        if faulted || operated || sector || full || apart || lost {
            return;
        }
        let detail = format!(
            "request {op} for {cell}, sent at {sent_at} to n{ingress}, failed with {error:?} at \
             n{node} in a quiet fleet"
        );
        self.checker
            .watch(t, Watched::QuietFailure, op.to_string(), detail);
    }
}
