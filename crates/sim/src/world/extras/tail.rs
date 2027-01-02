//! Many cells (`idle-entries-unbounded`).

use super::super::World;

impl World {
    /// A tail cell for the next client request, now and then: ranks drawn
    /// log-uniformly, a Zipf-like weight, so a few are hot and most are
    /// read once or never.
    pub(in crate::world) fn tail_cell(&mut self) -> Option<String> {
        let tail = self.config.extras.many_cells?;
        let n = tail.cells;
        if self.t + crate::TAIL_STOP_MS >= self.config.run_ms()
            || !self.extra_rngs.tail.chance(tail.share)
        {
            return None;
        }
        let u = self.extra_rngs.tail.below(1 << 20) as f64 / (1u64 << 20) as f64;
        let rank = ((n as f64 + 1.0).powf(u) - 1.0) as usize;
        Some(self.tail_names[rank.min(n - 1)].clone())
    }

    /// Whether `cell` is one of the tail's.
    pub(in crate::world) fn tail_cell_named(&self, cell: &str) -> bool {
        let index = cell.strip_prefix('t').and_then(|i| i.parse::<usize>().ok());
        index.is_some_and(|i| i < self.tail_names.len())
    }

    /// The ingress of request `op` forwards it: count the distinct cells it
    /// forwards, with the tail on.
    pub(in crate::world) fn forwarded_cell(&mut self, op: u64) {
        if self.config.extras.many_cells.is_none() {
            return;
        }
        let (ingress, cell) = self.op_route(op);
        let cells = self.forwarded_cells.entry(ingress).or_default();
        cells.insert(cell);
        self.stats.extras.forwarded_cells =
            self.stats.extras.forwarded_cells.max(cells.len() as u64);
    }
}
