//! Clocks and memory.

use super::super::{mono_ms, World};

impl World {
    /// A low monotonic origin for a process starting on `node` now
    /// (`ExtraPlan::low_mono`): its clock starts just above the
    /// longest suspend, so a suspend never takes it below zero, and
    /// within a lease of it. The base is relative to simulated time zero,
    /// so it wraps (`World::mono`).
    pub(in crate::world) fn low_mono_base(&mut self, node: usize) -> u64 {
        let longest = self.config.faults.max_pause_ms;
        let ttl = self.config.ttl_of(node);
        let origin = self.extra_rngs.origin.range(longest + 1, longest + ttl);
        origin.wrapping_sub(mono_ms(self.slow_mono(node), self.t))
    }

    /// A database on `node` closed: with the lagged release on, its
    /// memory stays in the next one to three samples, and a share of it,
    /// which the allocator kept, until a trim a few samples later.
    pub(in crate::world) fn lag_memory(&mut self, node: usize) {
        let lagged = self.config.extras.lagged_memory.is_some();
        let Some(memory) = self.config.memory_model().filter(|_| lagged) else {
            return;
        };
        let r = &mut self.extra_rngs.memory;
        let lag = r.range(1, 3) as u32;
        let kept = *r.pick(&[0, 0, 25, 50]).unwrap();
        let trim = lag + r.range(3, 8) as u32;
        let p = self.machines[node].proc_mut();
        p.lagged.push((memory.cell * (100 - kept) / 100, lag));
        if kept > 0 {
            p.lagged.push((memory.cell * kept / 100, trim));
        }
    }
}
