//! Memory pressure: a latched walk-down is relieved, and cuts what it can
//! (`memory-not-relieved`, `walkdown-wedged`).

use super::super::World;

/// How long a quiet node may stay over its memory ceiling.
const MEMORY_RELIEF_MS: u64 = 10_000;

impl World {
    /// Watched: in a quiet fleet, a node that latched on memory pressure
    /// sheds down to its resume line, 80% of the ceiling, and releases the
    /// latch within a few samples. Shedding cuts a tenth of the residents
    /// per sample (`release_target`), and here every cell's memory comes
    /// back when it goes, so 10 s is plenty. A node holding a socket is
    /// excused: a socket can pin its cell resident.
    ///
    /// Watched too, as **walkdown-wedged**: the latch outlives the same
    /// window while, at some sample of it, the core held a cell it would
    /// itself evict (`State::eviction_refusal` admits it). A latch with
    /// every resident cell refused at every sample has run out of cells to
    /// shed, which is not a wedge. A surge still under way excuses both.
    pub(in crate::world) fn judge_memory(&mut self, node: usize) {
        let t = self.t;
        let settled = self.settled_from();
        let p = self.machines[node].proc_mut();
        let surging = p.surge.is_some_and(|(_, until)| t < until);
        if !p.state.shedding() || !p.sockets.is_empty() || surging {
            if let Some(since) = p.watch.shedding_since.filter(|_| !p.state.shedding()) {
                // The latch cleared: a walk-down that took at least two
                // cuts, and one that took more than five seconds.
                self.stats.judged.walkdowns_cleared += u64::from(p.watch.shed_cuts >= 2);
                self.stats.judged.walkdowns_slow += u64::from(t - since > MEMORY_RELIEF_MS / 2);
            }
            p.watch.shedding_since = None;
            p.watch.evictable.clear();
            p.watch.shed_cuts = 0;
            return;
        }
        let occupied = p.state.occupied();
        if p.watch.shedding_since.is_some() && occupied < p.watch.shed_occupied {
            p.watch.shed_cuts += 1;
        }
        p.watch.shed_occupied = occupied;
        let since = *p.watch.shedding_since.get_or_insert(t);
        let evictable: Vec<String> = p.state.evictable_cells().map(str::to_string).collect();
        for cell in evictable {
            if !p.watch.evictable.contains(&cell) {
                p.watch.evictable.push(cell);
            }
        }
        let memory = p.memory;
        let wedged = (!p.watch.evictable.is_empty()).then(|| p.watch.evictable.join(", "));
        if t >= settled + MEMORY_RELIEF_MS && t - since > MEMORY_RELIEF_MS {
            let who = self.who(node);
            self.checker.memory_kept(t, &who, memory, t - since);
            if let Some(cells) = wedged {
                self.checker
                    .walkdown_wedged(t, &who, memory, t - since, cells);
            }
            self.stats.judged.walkdowns += 1;
        }
    }
}
