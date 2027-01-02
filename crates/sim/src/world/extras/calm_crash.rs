//! A crash in the calm window (`takeover-slow`).

use super::super::{Item, World};

impl World {
    /// A process crashes once the fleet has settled, with no other fault
    /// under way, and restarts as after any crash: `takeover-slow` judges
    /// how soon its cells are served elsewhere.
    pub(in crate::world) fn calm_crash(&mut self) {
        let after = self.config.extras.calm_crash.expect("calm crash").after_ms;
        if !self.calm_for(after, Item::CalmCrash) {
            return;
        }
        if self.t >= self.config.run_ms() {
            // The fleet settled too late for it: a crash now would fall in
            // the probe, which judges a fleet no fault disturbs (swarm 6677,
            // a slow-mono node fenced again and again).
            return;
        }
        let up: Vec<usize> = (0..self.machines.len())
            .filter(|&n| {
                let m = &self.machines[n];
                m.up() && !m.retired && m.proc().shutdown.is_none()
            })
            .collect();
        let Some(&node) = self.extra_rngs.calm.pick(&up) else {
            return;
        };
        self.stats.calm_crashes += 1;
        self.note(|| format!("n{node} crashes in the calm window"));
        self.crash(node, false);
    }
}
