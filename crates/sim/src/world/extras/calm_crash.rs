//! A crash in the calm window (`takeover-slow`).

use super::super::{Item, World};

impl World {
    /// A process crashes once the fleet has settled, with no other fault
    /// under way, and restarts as after any crash: `takeover-slow` judges
    /// how soon its cells are served elsewhere.
    pub(in crate::world) fn calm_crash(&mut self) {
        let after = self.config.extras.calm_crash.expect("calm crash").after_ms;
        if !self.calm_window_open(after, Item::CalmCrash) {
            return;
        }
        let up = self.calm_candidates();
        let Some(&node) = self.extra_rngs.calm.pick(&up) else {
            return;
        };
        self.stats.extras.calm_crashes += 1;
        self.note(|| format!("n{node} crashes in the calm window"));
        self.crash(node, false);
    }
}
