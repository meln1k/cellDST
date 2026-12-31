//! The situations a sweep must reach for its checks to judge anything
//! (`sweep-reaches-judged-situations`): a property over a branch no seed
//! takes passes without testing anything. A range reports, per situation,
//! how many seeds reached it against the share its check needs. The report
//! fails nothing: a thin sweep is a fact about the sweep, not about celld.

use celld_logic::Probe;

use crate::Outcome;

/// One situation a check needs, and the share of seeds that must reach it.
pub struct Situation {
    pub name: &'static str,
    /// The check it makes meaningful.
    pub check: &'static str,
    /// Whether one run counts: the seeds a sweep is judged among, such as
    /// those with the fault it needs on.
    pub among: fn(&Outcome) -> bool,
    /// Whether one run reached it.
    pub reached: fn(&Outcome) -> bool,
    /// At least `seeds` of every `per` seeds.
    pub seeds: u64,
    pub per: u64,
}

impl Situation {
    /// The report line for `total` seeds counted (`among`) of which
    /// `seeds` reached it.
    pub fn line(&self, seeds: u64, total: u64) -> String {
        let need = (self.seeds * total).div_ceil(self.per);
        let verdict = if seeds >= need { "met" } else { "THIN" };
        format!(
            "REACH {}: {seeds} of {total} seeds, needs {} per {} for {} ({verdict})",
            self.name, self.seeds, self.per, self.check
        )
    }
}

fn probed(outcome: &Outcome, probe: Probe) -> bool {
    outcome.probes[probe as usize] > 0
}

/// Every situation the core DST's sweeps are judged on.
pub const SITUATIONS: [Situation; 12] = [
    Situation {
        name: "resumed-superseded",
        check: "resumed-superseded",
        among: |_| true,
        reached: |o| probed(o, Probe::ResumeSuperseded),
        seeds: 3,
        per: 300,
    },
    Situation {
        name: "claim-while-draining",
        check: "claim-while-draining",
        among: |_| true,
        reached: |o| probed(o, Probe::ClaimRefusedWhileDraining),
        seeds: 10,
        per: 300,
    },
    Situation {
        name: "log-recovery-gave-up",
        check: "the low recovery limit",
        among: |_| true,
        reached: |o| probed(o, Probe::LogRecoveryGaveUp),
        seeds: 3,
        per: 300,
    },
    Situation {
        name: "owner-repair-near-miss",
        check: "lost-record-unrepaired",
        among: |_| true,
        reached: |o| o.stats.lost_repairs_slow > 0,
        seeds: 2,
        per: 100,
    },
    Situation {
        name: "owner-repair-judged",
        check: "lost-record-unrepaired",
        among: |_| true,
        reached: |o| o.stats.lost_repairs_judged > 0,
        seeds: 1,
        per: 10,
    },
    Situation {
        name: "takeover-judged",
        check: "takeover-slow",
        among: |_| true,
        reached: |o| o.stats.takeovers_judged > 0,
        seeds: 1,
        per: 20,
    },
    Situation {
        name: "deploy-judged",
        check: "deploy-stuck",
        among: |_| true,
        reached: |o| o.stats.deploys_judged > 0,
        seeds: 10,
        per: 300,
    },
    Situation {
        name: "quiet-window-judged",
        check: "bucket-ops-over-budget",
        among: |_| true,
        reached: |o| o.stats.quiet_windows_judged > 0,
        seeds: 1,
        per: 1,
    },
    // `restore-under-list-lag`: among seeds run with the list lag.
    Situation {
        name: "restore-listed-short",
        check: "restore-listing-behind",
        among: lagged,
        reached: |o| o.stats.short_restores > 0,
        seeds: 10,
        per: 2000,
    },
    Situation {
        name: "takeover-restore-listed-short",
        check: "restore-listing-behind",
        among: lagged,
        reached: |o| o.stats.short_takeover_restores > 0,
        seeds: 10,
        per: 2000,
    },
    Situation {
        name: "lost-record-ltx-unlisted",
        check: "epoch-reused",
        among: lagged,
        reached: |o| o.stats.ltx_unlisted > 0,
        seeds: 10,
        per: 2000,
    },
    Situation {
        name: "lost-record-ltx-listed-stale",
        check: "epoch-reused",
        among: lagged,
        reached: |o| o.stats.ltx_listed_stale > 0,
        seeds: 10,
        per: 2000,
    },
];

/// A run whose shell listed LTX under the list lag.
fn lagged(outcome: &Outcome) -> bool {
    outcome.stats.lagged_listings > 0
}
