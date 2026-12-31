//! The situations a sweep must reach for its checks to judge anything
//! (`sweep-reaches-judged-situations`): a property over a branch no seed
//! takes passes without testing anything. A range reports, per situation,
//! how many seeds reached it against the share its check needs. The report
//! fails nothing: a thin sweep is a fact about the sweep, not about celld.

use celld_logic::Probe;

use crate::{Extra, Outcome};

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
pub const SITUATIONS: [Situation; 20] = [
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
    // The extras' situations, among the seeds run with each.
    Situation {
        name: "stream-wrote-between-outputs",
        check: "chunk-before-durable",
        among: |o| o.extras.contains(&Extra::Streams),
        reached: |o| o.stats.streams_written > 0,
        seeds: 9,
        per: 10,
    },
    Situation {
        name: "departure-judged",
        check: "departed-member-held",
        among: |o| o.extras.contains(&Extra::ScaleIn),
        reached: |o| o.stats.departures_judged > 0,
        seeds: 10,
        per: 100,
    },
    Situation {
        name: "node-joined",
        check: "a new name mid-run",
        among: |o| o.extras.contains(&Extra::ScaleOut),
        reached: |o| o.stats.joins > 0,
        seeds: 10,
        per: 100,
    },
    Situation {
        name: "calm-takeover-judged",
        check: "takeover-slow",
        among: |o| o.extras.contains(&Extra::CalmCrash),
        reached: |o| o.stats.calm_crashes > 0 && o.stats.takeovers_judged > 0,
        seeds: 1,
        per: 20,
    },
    Situation {
        name: "early-uptime-fence",
        check: "mono-origin-invariant",
        among: |o| o.extras.contains(&Extra::LowMono),
        reached: |o| probed(o, Probe::LeaseAnchorUnrepresentable),
        seeds: 1,
        per: 300,
    },
    Situation {
        name: "quiet-answers-500",
        check: "quiet-failure",
        among: |o| o.extras.contains(&Extra::Quiet),
        reached: |o| o.stats.quiet_answers >= 500,
        seeds: 1,
        per: 1,
    },
    Situation {
        name: "walkdown-cleared-after-cuts",
        check: "walkdown-wedged",
        among: |o| o.extras.contains(&Extra::LaggedMemory),
        reached: |o| o.stats.walkdowns_cleared > 0 || o.stats.walkdowns_slow > 0,
        seeds: 10,
        per: 200,
    },
    Situation {
        name: "ingress-forwarded-100-cells",
        check: "idle-entries-unbounded",
        among: |o| o.extras.contains(&Extra::ManyCells),
        reached: |o| o.stats.forwarded_cells >= 100,
        seeds: 10,
        per: 100,
    },
];

/// A run whose shell listed LTX under the list lag.
fn lagged(outcome: &Outcome) -> bool {
    outcome.stats.lagged_listings > 0
}
