//! The situations a sweep must reach for its checks to judge anything
//! (the `REACH` lines): a property over a branch no seed takes passes
//! without testing anything. A range reports, per situation,
//! how many seeds reached it against the share its check needs. The report
//! fails nothing: a thin sweep is a fact about the sweep, not about celld.

use celld_logic::Probe;

use crate::{Extra, Outcome, Watched};

/// One situation a check needs, and the share of seeds that must reach it.
pub struct Situation {
    pub name: &'static str,
    /// The check it makes meaningful.
    pub check: Check,
    /// The seeds a sweep is judged among, such as those with the fault it
    /// needs on.
    pub among: Among,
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
            self.name,
            self.seeds,
            self.per,
            self.check.name()
        )
    }
}

/// What a situation makes meaningful.
pub enum Check {
    /// A watched property.
    Watched(Watched),
    /// An enforced property, by the kind it prints.
    Enforced(&'static str),
    /// No property: what the situation makes a run exercise.
    Exercises(&'static str),
}

impl Check {
    fn name(&self) -> &'static str {
        match self {
            Check::Watched(kind) => kind.name(),
            Check::Enforced(name) | Check::Exercises(name) => name,
        }
    }
}

/// The seeds a situation is judged among.
pub enum Among {
    All,
    /// The seeds run with this extra.
    Extra(Extra),
    /// The seeds whose shell listed LTX under the list lag.
    Lagged,
}

impl Among {
    /// Whether `outcome`'s run counts.
    pub fn counts(&self, outcome: &Outcome) -> bool {
        match self {
            Among::All => true,
            Among::Extra(extra) => outcome.extras.contains(extra),
            Among::Lagged => outcome.stats.listings.lagged > 0,
        }
    }
}

fn probed(outcome: &Outcome, probe: Probe) -> bool {
    outcome.probes[probe as usize] > 0
}

/// Every situation the core DST's sweeps are judged on.
pub const SITUATIONS: [Situation; 20] = [
    Situation {
        name: "resumed-superseded",
        check: Check::Watched(Watched::ResumedSuperseded),
        among: Among::All,
        reached: |o| probed(o, Probe::ResumeSuperseded),
        seeds: 3,
        per: 300,
    },
    Situation {
        name: "claim-while-draining",
        check: Check::Watched(Watched::ClaimWhileDraining),
        among: Among::All,
        reached: |o| probed(o, Probe::ClaimRefusedWhileDraining),
        seeds: 10,
        per: 300,
    },
    Situation {
        name: "log-recovery-gave-up",
        check: Check::Exercises("the low recovery limit"),
        among: Among::All,
        reached: |o| probed(o, Probe::LogRecoveryGaveUp),
        seeds: 3,
        per: 300,
    },
    Situation {
        name: "owner-repair-near-miss",
        check: Check::Watched(Watched::LostRecordUnrepaired),
        among: Among::All,
        reached: |o| o.stats.judged.lost_repairs_slow > 0,
        seeds: 2,
        per: 100,
    },
    Situation {
        name: "owner-repair-judged",
        check: Check::Watched(Watched::LostRecordUnrepaired),
        among: Among::All,
        reached: |o| o.stats.judged.lost_repairs > 0,
        seeds: 1,
        per: 10,
    },
    Situation {
        name: "takeover-judged",
        check: Check::Watched(Watched::TakeoverSlow),
        among: Among::All,
        reached: |o| o.stats.judged.takeovers > 0,
        seeds: 1,
        per: 20,
    },
    Situation {
        name: "deploy-judged",
        check: Check::Watched(Watched::DeployStuck),
        among: Among::All,
        reached: |o| o.stats.judged.deploys > 0,
        seeds: 10,
        per: 300,
    },
    Situation {
        name: "quiet-window-judged",
        check: Check::Watched(Watched::BucketOpsOverBudget),
        among: Among::All,
        reached: |o| o.stats.judged.quiet_windows > 0,
        seeds: 1,
        per: 1,
    },
    // The list lag's situations, among the seeds run with it.
    Situation {
        name: "restore-listed-short",
        check: Check::Watched(Watched::RestoreListingBehind),
        among: Among::Lagged,
        reached: |o| o.stats.listings.short_restores > 0,
        seeds: 10,
        per: 2000,
    },
    Situation {
        name: "takeover-restore-listed-short",
        check: Check::Watched(Watched::RestoreListingBehind),
        among: Among::Lagged,
        reached: |o| o.stats.listings.short_takeover_restores > 0,
        seeds: 10,
        per: 2000,
    },
    Situation {
        name: "lost-record-ltx-unlisted",
        check: Check::Enforced("epoch-reused"),
        among: Among::Lagged,
        reached: |o| o.stats.listings.ltx_unlisted > 0,
        seeds: 10,
        per: 2000,
    },
    Situation {
        name: "lost-record-ltx-listed-stale",
        check: Check::Enforced("epoch-reused"),
        among: Among::Lagged,
        reached: |o| o.stats.listings.ltx_listed_stale > 0,
        seeds: 10,
        per: 2000,
    },
    // The extras' situations, among the seeds run with each.
    Situation {
        name: "stream-wrote-between-outputs",
        check: Check::Watched(Watched::ChunkBeforeDurable),
        among: Among::Extra(Extra::Streams),
        reached: |o| o.stats.extras.streams_written > 0,
        seeds: 9,
        per: 10,
    },
    Situation {
        name: "departure-judged",
        check: Check::Watched(Watched::DepartedMemberHeld),
        among: Among::Extra(Extra::ScaleIn),
        reached: |o| o.stats.judged.departures > 0,
        seeds: 10,
        per: 100,
    },
    Situation {
        name: "node-joined",
        check: Check::Exercises("a new name mid-run"),
        among: Among::Extra(Extra::ScaleOut),
        reached: |o| o.stats.extras.joins > 0,
        seeds: 10,
        per: 100,
    },
    Situation {
        name: "calm-takeover-judged",
        check: Check::Watched(Watched::TakeoverSlow),
        among: Among::Extra(Extra::CalmCrash),
        reached: |o| o.stats.extras.calm_crashes > 0 && o.stats.judged.takeovers > 0,
        seeds: 1,
        per: 20,
    },
    Situation {
        name: "early-uptime-fence",
        check: Check::Exercises("mono-origin-invariant"),
        among: Among::Extra(Extra::LowMono),
        reached: |o| probed(o, Probe::LeaseAnchorUnrepresentable),
        seeds: 1,
        per: 300,
    },
    Situation {
        name: "quiet-answers-500",
        check: Check::Watched(Watched::QuietFailure),
        among: Among::Extra(Extra::Quiet),
        reached: |o| o.stats.extras.quiet_answers >= 500,
        seeds: 1,
        per: 1,
    },
    Situation {
        name: "walkdown-cleared-after-cuts",
        check: Check::Watched(Watched::WalkdownWedged),
        among: Among::Extra(Extra::LaggedMemory),
        reached: |o| o.stats.judged.walkdowns_cleared > 0 || o.stats.judged.walkdowns_slow > 0,
        seeds: 10,
        per: 200,
    },
    Situation {
        name: "ingress-forwarded-100-cells",
        check: Check::Watched(Watched::IdleEntriesUnbounded),
        among: Among::Extra(Extra::ManyCells),
        reached: |o| o.stats.extras.forwarded_cells >= 100,
        seeds: 10,
        per: 100,
    },
];
