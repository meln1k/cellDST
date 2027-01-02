//! The fleet's tests: a run of each configuration and extra, the planted
//! bugs the checks must catch, and replay. The scripted stale-owner run is
//! in `scenarios.rs`.

use super::judge::{kind_of, FleetRun};
use super::options::{Extras, NodeOptions, Posture};
use super::sweep::run;

/// The fleet's verdict for `seed`, which every run reaches.
fn fleet(seed: u64, options: NodeOptions) -> FleetRun {
    let outcome = run(seed, options);
    outcome
        .fleet
        .unwrap_or_else(|| panic!("seed {seed} reached no verdict: {:?}", outcome.moonpool))
}

fn with(extras: Extras) -> NodeOptions {
    NodeOptions {
        extras,
        ..Posture::Bucket.into()
    }
}

/// No enforced property of `fleet` failed, and no watched one of `kinds`
/// hit.
fn assert_clean(seed: u64, fleet: &FleetRun, kinds: &[&str]) {
    assert!(
        fleet.violations.is_empty(),
        "seed {seed}: {:?}",
        fleet.violations
    );
    let hits: Vec<&String> = (fleet.watched.iter())
        .filter(|hit| kinds.contains(&kind_of(hit)))
        .collect();
    assert!(hits.is_empty(), "seed {seed}: {hits:#?}");
}

/// How many times `fleet` reached `name` of `class`.
pub(super) fn reached(fleet: &FleetRun, class: &'static str, name: &str) -> u64 {
    (fleet.coverage.get(&(class, name.to_string())))
        .copied()
        .unwrap_or(0)
}

/// Under every fault the seed draws, no acknowledged write is lost, the
/// cells' histories never fork, no epoch has two writers, and the fleet
/// serves again once healed.
#[test]
fn a_fleet_under_faults_keeps_every_acknowledged_write() {
    // Seed 1 keeps its nodes wiped and down for most of the run.
    for seed in [0, 2] {
        let fleet = fleet(seed, Posture::Bucket.into());
        assert!(
            fleet.violations.is_empty(),
            "seed {seed}: {:?}\nfaults: {:#?}",
            &fleet.violations[..fleet.violations.len().min(5)],
            fleet.faults
        );
        assert!(
            fleet.acknowledged >= 100 && fleet.reads >= 50,
            "seed {seed} exercised too little: {} acknowledged writes, {} reads",
            fleet.acknowledged,
            fleet.reads,
        );
        // The tally sees the core, the state and the bucket.
        for (class, name) in [
            ("effect", "StartRuntime"),
            ("event", "OwnerCasCompleted"),
            ("timer-fired", "NodeLeaseRenew"),
            ("probe", "GateOwnershipConfirmed"),
            ("phase", "resident"),
            ("bucket", "put cells/do:c#/own.json"),
        ] {
            assert!(
                reached(&fleet, class, name) > 0,
                "seed {seed} never counted {class} {name}"
            );
        }
    }
}

/// A cell whose owner record is lost to someone outside the fleet is
/// refused, not claimed as a new cell, and celld's own repair brings it
/// back with every acknowledged write.
#[test]
fn a_lost_owner_record_is_refused_until_repaired() {
    const LOST_RECORD_KINDS: [&str; 3] = [
        "claim-over-lost-record",
        "ack-record-lost",
        "repair-below-record",
    ];
    let options = with(Extras {
        lost_record: true,
        ..Default::default()
    });
    let mut lost = 0;
    for seed in 0..2 {
        let fleet = fleet(seed, options);
        assert_clean(seed, &fleet, &LOST_RECORD_KINDS);
        lost += (fleet.faults.iter())
            .filter(|fault| fault.contains("is lost; it was"))
            .count();
    }
    assert!(lost > 0, "no seed lost a record");
}

/// A database whose write fails as its runtime starts is discarded, not
/// cleaned up: a cleanup's final upload cannot read it, and waits forever.
/// With moonpool's network and storage faults, the start's write fails with
/// `SQLITE_IOERR_WRITE` (778) on seed 173. A pinned seed, because moonpool
/// fails only the sectors a file already has: no scripted fault lands
/// between the restore, which reads the new database, and the start, which
/// appends to its empty WAL. The reset of a resident cell is scripted
/// (`scenarios::bad_sector::a_cell_whose_database_fails_its_reads_is_restored_from_the_bucket`).
#[test]
fn a_database_a_start_failed_on_is_discarded() {
    let options = with(Extras {
        network: true,
        storage: true,
        ..Default::default()
    });
    let seed = 173;
    let outcome = run(seed, options);
    assert!(
        outcome.moonpool.is_empty(),
        "seed {seed}: {:?}",
        outcome.moonpool
    );
    let fleet = outcome.fleet.expect("a verdict");
    assert_clean(seed, &fleet, &["liveness", "drain-stalled"]);
    assert!(
        reached(&fleet, "probe", "CleanupDiscardsFailedStorage") > 0,
        "seed {seed} discarded no database a start failed on"
    );
}

/// A node stopped gracefully hands its cells to its peers and exits
/// drained: the donor takes a successor only once an owner record names
/// it, acquires nothing new while it drains, and seals its log.
#[test]
fn a_draining_node_hands_its_cells_to_its_peers() {
    // Not `drain-left-record` and `drain-kept-record`: a drain releases
    // only the cells its core holds, and keeps a record on purpose after a
    // failed restore (docs/testing.md).
    const DRAIN_KINDS: [&str; 5] = [
        "handoff-unclaimed",
        "handoff-epoch",
        "claim-while-draining",
        "drain-token-overlap",
        "drain-stalled",
    ];
    let options = with(Extras {
        drain: true,
        ..Default::default()
    });
    // A stop that a fault cuts short drains nothing, so the counts are
    // over the seeds together.
    let (mut stops, mut offers, mut adopted) = (0, 0, 0);
    for seed in 0..3 {
        let fleet = fleet(seed, options);
        assert_clean(seed, &fleet, &DRAIN_KINDS);
        stops += (fleet.faults.iter())
            .filter(|fault| fault.contains("gracefully"))
            .count();
        offers += reached(&fleet, "peer-request", "/peer/handoff");
        adopted += reached(&fleet, "event", "SuccessorAdopted");
    }
    assert!(
        stops >= 2 && offers >= 2 && adopted >= 2,
        "{stops} stops, {offers} handoff requests, {adopted} adoptions"
    );
}

/// Clients arm cells' alarms, and every node runs the wake-entry gate and
/// the waker: each armed alarm fires on its owner, not early and not
/// unarmed, through crashes and store faults.
#[test]
fn alarms_fire_and_survive_faults() {
    // Not alarm-refired: an alarm fires at least once.
    const ALARM_KINDS: [&str; 3] = ["alarm-lost", "alarm-early", "alarm-unarmed"];
    let options = with(Extras {
        alarms: true,
        ..Default::default()
    });
    let mut fired = 0;
    for seed in 0..2 {
        let fleet = fleet(seed, options);
        assert_clean(seed, &fleet, &ALARM_KINDS);
        assert!(
            reached(&fleet, "effect", "ReconcileWakeEntry") > 0,
            "seed {seed} published no wake entry"
        );
        fired += reached(&fleet, "effect", "FireAlarm");
    }
    assert!(fired >= 20, "two seeds fired {fired} alarms");
}

/// Each planted bug fails the check that catches it, in the configuration
/// that reaches it, within a few seeds.
/// `UnverifiedAck`, `RereadEvictedBundles` and `UnmarkedStaleOwner` have
/// their scripted runs (`scenarios.rs`); `UngappedRepair` is caught on two
/// seeds a lost-record sweep with the bug found.
#[test]
fn every_planted_bug_is_caught() {
    use super::options::Mutation;
    let lost_record = with(Extras {
        lost_record: true,
        ..Default::default()
    });
    let drain = with(Extras {
        drain: true,
        ..Default::default()
    });
    let alarms = with(Extras {
        alarms: true,
        ..Default::default()
    });
    let plain = with(Extras::default());
    let compaction = with(Extras {
        compaction: true,
        ..Default::default()
    });
    let grace = with(Extras {
        drain: true,
        drain_grace_ms: 10_000,
        ..Default::default()
    });
    let fleet_posture = NodeOptions {
        epoch_gc: true,
        ..Posture::Fleet.into()
    };
    let scale = NodeOptions {
        extras: Extras {
            scale: true,
            ..Default::default()
        },
        ..fleet_posture
    };
    for (mutation, options, check) in [
        (Mutation::EarlyAck, plain, "lost-write"),
        (Mutation::KeepCoveredL0, compaction, "l0-covered"),
        (
            Mutation::DeleteUncoveredL0,
            compaction,
            "l0-deleted-uncovered",
        ),
        (Mutation::DeleteNewestL0, compaction, "l0-tip-deleted"),
        (Mutation::BlindCas, plain, "one-writer"),
        (Mutation::BlindCas, plain, "epoch-reuse"),
        (Mutation::HideLtx, lost_record, "claim-over-lost-record"),
        (Mutation::EagerHandoffAck, drain, "handoff-unclaimed"),
        (Mutation::SilentAlarm, alarms, "alarm-lost"),
        (Mutation::GcSkipsTombstone, alarms, "lease-deleted-live"),
        (
            Mutation::InclusiveWakeRetire,
            alarms,
            "wake-delete-unretired",
        ),
        (Mutation::UnconsumedAlarm, alarms, "alarm-repeated"),
        (Mutation::StuckProof, plain, "op-unbounded"),
        (Mutation::LostLeaseAsRejected, plain, "cas-misreported"),
        (Mutation::KeepDrainToken, drain, "drain-token-left"),
        (Mutation::GraceFromHandOff, grace, "grace-work-cut"),
        (Mutation::CompactionDropsLast, compaction, "ltx-l1-mismatch"),
        (
            Mutation::CompactionDropsLast,
            compaction,
            "bucket-unrestorable",
        ),
        (
            Mutation::CollectorExactOnly,
            alarms,
            "wake-entry-uncollected",
        ),
        (Mutation::PagedDropsTop, plain, "paged-diverged"),
        (
            Mutation::CreditAnyMember,
            fleet_posture,
            "fleet-ack-unbacked",
        ),
        (
            Mutation::OwnLogLaterSeq,
            fleet_posture,
            "own-log-publish-failed",
        ),
        (
            Mutation::NarrowClockWindow,
            fleet_posture,
            "peer-auth-refused",
        ),
        (
            Mutation::MemberNeverLongDead,
            scale,
            "boot-recovery-gave-up",
        ),
        (
            Mutation::OwnPredecessorLive,
            fleet_posture,
            "boot-recovery-slow",
        ),
        (Mutation::KeepMovedFiles, plain, "local-file-foreign"),
    ] {
        let options = NodeOptions {
            planted: Some(mutation),
            ..options
        };
        // `HideLtx` is caught only when a peer claims before the owner
        // restores its own record, which its next ownership read does; the
        // first seed of a lost-record sweep with it to reach that is 9.
        // `DeleteUncoveredL0` and `CompactionDropsLast` lose data and
        // `StuckProof` hangs writes, so some seeds reach no verdict: their
        // cells never restore or a client's workload is lost. Such a seed
        // catches nothing; for every other bug it fails the test.
        // `OwnPredecessorLive` loses most seeds' workloads the same way: the
        // first in a fleet sweep with it to reach a verdict and catch it is
        // 22, so the scan runs 24 seeds and stops at the first catch.
        let loses_verdicts = matches!(
            mutation,
            Mutation::DeleteUncoveredL0
                | Mutation::CompactionDropsLast
                | Mutation::StuckProof
                | Mutation::MemberNeverLongDead
                | Mutation::OwnPredecessorLive
        );
        let caught = (0..24).find(|seed| {
            let fleet = if loses_verdicts {
                run(*seed, options).fleet
            } else {
                Some(fleet(*seed, options))
            };
            fleet.is_some_and(|fleet| {
                (fleet.violations.iter().chain(&fleet.watched))
                    .any(|finding| kind_of(finding) == check)
            })
        });
        eprintln!("{mutation:?}: {check} caught it at seed {caught:?}");
        assert!(
            caught.is_some(),
            "{mutation:?} passed {check} for 24 seeds"
        );
    }
    // Without its gap the repair releases the cell at the newest epoch with
    // LTX, and an epoch that shipped nothing is given out again. Only a
    // repair of a dead owner's record, or of the repairer's own, takes the
    // gap, and only after a peer held the record for a lease, so few seeds
    // reach that; these are from a lost-record sweep with the mutation
    // (`CELLD_SIM_MUTATION=ungapped-repair`); 2 of 1000 seeds reached it.
    for seed in [301, 829] {
        let kinds = |options: NodeOptions| {
            let fleet = fleet(seed, options);
            (fleet.violations.iter().chain(&fleet.watched))
                .map(|finding| kind_of(finding).to_string())
                .collect::<Vec<_>>()
        };
        let clean = kinds(lost_record);
        assert!(
            !clean.iter().any(|kind| kind == "one-writer"),
            "seed {seed}: {clean:?}"
        );
        let planted = kinds(NodeOptions {
            planted: Some(Mutation::UngappedRepair),
            ..lost_record
        });
        assert!(
            planted.iter().any(|kind| kind == "one-writer"),
            "seed {seed}: UngappedRepair passed one-writer: {planted:?}"
        );
    }
    // A recovery pass that refused to seal kept its claim with no heartbeat
    // until the next maintenance tick, as long as the claim's lifetime: a
    // boot took the stale claim over and the old claimant then declared the
    // epoch lost, or a boot waited out the abandoned claim. A fleet sweep of
    // 10,000 seeds with the bug planted (`CELLD_SIM_MUTATION=
    // stale-recovery-claim`) hits these on 7 and 20 seeds; 982 and 620 are
    // the first, and the same sweep without it hits neither there.
    for (seed, check) in [(982, "recovery-after-takeover"), (620, "boot-recovery-slow")] {
        let kinds = |options: NodeOptions| {
            let fleet = fleet(seed, options);
            (fleet.violations.iter().chain(&fleet.watched))
                .map(|finding| kind_of(finding).to_string())
                .collect::<Vec<_>>()
        };
        let clean = kinds(fleet_posture);
        assert!(
            !clean.iter().any(|kind| kind == check),
            "seed {seed}: {clean:?}"
        );
        let planted = kinds(NodeOptions {
            planted: Some(Mutation::StaleRecoveryClaim),
            ..fleet_posture
        });
        assert!(
            planted.iter().any(|kind| kind == check),
            "seed {seed}: StaleRecoveryClaim passed {check}: {planted:?}"
        );
    }
}

/// A seed is the whole run: the same seed gives the same trace, in the
/// bucket posture and in the fleet posture with the node log and epoch GC,
/// and another seed gives another.
#[test]
fn a_seed_replays_the_same_run_in_process() {
    for options in [
        Posture::Bucket.into(),
        NodeOptions {
            epoch_gc: true,
            ..Posture::Fleet.into()
        },
    ] {
        let first = fleet(5, options).trace;
        assert!(first.len() > 1_000, "the fleet ran {} lines", first.len());
        assert_eq!(first, fleet(5, options).trace, "{options:?}");
        assert_ne!(first, fleet(6, options).trace, "{options:?}");
    }
}

/// Every kind of L0 GC finding (`props/l0.rs`).
const L0_KINDS: [&str; 3] = ["l0-covered", "l0-deleted-uncovered", "l0-tip-deleted"];

/// Compaction only added L1 objects, and nothing deleted the L0 objects
/// they covered, so a cell's epoch kept one L0 object per upload for as
/// long as it lasted (denoland/celld#303). L0 GC now deletes them, and
/// deletes no other L0 object.
#[test]
fn l0_gc_deletes_the_l0_objects_an_l1_covers() {
    let options = with(Extras {
        compaction: true,
        ..Default::default()
    });
    let mut deletes = 0;
    for seed in 0..4 {
        let fleet = fleet(seed, options);
        assert_clean(seed, &fleet, &L0_KINDS);
        // The trace's bucket lines: `bucket @<ms> <node> delete
        // cells/<cell>/ltx/e<epoch>/0000/<min>-<max>.ltx`.
        deletes += (fleet.trace.iter())
            .filter(|line| line.contains(" delete cells/") && line.contains("/0000/"))
            .count();
    }
    // Clean is vacuous unless a pass deleted something.
    assert!(deletes > 0, "no L0 GC pass deleted an L0 object");
}

/// Every kind of finding about a node's own disk (`props/disk.rs`).
const LOCAL_KINDS: [&str; 3] = [
    "local-l0-covered",
    "local-epoch-superseded",
    "local-file-foreign",
];

/// A node kept a local L0 file for every transaction of an epoch it ran,
/// and the live database of every epoch a crash left behind, until its disk
/// ran out of inodes (denoland/celld#311). A fold now deletes the local L0
/// files it covered, and a claim or a boot the older live databases. A
/// restarted node kept the live database of a cell that moved on while it
/// was down (denoland/celld#290); its startup scan now discards them.
#[test]
fn nodes_delete_the_local_files_they_no_longer_need() {
    for options in [
        with(Extras {
            compaction: true,
            ..Default::default()
        }),
        NodeOptions {
            extras: Extras {
                compaction: true,
                bundles: true,
                ..Default::default()
            },
            ..Posture::Fleet.into()
        },
    ] {
        let (mut l0, mut superseded) = (0, 0);
        for seed in 0..4 {
            let fleet = fleet(seed, options);
            assert_clean(seed, &fleet, &LOCAL_KINDS);
            l0 += fleet.disks_judged.l0;
            superseded += fleet.disks_judged.superseded;
        }
        // Clean is vacuous unless the disk listings held local L0 files of
        // an owned epoch that a confirmed fold covered, and a cell its node
        // had held at an earlier epoch. `KeepMovedFiles` shows that
        // local-file-foreign judges something (`every_planted_bug_is_caught`).
        assert!(l0 > 0, "{options:?}: no owned epoch's L0 files were judged");
        assert!(
            superseded > 0,
            "{options:?}: no node held a cell at two epochs"
        );
    }
}
