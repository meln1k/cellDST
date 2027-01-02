//! Every planted bug (`Mutation`) is caught by its check: the table of
//! the kinds each must fire, and the fleet each needs to fire them.

mod common;

use celld_sim::{run, Extra, Faults, Mutation, Operator, SimConfig};
use common::{crashing_and_pausing, swarm_before, Added};

/// What `State::validate` panics with when a request holds two outputs on
/// one channel (`lib.rs` in `celld-logic`), as `TwoTicketsOneKey` makes it.
const TWO_OUTPUTS_HELD: &str = "two outputs held";

#[test]
fn every_planted_bug_is_caught_by_its_check() {
    // A check that never fires proves nothing by staying quiet. Each
    // mutation breaks one promise of the shell or bucket, and the check for
    // that property must catch it within a few seeds of a fleet that no
    // seed fails without it.
    for mutation in Mutation::ALL {
        // Every kind listed must fire, so each check is pinned by a bug.
        let expected: &[&str] = match mutation {
            Mutation::IgnoreCasGuard => &["two-writers"],
            Mutation::PhantomClaim => &["unclaimed-runtime"],
            Mutation::SkipPublish => &["local-without-runtime"],
            Mutation::AckBeforeUpload => &["ack-before-durable", "read-before-durable"],
            Mutation::StaleRestore => &["lost-write"],
            Mutation::ReadsBypassGate => &["read-before-durable"],
            Mutation::BlindVerify => &["late-ack", "unverified-ack"],
            Mutation::RejectClaims => &["liveness"],
            Mutation::TornRestore => &["torn-restore"],
            Mutation::StaleEpoch => &["epoch-reused"],
            Mutation::ReuseOwnershipProof => &["stale-read"],
            Mutation::StaleRegistry => &["evicted-but-serving"],
            Mutation::PhantomSocketClose => &["evicted-pinned"],
            Mutation::LostWakeEntry => &["uncovered-alarm", "crash-uncovered-alarm"],
            Mutation::AlarmsUnreported => &["alarm-not-fired"],
            Mutation::SkipLogRecovery => &["lost-write"],
            Mutation::FollowerIgnoresSeal => &["append-after-seal"],
            Mutation::ErrorsBypassGate => &["read-before-durable"],
            Mutation::FollowerCorrupts => &["unverified-ack", "fleet-proof-unbacked"],
            Mutation::AcceptUnclaimed => &["unclaimed-handoff"],
            Mutation::RetireUnproven => &["alarm-undiscoverable", "rearm-undiscoverable"],
            Mutation::StaleSnapshot => &["lost-write"],
            Mutation::GcUnlisted => &["base-deleted"],
            Mutation::CollectUnretired => &["alarm-undiscoverable"],
            Mutation::CreditAfterSeal => &["bundle-credit-unheld"],
            Mutation::ReopenUntiered => &["lost-write"],
            Mutation::LossWithoutWaiting => &["unjustified-loss"],
            Mutation::CreditBeforeActivation => &["credit-before-activation"],
            Mutation::GcUncovered => &["bundle-deleted-uncovered"],
            Mutation::NewestBase => &["lost-write"],
            Mutation::GcChainHead => &["unrestorable"],
            Mutation::IgnoreDrainToken => &["donors-overlap"],
            Mutation::GateReadsReleasedClaim => &["ready-stuck"],
            Mutation::GateStopsAsking => &["ready-stuck"],
            Mutation::DropLeaseRetry => &["zombie-process"],
            Mutation::AlarmClockAhead => &["alarm-not-due"],
            Mutation::LostFetchRelease => &["unresolved"],
            Mutation::KeepConsumedAlarm => &["alarm-call-repeated"],
            Mutation::RepairUnderLiveOwner => &["answer-after-repair"],
            Mutation::CondemnedHeapsUnreported => &["condemned-heap-kept"],
            Mutation::CutWorkEarly => &["work-cut-early"],
            Mutation::StartFailureUnreported => &["kept-unreadable-base"],
            Mutation::CleanupRetriesUnreadable => &["liveness"],
            Mutation::DropReleaseReply => &["held-cell-unrecorded"],
            Mutation::OwnerRepairUnwritten => &["lost-record-unrepaired"],
            Mutation::RetainedOnClose => &["walkdown-wedged"],
            Mutation::LeaseNudgeEcho => &["bucket-ops-over-budget"],
            Mutation::HideLtx => &["epoch-reused", "two-writers"],
            Mutation::RetryAmbiguousForward | Mutation::AbortBouncesStale => &["handler-ran-twice"],
            Mutation::StreamOneTicket => &["chunk-before-durable", "read-before-durable"],
            // With validation on, `State::validate` stops the run at the
            // second ticket, before any check can judge what it releases:
            // the validate-only guard is what catches it. With validation
            // off (`cargo test --release`), the newer chunk leaves on the
            // older barrier's proof, as production's shell would let it.
            Mutation::TwoTicketsOneKey if cfg!(debug_assertions) => &["two-outputs-held"],
            Mutation::TwoTicketsOneKey => &["read-before-durable"],
        };
        let base = match mutation {
            // Only a drain closes a socket and then evicts its cell.
            Mutation::PhantomSocketClose => SimConfig {
                websocket_probability: 0.05,
                operator: Operator {
                    drains: 6.0,
                    ..SimConfig::calm().operator
                },
                ..SimConfig::calm()
            },
            // Only a drain or a rebalance offers cells to peers.
            Mutation::AcceptUnclaimed => SimConfig {
                operator: Operator {
                    drains: 6.0,
                    ..SimConfig::calm().operator
                },
                ..SimConfig::calm()
            },
            // A slow clock is a supported fault, not itself a broken
            // contract. Caching ownership across output samples is the
            // planted bug; the same slow-clock run must pass unplanted.
            Mutation::ReuseOwnershipProof => SimConfig {
                faults: Faults {
                    slow_mono_clock: true,
                    ..crashing_and_pausing().faults
                },
                ..crashing_and_pausing()
            },
            // Only the fleet posture has a log to recover or seal.
            Mutation::SkipLogRecovery
            | Mutation::FollowerIgnoresSeal
            | Mutation::FollowerCorrupts
            | Mutation::LossWithoutWaiting
            | Mutation::GcUncovered => SimConfig {
                fleet: true,
                ..crashing_and_pausing()
            },
            // An early credit is read only if its leader dies before the
            // activation's lease write applies: slow bucket calls hold
            // that write open, and crashes end leaders.
            Mutation::CreditBeforeActivation => SimConfig {
                fleet: true,
                websocket_probability: 0.0,
                faults: Faults {
                    crashes: 10.0,
                    store_spike_probability: 0.3,
                    store_spike_ms: 3_000,
                    ..SimConfig::crashing(6.0).faults
                },
                ..SimConfig::crashing(6.0)
            },
            // Only a shipper whose follower is cut off reopens its log, and
            // the rows below the new fragments are lost only if the leader
            // dies before a bundle covers them: lost bucket calls stall the
            // bundle loop, and crashes end leaders.
            Mutation::ReopenUntiered => SimConfig {
                ttl_ms: 3_000,
                fleet: true,
                websocket_probability: 0.0,
                faults: Faults {
                    crashes: 6.0,
                    partitions: 6.0,
                    max_partition_ms: 6_000,
                    store_lost_request: 0.1,
                    ..Faults::default()
                },
                ..SimConfig::crashing(0.0)
            },
            // Only a bundle that lands after recovery sealed its session
            // credits late: a leader suspended past its lease wakes before
            // it notices, with its peer's recovery already done.
            Mutation::CreditAfterSeal => SimConfig {
                nodes: 2,
                cells: 4,
                ttl_ms: 2_000,
                fleet: true,
                websocket_probability: 0.0,
                faults: Faults {
                    pauses: 20.0,
                    max_pause_ms: 4_000,
                    suspend_probability: 1.0,
                    ..Faults::default()
                },
                ..SimConfig::crashing(0.0)
            },
            // A stale snapshot loses writes only once its cell has moved
            // away and back: rebalances move cells, and a full node evicts.
            Mutation::StaleSnapshot => SimConfig {
                operator: Operator {
                    rebalances: 14.0,
                    ..SimConfig::calm().operator
                },
                max_resident: 2,
                sticky_eviction: true,
                ..crashing_and_pausing()
            },
            // Only a fleet that runs epoch GC deletes prefixes, and only an
            // epoch that has uploaded nothing yet is not its chain's base:
            // one a snapshot or a restore opened, with no write since. A
            // full node evicts often, so cells reopen often, and few
            // requests write, so a reopened epoch stays empty for a while.
            Mutation::GcUnlisted => SimConfig {
                write_probability: 0.2,
                epoch_gc_grace_ms: Some(0),
                sticky_eviction: true,
                max_resident: 2,
                ..crashing_and_pausing()
            },
            // Only drains that overlap contend for the token.
            Mutation::IgnoreDrainToken => SimConfig {
                nodes: 4,
                operator: Operator {
                    drains: 12.0,
                    ..SimConfig::calm().operator
                },
                ..SimConfig::calm()
            },
            // Only a fleet with a balancer runs the readiness gate, and only
            // a process that starts after another's drain reads its claim.
            Mutation::GateReadsReleasedClaim | Mutation::GateStopsAsking => SimConfig {
                operator: Operator {
                    drains: 6.0,
                    rebalances: 6.0,
                    ..SimConfig::calm().operator
                },
                ..crashing_and_pausing()
            },
            // Only a paged restore continues a chain.
            Mutation::NewestBase => SimConfig {
                paged: 1.0,
                ..crashing_and_pausing()
            },
            // And only a chain whose fill completed lets epoch GC plan over
            // it: cells move often, and each move pages the next epoch.
            Mutation::GcChainHead => SimConfig {
                paged: 1.0,
                epoch_gc_grace_ms: Some(0),
                sticky_eviction: true,
                ..crashing_and_pausing()
            },
            // Only a process whose first lease write fails retries it.
            Mutation::DropLeaseRetry => SimConfig {
                faults: Faults {
                    store_definite: 0.2,
                    ..crashing_and_pausing().faults
                },
                ..crashing_and_pausing()
            },
            // Only a lost record is repaired, and only a fleet-proven write
            // or a read released on the lease answers without reading it.
            // Clocks that agree make a release after the repair a bug, not
            // the lease's documented cost.
            Mutation::RepairUnderLiveOwner => SimConfig {
                fleet: true,
                faults: Faults {
                    lost_records: 6.0,
                    ..SimConfig::crashing(0.0).faults
                },
                ..SimConfig::crashing(0.0)
            },
            // Only a condemned heap has cells to move off it.
            Mutation::CondemnedHeapsUnreported => SimConfig {
                faults: Faults {
                    condemns: 6.0,
                    ..crashing_and_pausing().faults
                },
                ..crashing_and_pausing()
            },
            // Only a drain with a grace or a deploy has work to cut early.
            Mutation::CutWorkEarly => SimConfig {
                drain_grace_ms: 10_000,
                operator: Operator {
                    drains: 6.0,
                    deploys: 6.0,
                    ..crashing_and_pausing().operator
                },
                ..crashing_and_pausing()
            },
            // Only a database with a bad sector fails a start on it.
            Mutation::StartFailureUnreported => SimConfig {
                faults: Faults {
                    storage_failures: 0.05,
                    ..crashing_and_pausing().faults
                },
                ..crashing_and_pausing()
            },
            // Only a start or a publish that failed for another reason
            // leaves a cleanup, and only a database with a bad sector fails
            // its capture.
            Mutation::CleanupRetriesUnreadable => SimConfig {
                faults: Faults {
                    cold_start_failures: 0.1,
                    publish_failures: 0.1,
                    storage_failures: 0.05,
                    ..crashing_and_pausing().faults
                },
                ..crashing_and_pausing()
            },
            // Only a release has a reply to drop: rebalances and a full node
            // that releases what it evicts give records up.
            Mutation::DropReleaseReply => SimConfig {
                operator: Operator {
                    rebalances: 14.0,
                    ..SimConfig::calm().operator
                },
                max_resident: 2,
                sticky_eviction: false,
                ..SimConfig::calm()
            },
            // Only a lost record is repaired, and only an owner with no
            // fault in the window is judged.
            Mutation::OwnerRepairUnwritten => SimConfig {
                faults: Faults {
                    lost_records: 6.0,
                    ..SimConfig::crashing(0.0).faults
                },
                ..SimConfig::crashing(0.0)
            },
            // Only a lost record beside LTX has a listing to hide.
            Mutation::HideLtx => SimConfig {
                faults: Faults {
                    lost_records: 6.0,
                    ..SimConfig::crashing(0.0).faults
                },
                ..SimConfig::crashing(0.0)
            },
            // Only a forward that breaks after its peer admitted it is
            // ambiguous.
            Mutation::RetryAmbiguousForward => SimConfig {
                faults: Faults {
                    ambiguous_forwards: 0.1,
                    ..crashing_and_pausing().faults
                },
                ..crashing_and_pausing()
            },
            // Only a handoff aborts work: drains and rebalances hand cells
            // off while forwards run on them.
            Mutation::AbortBouncesStale => SimConfig {
                operator: Operator {
                    drains: 6.0,
                    rebalances: 14.0,
                    ..crashing_and_pausing().operator
                },
                ..crashing_and_pausing()
            },
            // Only a node over its memory ceiling sheds: a swarm draw with the
            // memory model, ten cells and room for few of them.
            Mutation::RetainedOnClose => swarm_before(15, Added::Extras),
            Mutation::LeaseNudgeEcho => SimConfig::calm(),
            // Only a streaming handler sends chunks after its answer.
            Mutation::StreamOneTicket | Mutation::TwoTicketsOneKey => {
                SimConfig::calm().with_extras(0, &[Extra::Streams])
            }
            // Only a handler that throws answers with an error.
            Mutation::ErrorsBypassGate => SimConfig {
                error_probability: 0.2,
                ..crashing_and_pausing()
            },
            _ => crashing_and_pausing(),
        };
        let config = SimConfig {
            mutation: Some(mutation),
            ..base.clone()
        };
        // A watched property counts too: its bug shows it can fire.
        let fired = |config: &SimConfig, seed: u64| -> Vec<&'static str> {
            let outcome = run(seed, config);
            let hits = outcome.violations.iter().chain(&outcome.watched);
            let mut kinds: Vec<&str> = hits.map(|v| v.kind).collect();
            // The validated core's own guard (`TwoTicketsOneKey`).
            let panic = outcome.panic.as_deref().unwrap_or_default();
            if panic.contains(TWO_OUTPUTS_HELD) {
                kinds.push("two-outputs-held");
            }
            kinds
        };
        let mut missing: Vec<&str> = expected.to_vec();
        for seed in 0..80 {
            let caught: Vec<&str> = (fired(&config, seed).into_iter())
                .filter(|kind| missing.contains(kind))
                .collect();
            if caught.is_empty() {
                continue;
            }
            // The bug did it only if the same seed without it does not.
            let unplanted = fired(&base, seed);
            missing.retain(|kind| !caught.contains(kind) || unplanted.contains(kind));
            if missing.is_empty() {
                break;
            }
        }
        assert!(
            missing.is_empty(),
            "{mutation:?}: {missing:?} never fired in 80 seeds, on a seed it passes unplanted"
        );
    }
}
