use celld_sim::known::{Failure, KnownFailures, Verdict};
use celld_sim::{run, Extra, Faults, Mutation, Operator, Outcome, SimConfig};

#[test]
fn calm_fleet_serves_every_request_and_breaks_nothing() {
    for seed in 0..20 {
        let outcome = run(seed, &SimConfig::calm());
        assert!(outcome.passed(), "seed {seed}: {outcome:?}");
        assert!(outcome.halts.is_empty(), "seed {seed}");
        // The audit killed the fleet; only the fresh node is left, and it
        // restored every cell from the bucket.
        assert_eq!(outcome.authoritative, ["n3"], "seed {seed}");
        assert!(
            outcome.stats.restored >= 6,
            "seed {seed}: {:?}",
            outcome.stats
        );
        // With no faults every request is answered, and the run did real
        // work: if nothing was acknowledged, the checks had nothing to see.
        assert_eq!(
            outcome.stats.answered, outcome.stats.requests,
            "seed {seed}"
        );
        assert!(outcome.stats.acked_writes > 100, "seed {seed}: {outcome:?}");
        // Clients pick a random ingress, so most requests run on a node
        // that is not their ingress.
        assert!(
            outcome.stats.forwarded > outcome.stats.requests / 2,
            "seed {seed}: {:?}",
            outcome.stats
        );
        // Handlers' calls left through the gate, Worker requests borrowed
        // resident isolates, and alarms fired.
        assert!(
            outcome.stats.effects > 20,
            "seed {seed}: {:?}",
            outcome.stats
        );
        assert!(
            outcome.stats.workers_resident > 20,
            "seed {seed}: {:?}",
            outcome.stats
        );
        assert!(
            outcome.stats.alarms_fired > 5,
            "seed {seed}: {:?}",
            outcome.stats
        );
    }
}

#[test]
fn fresh_load_samples_do_not_restart_a_full_fleets_capacity_traversal() {
    // Each capacity refusal and re-resolution takes longer than a sample
    // interval. A newer sample must not send the same placement back to a
    // peer that already refused it: two slots must serve three cells by
    // shedding an idle resident, rather than refusing the third forever.
    let config = SimConfig {
        nodes: 2,
        cells: 3,
        max_resident: 1,
        max_activations: 1,
        store_latency_ms: (300, 300),
        alarm_probability: 0.0,
        websocket_probability: 0.0,
        effect_probability: 0.0,
        worker_probability: 0.0,
        operator: Operator::default(),
        ..SimConfig::calm()
    };
    let outcome = run(0, &config);
    assert!(outcome.passed(), "{outcome:?}");
    assert!(
        outcome.probes[celld_logic::Probe::CapacityRefusalRefreshed as usize] > 0,
        "the run no longer refreshes a refused peer"
    );
}

#[test]
fn crashes_and_pauses_lose_no_acknowledged_write() {
    // Processes die, some with their disks, or stall past their leases, and
    // other nodes take their cells over and restore them from the bucket.
    // Every restore must hold every write a client was told succeeded,
    // whether the bucket proved it or, in the fleet posture, the followers.
    let (mut restored, mut fleet_proofs, mut log_recoveries) = (0, 0, 0);
    let (mut retried_recoveries, mut failed) = (0, 0);
    let mut judge = Judge::new();
    for (seed, fleet) in (0..20).flat_map(|seed| [(seed, false), (seed, true)]) {
        let config = SimConfig {
            fleet,
            ..crashing_and_pausing()
        };
        let outcome = run(seed, &config);
        let name = if fleet { "crashes-fleet" } else { "crashes" };
        judge.check(seed, name, &outcome);
        if !outcome.passed() {
            // A known core bug, as `crashing_and_pausing` describes.
            failed += 1;
            continue;
        }
        assert!(
            outcome.stats.crashes > 0,
            "seed {seed}: {:?}",
            outcome.stats
        );
        assert!(
            outcome.stats.acked_writes > 100,
            "seed {seed}: {:?}",
            outcome.stats
        );
        restored += outcome.stats.restored;
        fleet_proofs += outcome.stats.fleet_proofs;
        log_recoveries += outcome.stats.log_recoveries;
        retried_recoveries += outcome
            .coverage
            .get(&("recovering_owner_log", "waiting_owner_log_recovery"))
            .copied()
            .unwrap_or(0);
    }
    judge.finish();
    // Most runs must pass: a run a known bug stopped early proves nothing
    // about lost writes.
    assert!(failed <= 4, "{failed} of 40 runs failed on a known bug");
    // Takeovers happened, so the lost-write check had restores to judge;
    // followers proved writes, and dead leaders' logs were recovered.
    assert!(restored > 100, "only {restored} restores from the bucket");
    assert!(fleet_proofs > 1_000, "only {fleet_proofs} fleet proofs");
    assert!(log_recoveries > 20, "only {log_recoveries} log recoveries");
    // A recovery failed and the cell waited to retry it.
    assert!(retried_recoveries > 0, "no failed log recovery");
}

/// What `SimConfig::swarm` drew only after a pinned seed was found, oldest
/// first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Added {
    SlowStarts,
    PublishFailures,
    ReuseFailures,
    RecoveryLimits,
    BackgroundAlarms,
    LostRecords,
    Condemns,
    DrainGrace,
    StorageFailures,
    AlarmResidency,
    AmbiguousForwards,
}

/// A swarm seed's configuration as it was before `added`: without it and
/// everything added since, always including the extras, mixed TTLs and
/// misreported releases, the newest (`SimConfig::swarm_without_extras`).
/// Each draws from streams of its own, so without them the seed runs
/// exactly as it did when it was found. A new draw is a new last variant,
/// undone here.
fn swarm_before(seed: u64, added: Added) -> SimConfig {
    let mut config = SimConfig::swarm_without_extras(seed);
    if added <= Added::SlowStarts {
        config.faults.slow_starts = 0.0;
    }
    if added <= Added::PublishFailures {
        config.faults.publish_failures = 0.0;
    }
    if added <= Added::ReuseFailures {
        config.faults.reuse_failures = 0.0;
    }
    if added <= Added::RecoveryLimits {
        config.log_recovery_attempts = 240;
    }
    if added <= Added::BackgroundAlarms {
        config.background_alarms = 0.0;
    }
    if added <= Added::LostRecords {
        config.faults.lost_records = 0.0;
    }
    if added <= Added::Condemns {
        config.faults.condemns = 0.0;
    }
    if added <= Added::DrainGrace {
        config.drain_grace_ms = 0;
    }
    if added <= Added::StorageFailures {
        config.faults.storage_failures = 0.0;
    }
    if added <= Added::AlarmResidency {
        config.alarm_resident_ms = SimConfig::QUICK_ALARM_RESIDENT_MS;
        config.far_alarms = 0.0;
    }
    if added <= Added::AmbiguousForwards {
        config.faults.ambiguous_forwards = 0.0;
    }
    config
}

#[test]
fn a_restore_links_only_the_epoch_a_paged_epoch_continued() {
    // In each seed a fenced owner's last upload, after a pause or suspend,
    // ends exactly at a paged epoch's cut, in an epoch that was empty when
    // the paged epoch restored. A restore that linked it on the cut alone
    // opened writes no database ever held in that order (swarm 240955).
    // Fresh output ownership reads, the core clock advancing on a late
    // ownership answer, reads released on the node lease and remote routes
    // refreshed ahead of their lease changed older witnesses' schedules, as
    // did background ownership reads on lease renewals, and renewals that
    // skip a cell whose read is young. These still
    // exercise the source check, not just a restore.
    // 2389 took the path too until wake maintenance reported covered
    // alarms.
    for seed in [2_348, 10_117] {
        let outcome = run(seed, &swarm_before(seed, Added::SlowStarts));
        assert!(outcome.passed(), "seed {seed}: {:?}", outcome.violations);
        assert!(outcome.stats.paged > 0, "seed {seed} paged no restore");
        // The seed still reaches the case: a restore passes the stale epoch
        // by its marker's source, rather than missing it some other way.
        assert!(
            outcome.stats.passed_by_source > 0,
            "seed {seed} passed no epoch by source"
        );
    }
}

#[test]
fn a_failed_alarm_handler_keeps_a_newer_uncovered_alarm_from_eviction() {
    // A cell's alarm handler outlives its deadline while a request arms the
    // cell for later. The deadline re-arms the fired alarm; marked covered, the cell
    // was evicted with the newer alarm in its database and no wake entry
    // for it.
    let seed = 47;
    let outcome = run(seed, &swarm_before(seed, Added::SlowStarts));
    assert!(outcome.passed(), "{:?}", outcome.violations);
    let rearmed = outcome.probes[celld_logic::Probe::AlarmRearmedOverUncovered as usize];
    assert!(
        rearmed > 0,
        "the seed no longer re-arms over an uncovered alarm"
    );
}

#[test]
fn a_failed_start_closes_the_database_its_restore_opened() {
    // A runtime fails to start after its restore. Parked dormant with that
    // database open, the cell's next epoch opened beside it: the leaked
    // replica held its memory for good (30: the node shed forever and c2
    // was never served) and a restart listed both epochs, queueing the
    // cell twice.
    for seed in [7, 30] {
        let outcome = run(seed, &swarm_before(seed, Added::SlowStarts));
        assert!(outcome.passed(), "{seed}: {:?}", outcome.violations);
        let failed = outcome.probes[celld_logic::Probe::StartFailed as usize];
        assert!(failed > 0, "{seed} no longer fails a start");
    }
}

#[test]
fn a_start_that_outlives_its_deadline_fails_its_callers_and_still_ends() {
    // A slow start passes the core's 15 s operation deadline (10: n1 starts
    // c5 at t=634 and reports it at t=18902; 51: c1 on n1, 19 s). The shell
    // cannot cancel a start, so the core fails the callers, keeps the
    // operation, and takes the late completion.
    for seed in [10, 51] {
        let outcome = run(seed, &swarm_before(seed, Added::PublishFailures));
        assert!(outcome.passed(), "{seed}: {:?}", outcome.violations);
        let timed_out = outcome.probes[celld_logic::Probe::StartTimedOut as usize];
        assert!(timed_out > 0, "{seed} no longer times a start out");
    }
}

#[test]
fn a_failed_publish_stops_the_runtime_it_started() {
    // A started runtime fails to publish (32: c2 on n1 at t=355; 74). The
    // core fails the callers and stops the runtime with a cleanup stop,
    // which proves and closes its database before the cell parks.
    for seed in [32, 74] {
        let outcome = run(seed, &swarm_before(seed, Added::ReuseFailures));
        assert!(outcome.passed(), "{seed}: {:?}", outcome.violations);
        let failed = outcome.probes[celld_logic::Probe::PublishFailed as usize];
        assert!(failed > 0, "{seed} no longer fails a publish");
    }
}

#[test]
fn alarm_wakes_wait_for_an_inflight_balancing_handoff() {
    // A wake used to bypass the handoff reservation. Its late ReleaseOwner
    // reply then replaced Restoring (477773) or Cleaning (4839226) with
    // ReadingOwner, so the real completion was dropped and its database
    // stayed open beside the cell's later epochs.
    {
        // 1826 took this path until wake maintenance reported covered
        // alarms; 548 takes it now.
        let seed = 548;
        let outcome = run(seed, &swarm_before(seed, Added::SlowStarts));
        assert!(outcome.passed(), "seed {seed}: {outcome:?}");
        assert!(
            outcome.probes[celld_logic::Probe::WakeDuringHandoff as usize] > 0,
            "seed {seed} no longer wakes a cell during handoff"
        );
        assert!(
            !outcome
                .watched
                .iter()
                .any(|w| w.kind == "dormant-replica-open"),
            "seed {seed}: {:?}",
            outcome.watched
        );
    }
}

#[test]
fn a_resume_that_cannot_reuse_its_database_fails_and_restores_later() {
    // After a clean reload a node claims a cell to resume its database in
    // place, and reusing the file fails (8 and 278). The core fails the
    // resume's callers and settles the resume; the next claim restores
    // from the bucket.
    for seed in [8, 278] {
        let outcome = run(seed, &swarm_before(seed, Added::RecoveryLimits));
        assert!(outcome.passed(), "{seed}: {:?}", outcome.violations);
        let failed = outcome.probes[celld_logic::Probe::ResumeFailed as usize];
        assert!(failed > 0, "{seed} no longer fails a resume");
    }
}

#[test]
fn an_activation_gives_up_after_its_last_failed_log_recovery() {
    // With a low recovery limit, a dead owner's log recoveries fail as
    // often as the limit allows (470, 593). The core gives up on the
    // activation and fails its callers, and a later request starts over.
    for seed in [470, 593] {
        let outcome = run(seed, &swarm_before(seed, Added::Condemns));
        assert!(outcome.passed(), "{seed}: {:?}", outcome.violations);
        let gave_up = outcome.probes[celld_logic::Probe::LogRecoveryGaveUp as usize];
        assert!(gave_up > 0, "{seed} no longer gives up a log recovery");
    }
}

#[test]
fn records_lost_often_route_to_a_live_owner_and_wait_out_a_dead_ones_lease() {
    // Records of two cells are lost 20 times a minute while nodes crash
    // twice a minute. A peer that finds one lost routes to the newest
    // LTX's uploader while its lease is live, and that owner finds the loss
    // on its own ownership read and repairs at its own epoch; once the
    // lease is dead, the peer holds the record for a lease and then
    // repairs past the gap. A repair under a live owner would let it
    // answer on an ownership read the repair made stale:
    // answer-after-repair. Without crashes no peer ever holds a record.
    let config = SimConfig {
        fleet: true,
        cells: 2,
        faults: Faults {
            lost_records: 20.0,
            ..SimConfig::crashing(2.0).faults
        },
        ..SimConfig::crashing(2.0)
    };
    let mut taken = [0; 5];
    for seed in [8, 20] {
        let outcome = run(seed, &config);
        assert!(outcome.passed(), "{seed}: {:?}", outcome.violations);
        for (count, probe) in taken.iter_mut().zip([
            celld_logic::Probe::LostRecordRoutedToOwner,
            celld_logic::Probe::LostRecordRepairedByOwner,
            celld_logic::Probe::LostRecordRepaired,
            celld_logic::Probe::LostRecordHeld,
            celld_logic::Probe::LostRecordRefused,
        ]) {
            *count += outcome.probes[probe as usize];
        }
    }
    assert!(taken.iter().all(|&count| count > 0), "{taken:?}");
}

#[test]
fn a_covered_report_of_the_held_alarm_keeps_an_eviction_proof() {
    // Wake maintenance reports the alarm a cell already holds once its
    // entry covers it, and that report can land while the cell's eviction
    // proves it durable (147, 433). It is no new demand, so the eviction
    // goes on (`AlarmConfirmedEviction`).
    for seed in [147, 433] {
        let outcome = run(seed, &SimConfig::swarm_without_extras(seed));
        assert!(outcome.passed(), "{seed}: {:?}", outcome.violations);
        let confirmed = outcome.probes[celld_logic::Probe::AlarmConfirmedEviction as usize];
        assert!(confirmed > 0, "{seed} no longer confirms an eviction");
    }
}

#[test]
fn a_background_alarm_write_cancels_an_eviction_proof() {
    // A request's handler leaves a background task that re-arms the alarm
    // after the request ended, while the cell's eviction proves it durable
    // (53, 90; 67 until wake maintenance reported covered alarms). The
    // alarm is not covered, so the core cancels the eviction and keeps the
    // cell.
    for seed in [53, 90] {
        let outcome = run(seed, &swarm_before(seed, Added::LostRecords));
        assert!(outcome.passed(), "{seed}: {:?}", outcome.violations);
        let cancelled = outcome.probes[celld_logic::Probe::AlarmCancelledEviction as usize];
        assert!(
            cancelled > 0,
            "{seed} no longer cancels an eviction for an alarm"
        );
    }
}

#[test]
fn a_walk_down_recuts_when_an_activating_cell_lands_after_its_cut() {
    // A node latches on memory with a claim in flight. The cut evicts one
    // cell, the claimed cell's memory lands, and the next sample reads flat. The futility stop
    // took that for zero yield and held the latch for good, one eviction
    // short of the resume line, so the evicted cell was never served.
    let seed = 15;
    let outcome = run(seed, &swarm_before(seed, Added::SlowStarts));
    assert!(outcome.passed(), "{:?}", outcome.violations);
    let recut = outcome.probes[celld_logic::Probe::ShedRecutAfterActivationLanded as usize];
    assert!(
        recut > 0,
        "the seed no longer stops on a cut taken mid-activation"
    );
}

#[test]
fn a_bucket_slower_than_the_lease_never_grants_authority() {
    // A lease write that takes longer than the TTL lands already expired.
    // The core must notice and keep retrying, never believing it holds a
    // lease that peers already consider dead. With nothing held, there is
    // nothing to fence, so no node halts either, and nothing is served.
    // That breaks no safety property, but the liveness checks must say so:
    // a fleet that serves nothing is not working.
    let config = SimConfig {
        store_latency_ms: (1_600, 1_600),
        ..SimConfig::calm()
    };
    let outcome = run(7, &config);
    assert_eq!(outcome.panic, None);
    let kinds: Vec<_> = outcome.violations.iter().map(|v| v.kind).collect();
    // Every cell, once in the probe and once in the audit.
    assert_eq!(kinds, ["liveness"; 12], "{:?}", outcome.violations);
    assert!(outcome.authoritative.is_empty());
    assert!(outcome.halts.is_empty());
    assert_eq!(outcome.stats.answered, 0);
    assert_eq!(outcome.stats.acked_writes, 0);
}

#[test]
fn a_seed_replays_exactly() {
    for config in [SimConfig::calm(), SimConfig::crashing(6.0)] {
        let traced = SimConfig {
            trace: true,
            ..config.clone()
        };
        for seed in [0, 1, 17, 12_345] {
            let first = run(seed, &config);
            assert_eq!(first.trace_hash, run(seed, &config).trace_hash);
            // Tracing only records; it must not change the schedule.
            assert_eq!(first.trace_hash, run(seed, &traced).trace_hash);
        }
        // And the seed matters: a different seed draws a different run.
        assert_ne!(run(0, &config).trace_hash, run(1, &config).trace_hash);
    }
}

#[test]
fn a_swarm_seed_replays_its_configuration_and_its_run() {
    // In a swarm the seed also draws the configuration, so one number
    // still reproduces a failure.
    for seed in [0, 3, 1_562] {
        let first = run(seed, &SimConfig::swarm(seed));
        assert_eq!(
            first.trace_hash,
            run(seed, &SimConfig::swarm(seed)).trace_hash
        );
    }
    let shapes: std::collections::BTreeSet<_> = (0..20)
        .map(|seed| {
            let config = SimConfig::swarm(seed);
            (
                config.nodes,
                config.cells,
                config.ttl_ms,
                config.max_resident,
            )
        })
        .collect();
    assert!(shapes.len() > 10, "swarm barely varies: {shapes:?}");
}

/// The crashing fleet, whose processes also pause past their leases:
/// fresh ownership reads must refuse outputs from a superseded owner,
/// and reset must retire any in-flight alarm.
fn crashing_and_pausing() -> SimConfig {
    let base = SimConfig::crashing(6.0);
    SimConfig {
        websocket_probability: 0.0,
        faults: Faults {
            pauses: 6.0,
            max_pause_ms: 2 * base.ttl_ms,
            suspend_probability: 0.3,
            ..base.faults.clone()
        },
        ..base
    }
}

/// The seeds known to fail, and exactly how (`crates/sim/src/known.rs`).
const KNOWN_FAILURES: &str = include_str!("../known-failures.txt");

/// Judges each run against the known failures. It fails once, at the end,
/// with every run that did not fail as listed and the line the list needs
/// for it, so one run of the suite shows the whole change to the list.
struct Judge {
    known: KnownFailures,
    wrong: Vec<String>,
}

impl Judge {
    fn new() -> Self {
        let known = KnownFailures::parse(KNOWN_FAILURES).expect("known-failures.txt");
        Self {
            known,
            wrong: Vec::new(),
        }
    }

    /// Judge one run of `config`; whether it passed or failed as listed.
    fn check(&mut self, seed: u64, config: &str, outcome: &Outcome) -> bool {
        let verdict = self.known.judge(seed, config, outcome);
        let needed = Failure::of(outcome).map_or("nothing".into(), |f| f.line(seed, config));
        match &verdict {
            Verdict::New { .. } => self.wrong.push(format!(
                "NEW: {needed}: {:?} {:?}",
                outcome.panic, outcome.violations
            )),
            Verdict::Stale { listed } => self.wrong.push(format!(
                "STALE: passed, but listed: {}",
                listed.line(seed, config)
            )),
            Verdict::Passed | Verdict::Known => {}
        }
        verdict.ok()
    }

    fn finish(self) {
        assert!(self.wrong.is_empty(), "{}", self.wrong.join("\n"));
    }
}

/// The `State::validate` failures of this core, deliberately not fixed
/// here. The known failures may stop on these and no other.
///
/// - The first two are fixed upstream on the `dst` branch (`ea471ee`,
///   `e46a685`).
/// - A cancel of the last request for a cell whose ownership a restarted
///   node is still confirming drops the cell to `Inactive` without leaving
///   the confirming set.
/// - A drain that begins while an eviction is already in flight counts it
///   against `max_releases` on top of a full batch.
/// - A node that loses its lease while a cell's handoff is in flight, and
///   then gets a request for that cell, fences the cell inside the pipeline.
/// - A startup scan that finds two live epochs of one cell on disk counts
///   both as occupied, and can queue the cell for activation twice.
const KNOWN_CORE_PANICS: [&str; 7] = [
    "has no owning slot",
    "left the owner read in Fenced",
    "left the owner read in Inactive",
    "exceeds release ceiling",
    "is outside the pipeline in Fenced",
    "disagrees with the walk",
    "is queued twice",
];

/// The properties the core's known bugs break (`docs/testing.md`). The
/// known failures may break these and no other.
///
/// - `liveness` and `alarm-not-fired`: a node whose memory walk-down wedged
///   refuses every new cell; and, for `liveness`, a condemned heap's swap
///   that waits on a WebSocket handler it admitted after its cancel, whose
///   gate it refuses (swarm 3546).
/// - `uncovered-alarm`: a background alarm write reported after an
///   eviction's proof answered, which does not abandon the eviction's stop.
///
/// Safety failures repaired by this campaign must never be listed again.
const KNOWN_CORE_KINDS: [&str; 3] = ["liveness", "alarm-not-fired", "uncovered-alarm"];

/// The configuration a list line names.
fn config_named(name: &str, seed: u64) -> SimConfig {
    match name {
        "swarm" => SimConfig::swarm(seed),
        "chaos" => SimConfig::chaos(),
        "true-clocks" => chaos_with_true_clocks(),
        "crashes" => crashing_and_pausing(),
        "crashes-fleet" => SimConfig {
            fleet: true,
            ..crashing_and_pausing()
        },
        _ => panic!("the list names an unknown configuration {name:?}"),
    }
}

#[test]
fn the_known_failures_are_known_core_bugs() {
    // Each listed failure must be one of the documented bugs: a new kind of
    // failure is traced and described before it is listed, and a known
    // kind is listed only where its bug can happen.
    let known = KnownFailures::parse(KNOWN_FAILURES).expect("known-failures.txt");
    for (seed, name, failure) in known.failures() {
        let panic_known = (failure.panic.as_ref())
            .is_none_or(|panic| KNOWN_CORE_PANICS.iter().any(|bug| panic.contains(bug)));
        let kinds_known = (failure.kinds.iter()).all(|k| KNOWN_CORE_KINDS.contains(&k.as_str()));
        assert!(panic_known && kinds_known, "{seed} {name}: {failure:?}");
        // Also reject a list entry naming a configuration the suite does
        // not know. The remaining kinds can happen in every configuration.
        config_named(name, seed);
    }
}

/// Chaos with true clocks: no skew, no steps, no suspends.
fn chaos_with_true_clocks() -> SimConfig {
    let chaos = SimConfig::chaos();
    SimConfig {
        faults: Faults {
            max_skew_ms: 0,
            clock_steps: 0.0,
            suspend_probability: 0.0,
            ..chaos.faults.clone()
        },
        ..chaos
    }
}

#[test]
fn every_fault_at_once_breaks_nothing_but_the_known_core_bugs() {
    // Chaos runs every fault together, and once more with true clocks, so
    // no stale read is excused; the swarm draws a different mix and fleet
    // shape per seed. All must break no property, and the faults must
    // actually have happened, or the runs proved nothing.
    let configs = (0..20)
        .map(|seed| (seed, "chaos", SimConfig::chaos()))
        .chain((0..10).map(|seed| (seed, "true-clocks", chaos_with_true_clocks())))
        .chain((0..40).map(|seed| (seed, "swarm", SimConfig::swarm(seed))));
    let mut judge = Judge::new();
    let (mut clean, mut total) = (0, 0);
    let mut faulted = celld_sim::Stats::default();
    let mut entered = std::collections::BTreeSet::new();
    for (seed, name, config) in configs {
        let outcome = run(seed, &config);
        entered.extend(outcome.coverage.keys().map(|(_, to)| *to));
        judge.check(seed, name, &outcome);
        total += 1;
        clean += u32::from(outcome.passed());
        faulted.pauses += outcome.stats.pauses;
        faulted.partitions += outcome.stats.partitions;
        faulted.store_failures += outcome.stats.store_failures;
        faulted.crashes += outcome.stats.crashes;
        faulted.cancelled += outcome.stats.cancelled;
        faulted.evicted += outcome.stats.evicted;
        faulted.drains += outcome.stats.drains;
        faulted.handed_off += outcome.stats.handed_off;
        faulted.resumed += outcome.stats.resumed;
        faulted.sockets += outcome.stats.sockets;
        faulted.deploys += outcome.stats.deploys;
        faulted.alarms_fired += outcome.stats.alarms_fired;
        faulted.alarms_proven += outcome.stats.alarms_proven;
        faulted.wake_hints += outcome.stats.wake_hints;
        faulted.shedding_samples += outcome.stats.shedding_samples;
        faulted.errors += outcome.stats.errors;
    }
    judge.finish();
    // Most seeds run to the end and through the liveness audit.
    assert!(
        clean * 4 > total * 3,
        "only {clean} of {total} seeds ran clean"
    );
    assert!(faulted.pauses > 20, "{faulted:?}");
    assert!(faulted.partitions > 10, "{faulted:?}");
    assert!(faulted.store_failures > 500, "{faulted:?}");
    assert!(faulted.crashes > 10, "{faulted:?}");
    // So did the operator's work: clients gave up, cells were evicted,
    // drained nodes handed cells to their peers, and preserved nodes'
    // replacements resumed databases in place, handlers opened WebSockets,
    // nodes moved their cells onto new application generations, alarms
    // fired, wake scans hinted cells whose alarms came due, nodes over
    // their memory ceiling shed cells, and handlers answered with errors.
    assert!(faulted.cancelled > 500, "{faulted:?}");
    assert!(faulted.evicted > 20, "{faulted:?}");
    assert!(faulted.drains > 10, "{faulted:?}");
    assert!(faulted.handed_off > 20, "{faulted:?}");
    assert!(faulted.resumed > 10, "{faulted:?}");
    assert!(faulted.sockets > 20, "{faulted:?}");
    assert!(faulted.deploys > 20, "{faulted:?}");
    assert!(faulted.alarms_fired > 100, "{faulted:?}");
    // Most handler commits were proven, so `lost-handler-write` had
    // something to judge.
    assert!(
        faulted.alarms_proven * 2 > faulted.alarms_fired,
        "{faulted:?}"
    );
    assert!(faulted.wake_hints > 100, "{faulted:?}");
    assert!(faulted.shedding_samples > 100, "{faulted:?}");
    assert!(faulted.errors > 100, "{faulted:?}");
    // And between them, the cores went through every phase a cell has, so
    // every check had each phase to judge. A failed log recovery is too rare
    // here; the crash test covers it.
    let never: Vec<&str> = celld_sim::coverage::PHASES
        .into_iter()
        .filter(|phase| *phase != "waiting_owner_log_recovery" && !entered.contains(phase))
        .collect();
    assert!(never.is_empty(), "phases never entered: {never:?}");
    // And `coverage::name` names no phase outside the list, which this
    // check would otherwise never ask about.
    let unlisted: Vec<&str> = (entered.iter().copied())
        .filter(|phase| !celld_sim::coverage::PHASES.contains(phase))
        .collect();
    assert!(
        unlisted.is_empty(),
        "phases missing from PHASES: {unlisted:?}"
    );
}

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
            Mutation::RetainedOnClose => SimConfig::swarm_without_extras(15),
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
            if panic.contains("two outputs held") {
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
