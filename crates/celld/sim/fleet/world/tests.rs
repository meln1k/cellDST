// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The fleet's tests: the planted bugs it must catch, and a run of each
//! extra.

use super::*;

/// One stale-owner run: n0 serves a cell to a steady writer and keeps its
/// lease throughout. n1's wall clock runs 9.9 s ahead, so it reads n0's
/// 10 s lease as expired and takes the cell, and nothing tells n0. Returns
/// what `props` found, the acknowledged writes n1's log lacks at the end,
/// and how many writes n0 acknowledged.
///
/// A pause cannot make this owner: a node that stops past its lease fences
/// on its first timer when it runs again, before any proof completes.
fn stale_owner_run(
    seed: u64,
    mutation: Option<Mutation>,
) -> (Vec<props::Finding>, Vec<String>, usize) {
    use super::super::node::read_log;
    const CELL: &str = "do:c0";
    let sim = Simulation::new(seed);
    let store = SimStore::new(StoreFaults::default());
    let history = History::default();
    let (disk0, disk1) = (SimDisk::new(), SimDisk::new());
    let directory = Directory::default();
    let start = |name: &str, disk: &SimDisk| {
        start_storage_node(
            &sim,
            name,
            &store,
            disk,
            &history,
            &directory,
            Posture::Bucket.into(),
        )
    };
    store.set_stale_owner_reads(mutation == Some(Mutation::UnverifiedAck));
    let n0 = start("n0", &disk0);
    let answers = Arc::new(Mutex::new(Vec::<props::Answer>::new()));
    let acked = Arc::new(Mutex::new(Vec::<String>::new()));
    let (node, seen, written) = (n0.clone(), answers.clone(), acked.clone());
    sim.domain("client")
        .spawn(async move {
            for write in 1.. {
                let value = format!("w{write}");
                let start_ms = asyncrt::sim::world_wall_ms();
                let (app, body) = (node.app.clone(), value.clone());
                // The request runs on n0, so it stops and resumes with it.
                let served = node
                    .domain
                    .spawn(async move { serve(&app, CELL, "POST", &body).await });
                match served.await {
                    Ok(Served::Answer(_, epoch)) => {
                        written.lock().unwrap().push(value);
                        seen.lock().unwrap().push(props::Answer {
                            cell: CELL.to_string(),
                            node: "n0".into(),
                            epoch,
                            write: true,
                            start_ms,
                            end_ms: asyncrt::sim::world_wall_ms(),
                        });
                    }
                    Ok(_) => asyncrt::sleep(Duration::from_millis(50)).await,
                    Err(_) => return,
                }
            }
        })
        .detach();
    sim.run_for(2_000 + seed.wrapping_mul(7_919) % 3_000);
    let n1 = start("n1", &disk1);
    n1.domain.step_wall_clock(9_900);
    read_log(&sim, &n1, CELL);
    sim.run_for(5_000);
    let log = read_log(&sim, &n1, CELL);
    if std::env::var_os("CELLD_SIM_TRACE").is_some() {
        for line in history.lock().unwrap().iter() {
            eprintln!("{line}");
        }
    }
    let acked = acked.lock().unwrap().clone();
    let lost = acked
        .iter()
        .filter(|value| !log.contains(value))
        .cloned()
        .collect();
    let judged = props::check(
        &store.mutations_with_bodies(),
        &[
            ("n0#0".to_string(), n0.runtimes.clone()),
            ("n1#0".to_string(), n1.runtimes.clone()),
        ],
        &answers.lock().unwrap(),
        true,
    );
    (judged.findings, lost, acked.len())
}

/// A node whose cell a peer took behind its back acknowledges nothing
/// more: every gate ends with a fresh read of the owner record, and the
/// record, unlike the node's lease, says the cell is gone. With that read
/// stale (`Mutation::UnverifiedAck`) the node goes on acknowledging writes
/// that the new owner never restores.
#[test]
fn a_stale_owner_acknowledges_nothing_after_a_takeover() {
    let mut acknowledged = 0;
    for seed in 0..12 {
        let (findings, lost, acked) = stale_owner_run(seed, None);
        acknowledged += acked;
        let enforced: Vec<_> = findings
            .iter()
            .filter(|(kind, _)| props::ENFORCED.contains(kind))
            .collect();
        assert!(enforced.is_empty(), "seed {seed}: {enforced:#?}");
        assert!(
            lost.is_empty(),
            "seed {seed}: n1 lacks acknowledged {lost:?}"
        );
    }
    assert!(
        acknowledged >= 300,
        "only {acknowledged} writes acknowledged"
    );
    let caught = (0..12)
        .filter(|seed| {
            let (findings, _, _) = stale_owner_run(*seed, Some(Mutation::UnverifiedAck));
            findings.iter().any(|(kind, _)| *kind == "ack-unowned")
        })
        .count();
    assert!(
        caught > 0,
        "UnverifiedAck passed ack-unowned for twelve seeds"
    );
    eprintln!("UnverifiedAck caught by ack-unowned in {caught} of 12 seeds");
}

/// Under every fault the seed draws, no acknowledged write is lost, the
/// cells' histories never fork, no epoch has two writers, and the fleet
/// serves again once healed.
#[test]
fn a_fleet_under_faults_keeps_every_acknowledged_write() {
    for seed in 0..3 {
        let outcome = run(seed, None);
        assert!(
            outcome.violations.is_empty(),
            "seed {seed}: {} violations, first {:?}\nfaults: {:#?}",
            outcome.violations.len(),
            &outcome.violations[..outcome.violations.len().min(5)],
            outcome.faults
        );
        assert!(
            outcome.acknowledged >= 100 && outcome.reads >= 50 && outcome.faults.len() >= 6,
            "seed {seed} exercised too little: {} acknowledged writes, {} reads, faults {:#?}",
            outcome.acknowledged,
            outcome.reads,
            outcome.faults
        );
        // The tally sees the core, the state and the bucket.
        for reached in [
            ("effect", "StartRuntime"),
            ("event", "OwnerCasCompleted"),
            ("timer-fired", "NodeLeaseRenew"),
            ("probe", "GateOwnershipConfirmed"),
            ("phase", "resident"),
            ("bucket", "put cells/do:c#/own.json"),
        ] {
            let times = outcome.coverage.get(&(reached.0, reached.1.to_string()));
            assert!(times.is_some(), "seed {seed} never counted {reached:?}");
        }
    }
}

/// Each planted bug fails the check meant for it within a few seeds, so
/// the checks see what they claim to.
#[test]
fn every_planted_bug_is_caught() {
    for (mutation, check) in [
        (Mutation::EarlyAck, "lost-write"),
        (Mutation::BlindCas, "one-writer"),
        (Mutation::BlindCas, "epoch-reuse"),
    ] {
        let caught = (0..16).any(|seed| {
            let outcome = run(seed, Some(mutation));
            outcome
                .violations
                .iter()
                .any(|violation| violation.starts_with(check))
        });
        assert!(caught, "{mutation:?} passed {check} for sixteen seeds");
    }
}

/// A cell whose owner record is lost to someone outside the fleet is
/// refused, not claimed as a new cell, and celld's own repair brings it
/// back with every acknowledged write: liveness needs every cell served
/// again. A node that cannot see the LTX beside the missing record claims
/// over it, and the check on that sees it.
#[test]
fn a_lost_owner_record_is_refused_until_repaired() {
    const LOST_RECORD_KINDS: [&str; 3] = [
        "claim-over-lost-record",
        "ack-record-lost",
        "repair-below-record",
    ];
    let options = NodeOptions {
        extras: Extras {
            lost_record: true,
            ..Default::default()
        },
        ..Posture::Bucket.into()
    };
    for seed in 0..3 {
        let outcome = run_in(seed, None, options);
        assert!(
            outcome.violations.is_empty(),
            "seed {seed}: {:?}\nfaults: {:#?}",
            &outcome.violations[..outcome.violations.len().min(5)],
            outcome.faults
        );
        let hits: Vec<&String> = (outcome.watched.iter())
            .filter(|hit| LOST_RECORD_KINDS.contains(&kind_of(hit)))
            .collect();
        assert!(hits.is_empty(), "seed {seed}: {hits:#?}");
        let noted = |what: &str| outcome.faults.iter().any(|fault| fault.contains(what));
        assert!(
            noted("is lost; it was"),
            "seed {seed} lost no record: {:#?}",
            outcome.faults
        );
    }
    let caught = (0..4).any(|seed| {
        let outcome = run_in(seed, Some(Mutation::HideLtx), options);
        (outcome.watched.iter()).any(|hit| kind_of(hit) == "claim-over-lost-record")
    });
    assert!(
        caught,
        "HideLtx passed claim-over-lost-record for four seeds"
    );
    // Without its gap the repair releases the cell at the newest epoch with
    // LTX, and an epoch that shipped nothing is given out again. Few seeds
    // reach that; these are from a lost-record sweep with the mutation
    // (`CELLD_SIM_MUTATION=ungapped-repair`), seeds 0..13000.
    for seed in [1_879, 6_830] {
        let outcome = run_in(seed, None, options);
        assert!(
            outcome.violations.is_empty(),
            "seed {seed}: {:?}",
            outcome.violations
        );
        let outcome = run_in(seed, Some(Mutation::UngappedRepair), options);
        assert!(
            (outcome.violations.iter()).any(|violation| kind_of(violation) == "one-writer"),
            "seed {seed}: UngappedRepair passed one-writer: {:?}",
            outcome.violations
        );
    }
}

/// A node stopped gracefully hands its cells to its peers and exits
/// drained: the donor takes a successor only once an owner record names
/// it, acquires nothing new while it drains, seals its log, and no
/// acknowledged write is lost on the way. A peer that acknowledges a cell
/// it never acquired is seen by the check on that.
#[test]
fn a_draining_node_hands_its_cells_to_its_peers() {
    // Not `drain-left-record` and `drain-kept-record`: a drain releases
    // only the cells its core holds, and keeps a record on purpose after a
    // failed restore (docs/testing.md).
    const DRAIN_KINDS: [&str; 6] = [
        "handoff-unclaimed",
        "handoff-epoch",
        "claim-while-draining",
        "drain-token-overlap",
        "drain-stalled",
        "stop-unsealed",
    ];
    let options = NodeOptions {
        extras: Extras {
            drain: true,
            ..Default::default()
        },
        ..Posture::Bucket.into()
    };
    // A stop that a fault cuts short drains nothing, so the counts are
    // over the seeds together.
    let (mut drained, mut offers, mut adopted) = (0, 0, 0);
    for seed in 0..4 {
        let outcome = run_in(seed, None, options);
        assert!(
            outcome.violations.is_empty(),
            "seed {seed}: {:?}\nfaults: {:#?}",
            &outcome.violations[..outcome.violations.len().min(5)],
            outcome.faults
        );
        let hits: Vec<&String> = (outcome.watched.iter())
            .filter(|hit| DRAIN_KINDS.contains(&kind_of(hit)))
            .collect();
        assert!(hits.is_empty(), "seed {seed}: {hits:#?}");
        let noted = |what: &str| {
            let with = outcome.faults.iter().filter(|fault| fault.contains(what));
            with.count()
        };
        assert!(
            noted("gracefully") > 0,
            "seed {seed} stopped no node: {:#?}",
            outcome.faults
        );
        let reached = |class, name: &str| {
            let times = outcome.coverage.get(&(class, name.to_string()));
            times.copied().unwrap_or(0)
        };
        drained += noted("drained: true");
        offers += reached("peer-request", "/peer/handoff");
        adopted += reached("event", "SuccessorAdopted");
    }
    assert!(
        drained >= 2 && offers >= 4 && adopted >= 3,
        "{drained} nodes drained, peers took {offers} handoff requests and adopted {adopted} cells"
    );
    let caught = (0..4).any(|seed| {
        let outcome = run_in(seed, Some(Mutation::EagerHandoffAck), options);
        (outcome.watched.iter()).any(|hit| kind_of(hit) == "handoff-unclaimed")
    });
    assert!(
        caught,
        "EagerHandoffAck passed handoff-unclaimed for four seeds"
    );
}

/// Clients arm cells' alarms through the scripted host, and every node runs
/// the wake-entry gate and the waker: each armed alarm fires on its owner,
/// not early and not unarmed, through crashes and store faults, and no
/// acknowledged write is lost on the way. A handler that consumes its
/// alarm without running is seen by alarm-lost.
#[test]
fn alarms_fire_and_survive_faults() {
    // Not alarm-refired: an alarm fires at least once.
    const ALARM_KINDS: [&str; 3] = ["alarm-lost", "alarm-early", "alarm-unarmed"];
    let options = NodeOptions {
        extras: Extras {
            alarms: true,
            ..Default::default()
        },
        ..Posture::Bucket.into()
    };
    let mut fired = 0;
    for seed in 0..3 {
        let outcome = run_in(seed, None, options);
        assert!(
            outcome.violations.is_empty(),
            "seed {seed}: {:?}\nfaults: {:#?}",
            &outcome.violations[..outcome.violations.len().min(5)],
            outcome.faults
        );
        let hits: Vec<&String> = (outcome.watched.iter())
            .filter(|hit| ALARM_KINDS.contains(&kind_of(hit)))
            .collect();
        assert!(hits.is_empty(), "seed {seed}: {hits:#?}");
        let reached = |class, name: &str| {
            let times = outcome.coverage.get(&(class, name.to_string()));
            times.copied().unwrap_or(0)
        };
        assert!(
            reached("effect", "ReconcileWakeEntry") > 0,
            "seed {seed} published no wake entry"
        );
        fired += reached("effect", "FireAlarm");
    }
    assert!(fired >= 30, "three seeds fired {fired} alarms");
    let caught = (0..2).any(|seed| {
        let outcome = run_in(seed, Some(Mutation::SilentAlarm), options);
        (outcome.watched.iter()).any(|hit| kind_of(hit) == "alarm-lost")
    });
    assert!(caught, "SilentAlarm passed alarm-lost for two seeds");
}

/// denoland/celld#308: a node arms a cell's alarm for early in the next
/// minute, crashes just before the minute turns and restarts at once. Its
/// boot scan used to open only the minutes already begun, so the alarm's
/// entry waited for the first periodic scan, a waker tick later, and the
/// alarm fired seconds late. The boot scan now reaches as far as that
/// first periodic one, and the alarm fires on time.
#[test]
fn an_alarm_due_next_minute_fires_on_time_after_a_restart() {
    const CELL: &str = "do:c0";
    // The simulation's wall clock starts on a minute.
    const MINUTE_MS: u64 = 60_000;
    let options = NodeOptions {
        extras: Extras {
            alarms: true,
            ..Default::default()
        },
        ..Posture::Bucket.into()
    };
    let sim = Simulation::new(0);
    let store = SimStore::new(StoreFaults::default());
    let (history, directory, disk) = (History::default(), Directory::default(), SimDisk::new());
    let start = || start_storage_node(&sim, "n0", &store, &disk, &history, &directory, options);
    let n0 = start();
    sim.run_for(MINUTE_MS - 5_000);
    let at_ms = asyncrt::sim::WALL_EPOCH_MS + (MINUTE_MS + 1_000) as i64;
    let app = n0.app.clone();
    sim.block_on(&n0.domain, async move {
        super::super::node::call(&app, CELL, "PUT", &format!("a1@{at_ms}")).await
    })
    .expect("the alarm is armed");
    sim.run_for(MINUTE_MS - 1_500 - sim.now_ms());
    disk.crash();
    n0.domain.crash();
    let n0 = start();
    sim.run_for(MINUTE_MS + 8_000 - sim.now_ms());
    let host = (n0.app.scripted_activity_host.as_ref()).expect("a storage node has a host");
    let fired: Vec<i64> = (host.fired().iter())
        .filter(|fire| fire.token == "a1")
        .map(|fire| fire.world_ms - fire.at_ms)
        .collect();
    assert!(
        matches!(fired[..], [late_ms] if late_ms < 500),
        "the alarm due at {at_ms} fired late by {fired:?} ms after the restart"
    );
}

/// A cell reset while its node's log degrades leaves a tail that only a
/// fold uploads, and the log reopens only once that tail is folded. When
/// every follower that held the tail then loses its disk, the fold used to
/// fail forever, so the cell never served again and the log never
/// reopened. Once every member answers and the leader no longer ships at
/// that log epoch, the fold now declares the loss and goes on. These seeds,
/// fleet posture with epoch GC, each wiped a log's only follower and failed
/// liveness with `no complete follower tail`.
#[test]
fn a_fold_whose_followers_lost_the_tail_declares_the_loss() {
    let options = NodeOptions {
        epoch_gc: true,
        ..Posture::Fleet.into()
    };
    for seed in [323, 709] {
        let outcome = run_in(seed, None, options);
        assert!(
            outcome.violations.is_empty(),
            "seed {seed}: {:?}\nfaults: {:#?}",
            &outcome.violations[..outcome.violations.len().min(5)],
            outcome.faults
        );
        assert!(
            (outcome.losses.iter()).any(|loss| loss["cause"] == "fold"),
            "seed {seed}: no fold declared a loss: {:?}",
            outcome.losses
        );
    }
}
