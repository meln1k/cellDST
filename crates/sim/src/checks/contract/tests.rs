//! The contract's properties, each fed the broken step it is for.

use celld_logic::wake::AlarmSnapshot;
use celld_logic::{
    CasOutcome, Channel, EvictSuccess, Failure, HaltReason, OwnershipBasis, RestoreSpec,
    RuntimeFailure, WorkerRoute,
};

use super::super::ledger::tests::Books;
use super::*;

const WHO: &str = "n0#1";

/// A core's step that leaves `books`: the event it took and the
/// effects it returned.
fn step_leaving(checker: &mut Checker, books: &Books, event: Event, effects: &[Effect]) {
    let asked = checker.core_asked(WHO, &event, |_| true);
    checker.core_answered(0, WHO, asked, effects, &books.ledger());
}

/// A step that leaves the books in order.
fn step(checker: &mut Checker, event: Event, effects: &[Effect]) {
    step_leaving(checker, &Books::default(), event, effects);
}

fn request(request: RequestId) -> Event {
    let cell = "c0".to_string();
    Event::Request { request, cell }
}

fn local(request: RequestId) -> Effect {
    let result = Ok(Route::Local);
    Effect::Complete { request, result }
}

fn output(request: RequestId) -> Event {
    Event::Output {
        request,
        channel: Channel::Response,
        position: None,
        observed: None,
        epoch: None,
    }
}

fn release(request: RequestId) -> Effect {
    Effect::Release {
        request,
        channel: Channel::Response,
        result: Ok(OwnershipBasis::Read),
    }
}

fn start(op: OpId) -> Effect {
    let (cell, epoch) = ("c0".to_string(), 1);
    Effect::StartRuntime { op, cell, epoch }
}

fn stop(op: OpId, cause: StopCause) -> Effect {
    Effect::StopRuntime {
        op,
        cell: "c0".to_string(),
        epoch: 1,
        cause,
        bounded: false,
    }
}

fn restore(op: OpId) -> Effect {
    Effect::Restore {
        op,
        cell: "c0".to_string(),
        spec: RestoreSpec {
            epoch: 1,
            fresh: true,
            took_over: false,
            resume_local: false,
            prior: None,
        },
    }
}

fn fire(op: OpId) -> Effect {
    Effect::FireAlarm {
        op,
        cell: "c0".to_string(),
        epoch: 1,
        scheduled_ms: 0,
    }
}

/// The steps of one process: each event, and the effects the core
/// returned for it.
type Steps = Vec<(Event, Vec<Effect>)>;

const EVICT: StopCause = StopCause::Evict { rebalance: false };

#[test]
fn a_core_that_keeps_its_contract_is_not_watched() {
    let mut checker = Checker::default();
    checker.claim_applied(0, "c0", 1, "n0");
    step(&mut checker, request(1), &[restore(1), start(2)]);
    step(&mut checker, Event::BeginPreserve, &[local(1)]);
    step(&mut checker, output(1), &[release(1)]);
    let ensure = Effect::EnsureDurable {
        op: 3,
        cell: "c0".to_string(),
        epoch: 1,
        revocable: true,
    };
    step(&mut checker, Event::BeginPreserve, &[ensure]);
    let proved = Event::DurabilityChecked {
        op: 3,
        result: Ok(()),
    };
    step(&mut checker, proved, &[stop(4, EVICT)]);
    step(&mut checker, request(2), &[start(5), fire(6)]);
    let finished = Event::AlarmFinished {
        op: 6,
        cell: "c0".to_string(),
        epoch: 1,
        now_ms: 0,
        now_mono_ms: 0,
        result: Err(Failure::Definite),
    };
    step(&mut checker, finished, &[fire(7)]);
    assert_eq!(checker.watched_kinds(), [] as [&str; 0]);
}

/// The planted bugs of `cell-op-reply-dropped` and
/// `release-during-own-repair` are in the core, so these hand each the
/// step it is for: a second release that overwrote the slot of one in
/// flight, whose completion then finds its op still indexed; and
/// `may_release` without its `restoring` arm.
#[test]
fn a_dropped_reply_and_a_release_under_repair_are_watched() {
    let released = Event::OwnerReleased {
        op: 5,
        result: Ok(CasOutcome::Applied),
    };
    let indexed = Books {
        ops: BTreeMap::from([(5, "c0".to_string())]),
        ..Books::default()
    };
    let mut checker = Checker::default();
    step_leaving(&mut checker, &indexed, released.clone(), &[]);
    assert_eq!(checker.watched_kinds(), ["cell-op-reply-dropped"]);
    // Consumed, or never indexed before the step: nothing.
    let mut checker = Checker::default();
    step_leaving(&mut checker, &Books::default(), released.clone(), &[]);
    let asked = checker.core_asked(WHO, &released, |_| false);
    checker.core_answered(0, WHO, asked, &[], &indexed.ledger());
    assert_eq!(checker.watched_kinds(), [] as [&str; 0]);

    let release = Effect::ReleaseOwner {
        op: 8,
        cell: "c0".to_string(),
        epoch: 1,
    };
    let repairing = Books {
        repair: Some(7),
        ..Books::default()
    };
    let mut checker = Checker::default();
    step_leaving(
        &mut checker,
        &repairing,
        Event::BeginPreserve,
        std::slice::from_ref(&release),
    );
    assert_eq!(checker.watched_kinds(), ["release-during-own-repair"]);
    // A release after the repair definitely failed clears it first.
    let mut checker = Checker::default();
    let failed = Event::OwnerRepaired {
        op: 7,
        result: Err(Failure::Definite),
    };
    step_leaving(&mut checker, &Books::default(), failed, &[release]);
    assert_eq!(checker.watched_kinds(), [] as [&str; 0]);
}

#[test]
fn each_broken_effect_is_watched() {
    let halt = Effect::Halt {
        code: 3,
        reason: HaltReason::NodeLeaseExpired,
    };
    let remote = |epoch| Effect::Complete {
        request: 1,
        result: Ok(Route::Remote {
            node: "n1".to_string(),
            addr: "n1".to_string(),
            epoch,
            peer_protocol: 1,
        }),
    };
    let discard = Effect::DiscardLocal {
        cell: "c0".to_string(),
        epoch: 1,
    };
    let resume = Effect::Restore {
        op: 2,
        cell: "c0".to_string(),
        spec: RestoreSpec {
            epoch: 2,
            fresh: false,
            took_over: false,
            resume_local: true,
            prior: Some("n0".to_string()),
        },
    };
    let finished = Effect::EvictionFinished {
        request: 9,
        result: Ok(EvictSuccess::Evicted),
    };
    let admitted = Effect::EvictionAdmission {
        request: 9,
        result: Ok(EvictionAdmission::Pending),
    };
    let verify = Effect::VerifyOwnership {
        op: 1,
        cell: "c0".to_string(),
        epoch: 1,
    };
    let unproven_route = Effect::Complete {
        request: 1,
        result: Err(RequestError::DurabilityUnproven),
    };
    let unproven = Event::DurabilityChecked {
        op: 3,
        result: Err(RuntimeFailure::Failed),
    };
    // Each case: the kind, and the steps of a core that breaks it.
    let cases: Vec<(&str, Steps)> = vec![
        (
            "answer-unasked",
            vec![(Event::BeginPreserve, vec![local(1)])],
        ),
        (
            "answered-twice",
            vec![(request(1), vec![local(1), local(1)])],
        ),
        ("route-unclaimed", vec![(request(1), vec![remote(2)])]),
        ("route-unproven", vec![(request(1), vec![unproven_route])]),
        (
            "release-unheld",
            vec![(request(1), vec![local(1), release(1)])],
        ),
        (
            "ack-after-stop",
            vec![
                (request(1), vec![local(1)]),
                (output(1), vec![stop(2, StopCause::Reset), release(1)]),
            ],
        ),
        ("ack-after-stop", vec![(output(1), vec![release(1)])]),
        ("evicted-unproven", vec![(unproven, vec![stop(4, EVICT)])]),
        (
            "runtime-duplicated",
            vec![(request(1), vec![start(1), start(2)])],
        ),
        (
            "epoch-restored-twice",
            vec![(request(1), vec![restore(1), restore(2)])],
        ),
        (
            "stale-op",
            vec![(request(1), vec![start(1), stop(1, StopCause::Reset)])],
        ),
        ("stale-op", vec![(request(1), vec![start(1), verify])]),
        (
            "eviction-unadmitted",
            vec![(Event::BeginPreserve, vec![finished.clone()])],
        ),
        (
            "eviction-unadmitted",
            vec![(
                Event::BeginPreserve,
                vec![admitted, finished.clone(), finished],
            )],
        ),
        ("alarm-overlap", vec![(request(1), vec![fire(1), fire(2)])]),
        (
            "resume-discarded",
            vec![(request(1), vec![discard]), (request(2), vec![resume])],
        ),
        ("fence-incomplete", vec![(request(1), vec![halt.clone()])]),
        (
            "fence-incomplete",
            vec![(request(1), vec![local(1)]), (output(1), vec![halt])],
        ),
    ];
    for (kind, steps) in cases {
        let mut checker = Checker::default();
        for (event, effects) in steps {
            step(&mut checker, event, &effects);
        }
        assert_eq!(checker.watched_kinds(), [kind], "{kind}");
    }
    // A capacity placement names no owner, so it needs no claim.
    let mut checker = Checker::default();
    step(&mut checker, request(1), &[remote(0)]);
    assert_eq!(checker.watched_kinds(), [] as [&str; 0]);
}

#[test]
fn each_grant_without_a_live_lease_is_watched() {
    let lapsed = Books {
        unauthoritative: true,
        ..Books::default()
    };
    let worker = Effect::CompleteWorker {
        request: 1,
        route: Some(WorkerRoute {
            cell: "c0".to_string(),
            epoch: 1,
        }),
    };
    let asked = Event::WorkerRequest { request: 1 };
    let cases = [
        ("local-route-unauthoritative", request(1), local(1)),
        ("worker-route-unauthoritative", asked, worker),
        ("alarm-unauthoritative", Event::BeginPreserve, fire(1)),
    ];
    for (kind, event, effect) in cases {
        let mut checker = Checker::default();
        step_leaving(&mut checker, &lapsed, event, &[effect]);
        assert_eq!(checker.watched_kinds(), [kind]);
    }
    // An output is a grant unless the step that releases it took the
    // proof of its gate.
    let verified = Event::OwnershipVerified {
        op: 1,
        result: Ok(()),
        now_mono_ms: 0,
    };
    let cases: [(Event, &[&str]); 2] = [
        (Event::BeginPreserve, &["output-unauthoritative"]),
        (verified, &[]),
    ];
    for (releasing, expected) in cases {
        let mut checker = Checker::default();
        step(&mut checker, request(1), &[local(1)]);
        step(&mut checker, output(1), &[]);
        step_leaving(&mut checker, &lapsed, releasing, &[release(1)]);
        assert_eq!(checker.watched_kinds(), expected);
    }
}

#[test]
fn a_claim_or_a_reconcile_the_ledger_forbids_is_watched() {
    let claim = Effect::CasOwner {
        op: 1,
        cell: "c0".to_string(),
        guard: CasGuard::Absent,
        epoch: 1,
        takeover: false,
    };
    let reconcile = Effect::ReconcileWakeEntry {
        cell: "c0".to_string(),
        alarm: AlarmSnapshot::without_wake(None),
    };
    let draining = Books {
        draining: true,
        ..Books::default()
    };
    let left = Books {
        phase: Some(Phase::Dormant { epoch: 1 }),
        ..Books::default()
    };
    let cases: [(&Books, &Effect, &[&str]); 4] = [
        (&draining, &claim, &["claim-while-draining"]),
        (&left, &reconcile, &["wake-reconciled-unowned"]),
        (&Books::default(), &claim, &[]),
        (&Books::default(), &reconcile, &[]),
    ];
    for (books, effect, expected) in cases {
        let mut checker = Checker::default();
        let effects = std::slice::from_ref(effect);
        step_leaving(&mut checker, books, Event::BeginPreserve, effects);
        assert_eq!(checker.watched_kinds(), expected);
    }
}
