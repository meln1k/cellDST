//! How a resident cell leaves its runtime for a deploy, a condemned heap or
//! a drain, and what that does to work already running on it.

use celld_logic::*;

mod common;
use common::config;

fn operation(effects: &[Effect]) -> OpId {
    (effects.iter())
        .find_map(|effect| match effect {
            Effect::ReadOwner { op, .. }
            | Effect::CasOwner { op, .. }
            | Effect::Restore { op, .. }
            | Effect::StartRuntime { op, .. }
            | Effect::Publish { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected an activation operation: {effects:?}"))
}

/// Activates `cell` on generation 1 in `heap` for `request`, which then ends.
fn activate(state: &mut State, request: RequestId, cell: &str, heap: u64) {
    let effects = on_event(
        state,
        Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms: 100,
        },
    );
    let effects = on_event(
        state,
        Event::OwnerRead {
            op: operation(&effects),
            now_ms: 100,
            result: Ok(None),
        },
    );
    let effects = on_event(
        state,
        Event::OwnerCasCompleted {
            op: operation(&effects),
            result: Ok(CasOutcome::Applied),
        },
    );
    let effects = on_event(
        state,
        Event::RestoreCompleted {
            op: operation(&effects),
            result: Ok(RestoreOutcome {
                restored: false,
                alarm: None,
            }),
        },
    );
    let effects = on_event(
        state,
        Event::RuntimeStarted {
            op: operation(&effects),
            isolate: Some(isolate::HeapId::new(heap)),
            generation: 1,
            result: Ok(()),
        },
    );
    on_event(
        state,
        Event::Published {
            op: operation(&effects),
            result: Ok(()),
        },
    );
    on_event(state, Event::ActivityFinished { request });
}

/// Whether `effects` move `cell`: stop it for the swap, or force it there by
/// cancelling what it runs.
fn moves(effects: &[Effect], cell: &str) -> bool {
    (effects.iter()).any(|effect| match effect {
        Effect::StopRuntime {
            cell: id,
            cause: StopCause::Swap,
            ..
        }
        | Effect::CancelCellActivity { cell: id, .. } => id == cell,
        _ => false,
    })
}

/// The requests `effects` cancel on `cell`.
fn cancelled(effects: &[Effect], cell: &str) -> Vec<RequestId> {
    (effects.iter())
        .flat_map(|effect| match effect {
            Effect::CancelCellActivity {
                cell: id, requests, ..
            } if id == cell => requests.clone(),
            _ => Vec::new(),
        })
        .collect()
}

/// A request for resident `cell` that keeps running.
fn busy(state: &mut State, request: RequestId, cell: &str) {
    on_event(
        state,
        Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms: 150,
        },
    );
    assert!(state.is_active(cell));
}

/// The clock reaches `now_mono_ms` with nothing else happening.
fn tick(state: &mut State, now_mono_ms: u64) -> Vec<Effect> {
    let heaps = Vec::new();
    on_event(state, Event::HeapsCondemned { heaps, now_mono_ms })
}

fn deploy(state: &mut State, max_age_ms: u64) -> Vec<Effect> {
    on_event(
        state,
        Event::GenerationChanged {
            generation: 2,
            now_mono_ms: 200,
            max_age_ms,
            eager_classes: vec![],
        },
    )
}

/// A deploy leaves a working cell alone until its work ends, however long
/// that is within the maximum age: the work may be a model's answer, paid
/// for again if it is cut. Past the maximum age it is cut.
#[test]
fn a_deploy_moves_a_working_cell_once_its_work_ends() {
    let mut state = State::new("holder", config());
    activate(&mut state, 1, "a", 1);
    busy(&mut state, 10, "a");
    let effects = deploy(&mut state, 3_600_000);
    assert!(!moves(&effects, "a"), "{effects:?}");
    assert_eq!(state.swapping(), 0, "a working cell holds no room");
    let effects = tick(&mut state, 3_000_000);
    assert!(!moves(&effects, "a"), "{effects:?}");
    let effects = on_event(&mut state, Event::ActivityFinished { request: 10 });
    assert!(moves(&effects, "a"), "{effects:?}");
    assert!(cancelled(&effects, "a").is_empty(), "{effects:?}");

    let mut state = State::new("holder", config());
    activate(&mut state, 1, "a", 1);
    busy(&mut state, 10, "a");
    deploy(&mut state, 1_000);
    let effects = tick(&mut state, 1_300);
    assert_eq!(cancelled(&effects, "a"), [10], "{effects:?}");
}

/// A deploy waiting for a working cell must not hold back a move off a
/// condemned heap, which fails everything its cells run until they leave.
#[test]
fn a_condemned_heap_moves_while_a_deploy_waits() {
    let mut state = State::new("holder", config());
    activate(&mut state, 1, "a", 1);
    activate(&mut state, 2, "b", 2);
    busy(&mut state, 11, "b");
    on_event(
        &mut state,
        Event::WebSocketOpened {
            cell: "a".into(),
            websocket: 1,
            kind: WebSocketKind::Regular,
        },
    );
    let effects = deploy(&mut state, 3_600_000);
    assert!(
        !moves(&effects, "a") && !moves(&effects, "b"),
        "{effects:?}"
    );
    let effects = on_event(
        &mut state,
        Event::HeapsCondemned {
            heaps: vec![isolate::HeapId::new(2)],
            now_mono_ms: 300,
        },
    );
    assert!(
        moves(&effects, "b"),
        "the condemned heap's cell waits: {effects:?}"
    );
    assert!(
        !moves(&effects, "a"),
        "the deploy cut a working cell: {effects:?}"
    );
}

/// A node with a drain grace of `grace_ms` whose cell "a" runs request 10.
fn draining_with_work(grace_ms: u64) -> (State, Vec<Effect>) {
    let mut state = State::new("holder", config());
    activate(&mut state, 1, "a", 1);
    busy(&mut state, 10, "a");
    let now_mono_ms = state.now_mono_ms();
    let effects = on_event(
        &mut state,
        Event::ReleaseAll {
            grace_ms,
            now_mono_ms,
        },
    );
    (state, effects)
}

fn proves(effects: &[Effect], cell: &str) -> bool {
    (effects.iter())
        .any(|effect| matches!(effect, Effect::EnsureDurable { cell: id, .. } if id == cell))
}

/// A drain lets work already running on a cell it hands off finish within
/// its grace, and hands the cell off as soon as it has.
#[test]
fn a_drain_hands_a_working_cell_off_once_its_work_ends() {
    let (mut state, effects) = draining_with_work(900_000);
    assert!(cancelled(&effects, "a").is_empty(), "{effects:?}");
    assert!(!proves(&effects, "a"), "{effects:?}");
    let grace = (effects.iter()).find_map(|effect| match effect {
        Effect::ScheduleTimer {
            timer: Timer::DrainGrace,
            at_mono_ms,
        } => Some(*at_mono_ms),
        _ => None,
    });
    assert!(grace.is_some(), "no grace timer: {effects:?}");
    let effects = on_event(&mut state, Event::ActivityFinished { request: 10 });
    assert!(proves(&effects, "a"), "{effects:?}");
}

/// Work still running when the grace ends is cancelled, and with no grace
/// at all it is cancelled at once.
#[test]
fn a_drain_cancels_work_that_outlives_its_grace() {
    let (mut state, _) = draining_with_work(900_000);
    let effects = on_event(
        &mut state,
        Event::TimerFired {
            timer: Timer::DrainGrace,
            now_ms: 900_200,
            now_mono_ms: 900_200,
        },
    );
    assert_eq!(cancelled(&effects, "a"), [10], "{effects:?}");

    let (_, effects) = draining_with_work(0);
    assert_eq!(cancelled(&effects, "a"), [10], "{effects:?}");
}

/// Within the grace, the work the drain waits for can still pass its
/// output gate. A turn that writes before its next model call raised a gate
/// that waited for the cell's handoff, which waited for the turn, until the
/// grace ran out.
#[test]
fn a_drain_admits_the_gate_of_work_it_waits_for() {
    let gate_admitted = |state: &mut State| {
        let effects = on_event(
            state,
            Event::GateRequestAt {
                request: 11,
                cell: "a".into(),
                now_mono_ms: 200,
            },
        );
        let admitted = effects.iter().any(|effect| {
            matches!(
                effect,
                Effect::Complete {
                    request: 11,
                    result: Ok(Route::Local),
                }
            )
        });
        (admitted, effects)
    };
    let (mut state, _) = draining_with_work(900_000);
    let (admitted, effects) = gate_admitted(&mut state);
    assert!(admitted, "the gate waits for its own handoff: {effects:?}");

    // Once the grace is over the work is cut, and its gate is not admitted.
    let (mut state, _) = draining_with_work(0);
    let (admitted, effects) = gate_admitted(&mut state);
    assert!(!admitted, "a gate after the grace: {effects:?}");
}

/// A condemned heap's forced swap cancels the cell's work once and waits for
/// it to end. A message on a hibernatable WebSocket after that cancel queues
/// for the restarted runtime: admitted, its handler was work nothing
/// cancelled, whose gates the swap refuses, so each waited on the other.
#[test]
fn a_forced_swap_queues_a_websocket_message_after_its_cancel() {
    let mut state = State::new("holder", config());
    activate(&mut state, 1, "a", 1);
    on_event(
        &mut state,
        Event::WebSocketOpened {
            cell: "a".into(),
            websocket: 1,
            kind: WebSocketKind::Hibernatable,
        },
    );
    busy(&mut state, 10, "a");
    let effects = on_event(
        &mut state,
        Event::HeapsCondemned {
            heaps: vec![isolate::HeapId::new(1)],
            now_mono_ms: 300,
        },
    );
    assert_eq!(cancelled(&effects, "a"), [10], "{effects:?}");
    let effects = on_event(
        &mut state,
        Event::WebSocketRequestAt {
            request: 11,
            cell: "a".into(),
            websocket: 1,
            now_ms: 310,
            now_mono_ms: 310,
        },
    );
    assert!(
        !(effects.iter()).any(|effect| matches!(effect, Effect::Complete { request: 11, .. })),
        "the message reached the quiescing runtime: {effects:?}"
    );
    let effects = on_event(&mut state, Event::ActivityFinished { request: 10 });
    assert!(moves(&effects, "a"), "the swap waits: {effects:?}");
}
