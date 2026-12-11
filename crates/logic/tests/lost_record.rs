//! A lost owner record is held, then repaired (`lost_record.rs`).

use celld_logic::*;

mod common;
use common::config;

/// The wall and monotonic clocks agree in these tests, so one `at` serves
/// both.
fn request(state: &mut State, request: RequestId, at: u64) -> Vec<Effect> {
    on_event(
        state,
        Event::RequestAt {
            request,
            cell: "c".into(),
            now_mono_ms: at,
        },
    )
}

fn owner_read(effects: &[Effect]) -> Option<OpId> {
    effects.iter().find_map(|effect| match effect {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    })
}

/// The repair asked for, as (op, newest, epoch).
fn repair(effects: &[Effect]) -> Option<(OpId, Epoch, Epoch)> {
    effects.iter().find_map(|effect| match effect {
        Effect::RepairOwner {
            op, newest, epoch, ..
        } => Some((*op, *newest, *epoch)),
        _ => None,
    })
}

fn failed(effects: &[Effect], request: RequestId) -> bool {
    effects.iter().any(|effect| {
        matches!(effect, Effect::Complete { request: done, result: Err(_) } if *done == request)
    })
}

fn lost(state: &mut State, op: OpId, newest: Epoch, at: u64) -> Vec<Effect> {
    on_event(
        state,
        Event::OwnerLost {
            op,
            newest,
            now_mono_ms: at,
        },
    )
}

/// A cold request at `at` that reads the record and finds it lost beside
/// LTX up to `newest`.
fn finds_lost(state: &mut State, id: RequestId, newest: Epoch, at: u64) -> Vec<Effect> {
    let effects = request(state, id, at);
    let read = owner_read(&effects).expect("a cold request reads the owner");
    lost(state, read, newest, at)
}

/// A cold request at `at` that the hold refuses without a read.
fn refused(state: &mut State, id: RequestId, at: u64) {
    let effects = request(state, id, at);
    assert_eq!(owner_read(&effects), None, "{effects:?}");
    assert!(failed(&effects, id), "{effects:?}");
}

#[test]
fn a_lost_record_is_held_then_repaired_above_its_newest_epoch() {
    let mut state = State::new("a", config());
    let effects = finds_lost(&mut state, 1, 3, 100);
    assert!(failed(&effects, 1), "{effects:?}");
    assert_eq!(repair(&effects), None, "{effects:?}");
    refused(&mut state, 2, 100 + LOST_RECORD_HOLD_MS - 1);

    let effects = finds_lost(&mut state, 3, 3, 100 + LOST_RECORD_HOLD_MS);
    let (op, newest, epoch) = repair(&effects).expect("a read after the hold repairs");
    assert_eq!((newest, epoch), (3, 3 + LOST_RECORD_EPOCH_GAP));
    // Repaired, the cell is read as any other.
    let effects = on_event(&mut state, Event::OwnerRepaired { op, result: Ok(()) });
    assert!(owner_read(&effects).is_some(), "{effects:?}");
}

#[test]
fn a_second_loss_after_a_peers_repair_is_held_again() {
    let mut state = State::new("a", config());
    finds_lost(&mut state, 1, 3, 100);
    refused(&mut state, 2, 5_000);
    // Meanwhile a peer repaired the record, claimed past it, shipped, and
    // the record was lost again. This node never read a record between the
    // two losses, so it still has its first hold, which has ended.
    let second = 3 + LOST_RECORD_EPOCH_GAP + 1;
    let at = 100 + LOST_RECORD_HOLD_MS + 5_000;
    let effects = finds_lost(&mut state, 3, second, at);
    assert_eq!(repair(&effects), None, "a new loss is held: {effects:?}");
    assert!(failed(&effects, 3), "{effects:?}");
    refused(&mut state, 4, at + LOST_RECORD_HOLD_MS - 1);

    let effects = finds_lost(&mut state, 5, second, at + LOST_RECORD_HOLD_MS);
    let repaired = repair(&effects).map(|(_, newest, epoch)| (newest, epoch));
    assert_eq!(repaired, Some((second, second + LOST_RECORD_EPOCH_GAP)));
}
