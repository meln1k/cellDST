//! A lost owner record routes to its live owner, is restored by that owner
//! on its own ownership reads, and is repaired by a peer only once that
//! owner's lease is dead and a lease has passed (`lost_record.rs`). The
//! routing tests run on a node that needs no lease, so it holds nothing;
//! the rest run on [`leased_resident_renewing`].

use celld_logic::*;

mod common;
use common::config;
use common::leased::{
    clean_read, leased_resident_renewing, next_renewal, op_of, operation, refresh, renew_at,
};

fn lease(node: &str, expires_ms: u64) -> NodeLeaseRecord {
    NodeLeaseRecord {
        node: node.into(),
        addr: format!("{node}:443"),
        expires_ms,
        peer_protocol: 1,
        generation: "g".into(),
        log_state: None,
        etag: "lease".into(),
    }
}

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

/// The repair asked for, as (op, owner, epoch).
fn repair(effects: &[Effect]) -> Option<(OpId, Option<NodeId>, Epoch)> {
    effects.iter().find_map(|effect| match effect {
        Effect::RepairOwner {
            op, owner, epoch, ..
        } => Some((*op, owner.clone(), *epoch)),
        _ => None,
    })
}

/// A cold request at `at` that reads the record and finds it lost beside
/// LTX up to `newest`, uploaded by `owner`.
fn finds_lost(state: &mut State, id: RequestId, newest: Epoch, owner: &str) -> Vec<Effect> {
    let effects = request(state, id, 100);
    let op = owner_read(&effects).expect("a cold request reads the owner");
    let owner = Some(owner.into());
    let lost = Event::OwnerLost {
        op,
        newest,
        owner,
        now_ms: 100,
        now_mono_ms: 100,
    };
    on_event(state, lost)
}

/// The owner's lease read `effects` asked for, answered with `result`.
fn lease_read(
    state: &mut State,
    effects: &[Effect],
    result: Option<NodeLeaseRecord>,
) -> Vec<Effect> {
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadNodeLease { op, owner, .. } if owner == "b" => Some(*op),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the owner's lease is read: {effects:?}"));
    let read = Event::NodeLeaseRead {
        op,
        now_ms: 100,
        result: Ok(result),
    };
    on_event(state, read)
}

#[test]
fn a_lost_record_with_a_live_owner_routes_to_it() {
    let mut state = State::new("a", config());
    let effects = finds_lost(&mut state, 1, 3, "b");
    assert_eq!(repair(&effects), None, "{effects:?}");
    let effects = lease_read(&mut state, &effects, Some(lease("b", 9_100)));
    assert_eq!(
        repair(&effects),
        None,
        "a live owner's record waits: {effects:?}"
    );
    assert!(
        effects.iter().any(|effect| matches!(effect,
            Effect::Complete { request: 1, result: Ok(Route::Remote { node, .. }) } if node == "b")),
        "{effects:?}"
    );
}

#[test]
fn a_lost_record_with_a_dead_owner_is_repaired_above_its_newest_epoch() {
    for dead in [None, Some(lease("b", 100))] {
        let mut state = State::new("a", config());
        let effects = finds_lost(&mut state, 1, 3, "b");
        let effects = lease_read(&mut state, &effects, dead);
        let (op, owner, epoch) = repair(&effects).expect("a dead owner's record is repaired");
        assert_eq!(
            (owner.as_deref(), epoch),
            (Some("b"), 3 + LOST_RECORD_EPOCH_GAP)
        );
        // Repaired, the cell is read as any other.
        let effects = on_event(&mut state, Event::OwnerRepaired { op, result: Ok(()) });
        assert!(owner_read(&effects).is_some(), "{effects:?}");
    }
}

#[test]
fn a_node_without_a_lease_repairs_a_record_it_uploaded_the_ltx_for_at_once() {
    // A node that needs no lease releases nothing on an old ownership read,
    // so it holds nothing; one with a lease holds the record like a peer
    // unless it may restore its own epoch.
    let mut state = State::new("a", config());
    let effects = finds_lost(&mut state, 1, 3, "a");
    let (_, owner, epoch) = repair(&effects).expect("the owner repairs at once");
    assert_eq!(
        (owner.as_deref(), epoch),
        (Some("a"), 3 + LOST_RECORD_EPOCH_GAP)
    );
}

/// The owner's repair in `effects`, as (owner, epoch).
fn owner_repair(effects: &[Effect]) -> Option<(String, Epoch)> {
    effects.iter().find_map(|effect| match effect {
        Effect::RepairOwner {
            owner: Some(owner),
            epoch,
            ..
        } => Some((owner.clone(), *epoch)),
        _ => None,
    })
}

/// Resident `c` at epoch 1 on a 30 s lease, read once at 200 and renewed
/// at 10,000: the background read that renewal issued for `c`.
fn refreshing_resident() -> (State, OpId) {
    let (mut state, generation) = leased_resident_renewing(30_000);
    let read = clean_read(&mut state, 2, 200).expect("the first read reads the record");
    let verified = Event::OwnershipVerified {
        op: read,
        result: Ok(()),
        now_mono_ms: 250,
    };
    on_event(&mut state, verified);
    let effects = renew_at(&mut state, generation, 10_000, 10_050);
    let op = refresh(&effects).expect("the renewal refreshes c's proof");
    (state, op)
}

/// The background read `op` answers at monotonic 10,100 that `c`'s record
/// is missing.
fn refresh_finds_lost(state: &mut State, op: OpId) -> Vec<Effect> {
    let lost = Event::OwnershipVerified {
        op,
        result: Err(Unverified::Lost),
        now_mono_ms: 10_100,
    };
    on_event(state, lost)
}

#[test]
fn an_owner_whose_background_read_finds_its_record_lost_restores_it_while_its_lease_vouches() {
    // The lease vouches until 30,000 after the renewal: the owner writes
    // its record back at the epoch it holds, and its next output reads.
    let (mut state, op) = refreshing_resident();
    let effects = refresh_finds_lost(&mut state, op);
    assert_eq!(owner_repair(&effects), Some(("holder".into(), 1)));
    assert!(clean_read(&mut state, 3, 10_200).is_some());
    // A VM suspend stops the monotonic clock but not the wall clock: the
    // lease has lapsed, and a peer may have taken the cell over at a later
    // epoch, so the owner must not write its old epoch back (swarm 4385).
    let (mut suspended, op) = refreshing_resident();
    let late = Event::TimerFired {
        timer: Timer::NodeLeaseRenew { generation: 999 },
        now_ms: 50_000,
        now_mono_ms: 10_100,
    };
    on_event(&mut suspended, late);
    assert_eq!(owner_repair(&refresh_finds_lost(&mut suspended, op)), None);
}

/// Resident `c`, idle, stopped by `evict` through its durability check
/// and runtime stop; returns the effects of the stop.
fn stop_idle(state: &mut State, evict: Event) -> Vec<Effect> {
    on_event(state, Event::ActivityFinished { request: 1 });
    let effects = on_event(state, evict);
    let durable = op_of(&effects, |effect| match effect {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    let checked = Event::DurabilityChecked {
        op: durable,
        result: Ok(()),
    };
    let effects = on_event(state, checked);
    let stop = op_of(&effects, |effect| match effect {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    });
    on_event(state, Event::RuntimeStopped { op: stop })
}

/// The epoch a dormant owner of `c` at epoch 1 repairs its own lost record
/// at, when a request wakes it at `now_mono_ms` and the read finds the
/// record lost at `now_ms`, beside LTX at epoch 1 that it uploaded. `None`
/// when it holds the record instead.
fn own_repair_on_wake(now_ms: u64, now_mono_ms: u64) -> Option<Epoch> {
    let mut state = leased_resident_renewing(30_000).0;
    stop_idle(&mut state, Event::Evict { cell: "c".into() });
    let wake = Event::RequestAt {
        request: 2,
        cell: "c".into(),
        now_mono_ms,
    };
    let read = operation(&on_event(&mut state, wake));
    let lost = Event::OwnerLost {
        op: read,
        newest: 1,
        owner: Some("holder".into()),
        now_ms,
        now_mono_ms,
    };
    let effects = on_event(&mut state, lost);
    (effects.iter()).find_map(|effect| match effect {
        Effect::RepairOwner {
            owner: Some(owner),
            epoch,
            ..
        } if owner == "holder" => Some(*epoch),
        _ => None,
    })
}

#[test]
fn an_owner_that_finds_its_record_lost_restores_its_epoch_only_while_its_lease_vouches() {
    // The lease vouches until 20,001: the owner writes its own epoch back.
    assert_eq!(own_repair_on_wake(6_000, 6_000), Some(1));
    // A VM suspend lapsed the lease unnoticed. A peer may have taken the
    // cell over at a later epoch in the meantime, so it may not write its
    // epoch back, and a repair past the gap waits out the hold like any.
    assert_eq!(own_repair_on_wake(40_000, 6_000), None);
}

/// What a peer's request for `d` came to.
#[derive(Debug, PartialEq, Eq)]
enum Peer {
    /// Failed without reading the record.
    Refused,
    /// Read the record lost, and failed: the peer holds it.
    Held,
    /// Routed to `b`.
    Routed,
    /// Repaired the record at this epoch.
    Repaired(Epoch),
}

/// A request for `d`, a cell this node does not hold, at `at`. A read of
/// its record finds it lost beside LTX up to epoch 3 that `b` uploaded,
/// whose lease is live until `b_until`, or gone.
fn peer_request(state: &mut State, request: RequestId, at: u64, b_until: Option<u64>) -> Peer {
    let wake = Event::RequestAt {
        request,
        cell: "d".into(),
        now_mono_ms: at,
    };
    let effects = on_event(state, wake);
    let Some(read) = owner_read(&effects) else {
        return match completion(&effects, request) {
            Some(Ok(Route::Remote { node, .. })) if node == "b" => Peer::Routed,
            Some(Err(_)) => Peer::Refused,
            _ => panic!("request {request} at {at}: {effects:?}"),
        };
    };
    let lost = Event::OwnerLost {
        op: read,
        newest: 3,
        owner: Some("b".into()),
        now_ms: at,
        now_mono_ms: at,
    };
    let mut effects = on_event(state, lost);
    let lease_read = effects.iter().find_map(|effect| match effect {
        Effect::ReadNodeLease { op, .. } => Some(*op),
        _ => None,
    });
    if let Some(op) = lease_read {
        let read = Event::NodeLeaseRead {
            op,
            now_ms: at,
            result: Ok(b_until.map(|expires_ms| lease("b", expires_ms))),
        };
        effects = on_event(state, read);
    }
    if let Some((_, _, epoch)) = repair(&effects) {
        return Peer::Repaired(epoch);
    }
    match completion(&effects, request) {
        Some(Ok(Route::Remote { node, .. })) if node == "b" => Peer::Routed,
        Some(Err(_)) => Peer::Held,
        _ => panic!("request {request} at {at}: {effects:?}"),
    }
}

/// How `effects` completed `request`, if they did.
fn completion(effects: &[Effect], request: RequestId) -> Option<&Result<Route, RequestError>> {
    effects.iter().find_map(|effect| match effect {
        Effect::Complete { request: r, result } if *r == request => Some(result),
        _ => None,
    })
}

#[test]
fn a_peer_holds_a_lost_record_for_a_lease_without_reading_it_then_repairs_it_past_the_gap() {
    // The LTX need not name the node serving the cell: one that claimed it
    // since and shipped nothing, or whose LTX predates owner names, goes
    // on answering on its last ownership read. It reads the record again
    // within half a lease, so the peer waits a whole one, 6 s here, from
    // the read that first found the loss, even with the named owner dead.
    let (mut state, generation) = leased_resident_renewing(6_000);
    assert_eq!(peer_request(&mut state, 10, 100, None), Peer::Held);
    // Held, the cell fails without a bucket request, so a due alarm
    // retrying its wake costs nothing.
    assert_eq!(peer_request(&mut state, 11, 200, None), Peer::Refused);
    renew_at(&mut state, generation, 2_000, 2_010);
    assert_eq!(peer_request(&mut state, 12, 6_099, None), Peer::Refused);
    assert_eq!(
        peer_request(&mut state, 13, 6_100, None),
        Peer::Repaired(3 + LOST_RECORD_EPOCH_GAP)
    );
}

#[test]
fn a_peer_holds_each_loss_from_its_own_first_sighting() {
    // `b` restores its record at the epoch it holds, which leaves the LTX
    // as it was, so a later loss looks like the same one. A node serving
    // the cell may have read the record moments before it: the hold runs
    // from that loss's first sighting.
    let (mut state, generation) = leased_resident_renewing(6_000);
    let mut generation = Some(generation);
    let mut renew = |state: &mut State, at: u64| {
        let effects = renew_at(state, generation.take().unwrap(), at, at + 10);
        generation = Some(next_renewal(&effects));
    };
    // A loss routed to its live owner starts no hold.
    assert_eq!(peer_request(&mut state, 10, 100, Some(3_000)), Peer::Routed);
    renew(&mut state, 2_000);
    renew(&mut state, 6_000);
    assert_eq!(peer_request(&mut state, 11, 6_200, None), Peer::Held);
    renew(&mut state, 10_000);
    // Routing to the owner ends a hold.
    assert_eq!(
        peer_request(&mut state, 12, 12_200, Some(12_300)),
        Peer::Routed
    );
    assert_eq!(peer_request(&mut state, 13, 12_400, None), Peer::Held);
    // A sighting two holds old is another loss.
    renew(&mut state, 14_000);
    renew(&mut state, 18_000);
    renew(&mut state, 22_000);
    assert_eq!(peer_request(&mut state, 14, 24_400, None), Peer::Held);
}

#[test]
fn an_owner_releasing_its_record_leaves_a_lost_record_alone() {
    let (mut state, op) = refreshing_resident();
    let release_all = Event::ReleaseAll {
        grace_ms: 0,
        now_mono_ms: 10_060,
    };
    let effects = stop_idle(&mut state, release_all);
    assert!(
        (effects.iter())
            .any(|effect| matches!(effect, Effect::ReleaseOwner { cell, .. } if cell == "c")),
        "the drain releases c: {effects:?}"
    );
    // The background read answers late: the release's write missed the
    // absent record. Restoring the record now would hand the cell back to
    // a node that is giving it up.
    assert_eq!(owner_repair(&refresh_finds_lost(&mut state, op)), None);
}

/// Whether `effects` release `c`'s record.
fn releases_c(effects: &[Effect]) -> bool {
    (effects.iter())
        .any(|effect| matches!(effect, Effect::ReleaseOwner { cell, .. } if cell == "c"))
}

#[test]
fn an_owner_restoring_its_record_releases_it_only_once_the_restore_lands() {
    // A release that lands before the restore finds no record and misses
    // it; the restore landing after it would hand the cell back to a node
    // that gave it up.
    let (mut state, op) = refreshing_resident();
    let effects = refresh_finds_lost(&mut state, op);
    let restore = op_of(&effects, |effect| match effect {
        Effect::RepairOwner { op, .. } => Some(*op),
        _ => None,
    });
    let release_all = Event::ReleaseAll {
        grace_ms: 0,
        now_mono_ms: 10_160,
    };
    let effects = stop_idle(&mut state, release_all);
    assert!(!releases_c(&effects), "{effects:?}");
    let restored = Event::OwnerRepaired {
        op: restore,
        result: Ok(()),
    };
    let effects = on_event(&mut state, restored);
    assert!(releases_c(&effects), "{effects:?}");
}

#[test]
fn a_background_read_answered_once_its_cell_began_stopping_restores_nothing() {
    // The read was for the residency the eviction is ending, whose record
    // the eviction may release: restoring it could undo the release.
    let (mut state, op) = refreshing_resident();
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    let effects = on_event(&mut state, Event::Evict { cell: "c".into() });
    assert!(
        (effects.iter()).any(|effect| matches!(effect, Effect::EnsureDurable { .. })),
        "{effects:?}"
    );
    assert_eq!(owner_repair(&refresh_finds_lost(&mut state, op)), None);
}

#[test]
fn an_owner_whose_background_read_finds_another_owner_stops_and_restores_nothing_later() {
    // A peer whose clock ran ahead by more than the margin took `c` over at
    // a later epoch, which shipped nothing yet. The owner's background read
    // finds the record naming the peer: it resets the cell, as a refused
    // output would, so it can no longer write its old epoch back below the
    // peer's when the record is lost again (swarm 1544).
    let (mut state, op) = refreshing_resident();
    let superseded = Event::OwnershipVerified {
        op,
        result: Err(Unverified::Superseded),
        now_mono_ms: 10_100,
    };
    let effects = on_event(&mut state, superseded);
    assert!(
        (effects.iter())
            .any(|effect| matches!(effect, Effect::StopRuntime { cell, .. } if cell == "c")),
        "{effects:?}"
    );
}
