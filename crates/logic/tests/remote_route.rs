//! A remote route is re-resolved in the background before it lapses, so
//! steady cross-node traffic never waits for the owner and node-lease reads.

use celld_logic::*;

mod common;
use common::config;

fn owned_by(node: &str, epoch: Epoch) -> OwnerRecord {
    OwnerRecord {
        node: Some(node.into()),
        epoch,
        etag: format!("{node}-{epoch}"),
    }
}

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

fn lease_read(effects: &[Effect]) -> Option<OpId> {
    effects.iter().find_map(|effect| match effect {
        Effect::ReadNodeLease { op, .. } => Some(*op),
        _ => None,
    })
}

/// The node `request` was routed to, if it was answered.
fn routed(effects: &[Effect], request: RequestId) -> Option<String> {
    effects.iter().find_map(|effect| match effect {
        Effect::Complete {
            request: done,
            result: Ok(Route::Remote { node, .. }),
        } if *done == request => Some(node.clone()),
        _ => None,
    })
}

/// Resolve `c` cold at time 100 to owner `b` at epoch 1, whose lease runs
/// until 9_100: the route is reusable until then and due for a refresh
/// from 6_100.
fn resolved() -> State {
    let mut state = State::new("a", config());
    let effects = request(&mut state, 1, 100);
    let read = owner_read(&effects).expect("a cold request reads the owner");
    let result = Ok(Some(owned_by("b", 1)));
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op: read,
            now_ms: 100,
            result,
        },
    );
    let read = lease_read(&effects).expect("a foreign owner's lease is read");
    let result = Ok(Some(lease("b", 9_100)));
    let effects = on_event(
        &mut state,
        Event::NodeLeaseRead {
            op: read,
            now_ms: 100,
            result,
        },
    );
    assert_eq!(routed(&effects, 1).as_deref(), Some("b"));
    state
}

#[test]
fn a_route_refreshed_ahead_of_its_lease_serves_past_the_old_deadline() {
    let mut state = resolved();

    // Early in the lease the route is reused and nothing is read.
    let effects = request(&mut state, 2, 3_000);
    assert_eq!(routed(&effects, 2).as_deref(), Some("b"));
    assert_eq!(owner_read(&effects), None, "{effects:?}");

    // In its last third the request is still answered at once, and the
    // re-resolve starts beside it. A second request does not start another.
    let effects = request(&mut state, 3, 7_000);
    assert_eq!(routed(&effects, 3).as_deref(), Some("b"));
    let refresh = owner_read(&effects).expect("the last third starts a refresh");
    let effects = request(&mut state, 4, 7_050);
    assert_eq!(routed(&effects, 4).as_deref(), Some("b"));
    assert_eq!(owner_read(&effects), None, "{effects:?}");

    let result = Ok(Some(owned_by("b", 1)));
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op: refresh,
            now_ms: 7_100,
            result,
        },
    );
    // The node lease cached at 100 is as old as the route, so it is read
    // again too.
    let read = lease_read(&effects).expect("the owner's lease is re-read");
    let result = Ok(Some(lease("b", 17_100)));
    on_event(
        &mut state,
        Event::NodeLeaseRead {
            op: read,
            now_ms: 7_150,
            result,
        },
    );

    // Past the old deadline, the request is answered without a read.
    let effects = request(&mut state, 5, 9_500);
    assert_eq!(routed(&effects, 5).as_deref(), Some("b"), "{effects:?}");
    assert_eq!(owner_read(&effects), None, "{effects:?}");
}

#[test]
fn a_refresh_that_finds_another_owner_lets_the_route_lapse() {
    let mut state = resolved();
    let effects = request(&mut state, 2, 7_000);
    let refresh = owner_read(&effects).expect("the last third starts a refresh");
    // The cell moved to c at epoch 2. The refresh proves nothing about b,
    // so the route is neither extended nor replaced.
    let result = Ok(Some(owned_by("c", 2)));
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op: refresh,
            now_ms: 7_100,
            result,
        },
    );
    assert_eq!(lease_read(&effects), None, "{effects:?}");

    // Until its observed deadline the route stands, as it did before, and
    // no request reads again.
    let effects = request(&mut state, 3, 8_000);
    assert_eq!(routed(&effects, 3).as_deref(), Some("b"));
    assert_eq!(owner_read(&effects), None, "{effects:?}");

    // At the deadline it is not reused: the request resolves cold.
    let effects = request(&mut state, 4, 9_100);
    assert_eq!(routed(&effects, 4), None, "{effects:?}");
    assert!(owner_read(&effects).is_some(), "{effects:?}");
}

#[test]
fn a_refresh_answered_after_the_route_lapsed_changes_nothing() {
    let mut state = resolved();
    let effects = request(&mut state, 2, 7_000);
    let refresh = owner_read(&effects).expect("the last third starts a refresh");

    // The refresh is slow, the route lapses, and a request resolves cold.
    let effects = request(&mut state, 3, 9_200);
    let cold = owner_read(&effects).expect("a lapsed route resolves cold");

    // The refresh's late answer must not settle the cold resolution.
    let result = Ok(Some(owned_by("b", 1)));
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op: refresh,
            now_ms: 9_250,
            result,
        },
    );
    assert!(effects.is_empty(), "{effects:?}");
    assert!(matches!(state.phase("c"), Some(Phase::ReadingOwner { op }) if *op == cold));
}
