//! A resident cell `c` on a node that holds a node lease, and the steps
//! tests take it through: requests, outputs, lease renewals.

use celld_logic::*;

pub fn operation(effects: &[Effect]) -> OpId {
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadOwner { op, .. }
            | Effect::CasOwner { op, .. }
            | Effect::Restore { op, .. }
            | Effect::StartRuntime { op, .. }
            | Effect::Publish { op, .. }
            | Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected activation or durability operation: {effects:?}"))
}

/// A resident holder of `c` at epoch 1 whose authority comes from a node
/// lease of `ttl_ms`, written at instant 1, and the generation of its
/// lease's renew timer.
pub fn leased_resident_renewing(ttl_ms: u64) -> (State, u64) {
    let mut state = State::new("holder", config(true));
    let spec = NodeLeaseSpec {
        addr: "holder".into(),
        peer_protocol: 1,
        generation: "g".into(),
        resume_generation: None,
        ttl_ms,
    };
    let effects = on_event(
        &mut state,
        Event::StartNodeLease {
            now_ms: 1,
            now_mono_ms: 1,
            spec,
        },
    );
    let read = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadSelfNodeLease { op } => Some(*op),
            _ => None,
        })
        .expect("lease read");
    let effects = on_event(
        &mut state,
        Event::SelfNodeLeaseRead {
            op: read,
            now_ms: 1,
            now_mono_ms: 1,
            result: Ok(None),
        },
    );
    let cas = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::CasNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .expect("lease write");
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op: cas,
            now_mono_ms: 1,
            result: Ok(LeaseCasOutcome::Applied {
                etag: "lease".into(),
            }),
            stamped_log_state: None,
        },
    );
    let renew = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: Timer::NodeLeaseRenew { generation },
                ..
            } => Some(*generation),
            _ => None,
        })
        .expect("renew timer");
    on_event(&mut state, Event::LocalCellsRead { result: Ok(vec![]) });
    assert!(state.node_authoritative());
    activate(&mut state);
    (state, renew)
}

pub fn config(require_node_lease: bool) -> Config {
    Config {
        max_resident: 2,
        max_activations: 2,
        max_evictions: 1,
        max_releases: 1,
        max_outbound_websockets: 32,
        ownership_on_evict: OwnershipOnEvict::Release,
        require_node_lease,
        peer_protocol: 1,
        operation_deadline_ms: Some(15_000),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 240,
        alarm_resident_ms: 1_000,
        idle_evict_ms: None,
        pressure: pressure::PressureConfig::default(),
    }
}

pub fn activate(state: &mut State) {
    let effects = on_event(
        state,
        Event::RequestAt {
            request: 1,
            cell: "c".into(),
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
            isolate: None,
            generation: 0,
            result: Ok(()),
        },
    );
    let effects = on_event(
        state,
        Event::Published {
            op: operation(&effects),
            result: Ok(()),
        },
    );
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Complete {
            request: 1,
            result: Ok(Route::Local)
        }
    )));
}

/// A clean read at `now_mono_ms`: whether it left at once on the lease, or
/// the ownership read it waits on.
pub fn clean_read(state: &mut State, request: RequestId, now_mono_ms: u64) -> Option<OpId> {
    on_event(
        state,
        Event::RequestAt {
            request,
            cell: "c".into(),
            now_mono_ms,
        },
    );
    let effects = on_event(
        state,
        Event::OutputAt {
            request,
            channel: Channel::Response,
            position: None,
            observed: None,
            epoch: Some(1),
            now_mono_ms,
        },
    );
    let released = released_on_lease(&effects, request);
    let read = effects.iter().find_map(|effect| match effect {
        Effect::VerifyOwnership { op, .. } => Some(*op),
        _ => None,
    });
    assert!(released != read.is_some(), "{effects:?}");
    on_event(state, Event::ActivityFinished { request });
    read
}

/// Whether `effects` release `request` on the node lease, with no read.
pub fn released_on_lease(effects: &[Effect], request: RequestId) -> bool {
    effects.iter().any(|effect| {
        matches!(effect, Effect::Release { request: r, result: Ok(OwnershipBasis::Lease), .. } if *r == request)
    })
}

/// Renew the lease whose renew timer is `generation`: the write is issued
/// at `issued`, on both clocks, and lands at `lands_at`. Returns the
/// effects of the landing.
pub fn renew_at(state: &mut State, generation: u64, issued: u64, lands_at: u64) -> Vec<Effect> {
    let effects = on_event(
        state,
        Event::TimerFired {
            timer: Timer::NodeLeaseRenew { generation },
            now_ms: issued,
            now_mono_ms: issued,
        },
    );
    let cas = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::CasNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .expect("renewal write");
    let effects = on_event(
        state,
        Event::NodeLeaseCasCompleted {
            op: cas,
            now_mono_ms: lands_at,
            result: Ok(LeaseCasOutcome::Applied {
                etag: "lease-2".into(),
            }),
            stamped_log_state: None,
        },
    );
    assert!(state.node_authoritative());
    effects
}

/// The background ownership read a renewal's `effects` issued for `c`.
pub fn refresh(effects: &[Effect]) -> Option<OpId> {
    effects.iter().find_map(|effect| match effect {
        Effect::VerifyOwnership { op, cell, .. } if cell == "c" => Some(*op),
        _ => None,
    })
}

/// The op of the one effect of `effects` that `pick` matches.
pub fn op_of(effects: &[Effect], pick: impl Fn(&Effect) -> Option<OpId>) -> OpId {
    (effects.iter().find_map(pick)).unwrap_or_else(|| panic!("no such effect: {effects:?}"))
}

/// The renew timer a renewal's `effects` scheduled next.
pub fn next_renewal(effects: &[Effect]) -> u64 {
    (effects.iter())
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: Timer::NodeLeaseRenew { generation },
                ..
            } => Some(*generation),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no renewal scheduled: {effects:?}"))
}
