use celld_logic::*;

fn op(effects: &[Effect], select: impl Fn(&Effect) -> Option<OpId>) -> OpId {
    effects
        .iter()
        .find_map(select)
        .unwrap_or_else(|| panic!("missing effect: {effects:?}"))
}

fn leased_node(node: &str, max_resident: usize, max_activations: usize, resume: bool) -> State {
    let mut state = State::new(
        node,
        Config {
            max_resident,
            max_activations,
            max_evictions: 1,
            max_releases: 1,
            max_outbound_websockets: 1,
            ownership_on_evict: OwnershipOnEvict::Release,
            require_node_lease: true,
            peer_protocol: 1,
            operation_deadline_ms: Some(100),
            owner_log_recovery_backoff_ms: 1,
            owner_log_recovery_attempts: 1,
            alarm_resident_ms: 0,
            idle_evict_ms: None,
            pressure: pressure::PressureConfig::default(),
        },
    );
    let effects = on_event(
        &mut state,
        Event::StartNodeLease {
            now_ms: 1,
            now_mono_ms: 1,
            spec: NodeLeaseSpec {
                addr: node.into(),
                peer_protocol: 1,
                generation: "g".into(),
                resume_generation: resume.then(|| "previous".into()),
                ttl_ms: 100_000,
            },
        },
    );
    let read = op(&effects, |e| match e {
        Effect::ReadSelfNodeLease { op } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut state,
        Event::SelfNodeLeaseRead {
            op: read,
            now_ms: 1,
            now_mono_ms: 1,
            result: Ok(resume.then(|| NodeLeaseRecord {
                node: node.into(),
                addr: node.into(),
                expires_ms: 100_000,
                peer_protocol: 1,
                generation: "previous".into(),
                log_state: None,
                etag: "previous".into(),
            })),
        },
    );
    let cas = op(&effects, |e| match e {
        Effect::CasNodeLease { op, .. } => Some(*op),
        _ => None,
    });
    on_event(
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
    state
}

fn full_node(node: &str) -> State {
    let mut state = leased_node(node, 1, 4, false);
    on_event(&mut state, Event::LocalCellsRead { result: Ok(vec![]) });
    let effects = on_event(
        &mut state,
        Event::Request {
            request: 1,
            cell: "resident".into(),
        },
    );
    let read = op(&effects, |e| match e {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op: read,
            now_ms: 1,
            result: Ok(None),
        },
    );
    let cas = op(&effects, |e| match e {
        Effect::CasOwner { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut state,
        Event::OwnerCasCompleted {
            op: cas,
            result: Ok(CasOutcome::Applied),
        },
    );
    let restore = op(&effects, |e| match e {
        Effect::Restore { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut state,
        Event::RestoreCompleted {
            op: restore,
            result: Ok(RestoreOutcome {
                restored: false,
                alarm: None,
            }),
        },
    );
    let start = op(&effects, |e| match e {
        Effect::StartRuntime { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut state,
        Event::RuntimeStarted {
            op: start,
            isolate: None,
            generation: 1,
            result: Ok(()),
        },
    );
    let publish = op(&effects, |e| match e {
        Effect::Publish { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut state,
        Event::Published {
            op: publish,
            result: Ok(()),
        },
    );
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Complete {
            request: 1,
            result: Ok(Route::Local)
        }
    )));
    state
}

fn capacity_lookup(state: &mut State, request: RequestId) -> OpId {
    let effects = on_event(
        state,
        Event::Request {
            request,
            cell: "x".into(),
        },
    );
    let read = op(&effects, |e| match e {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        state,
        Event::OwnerRead {
            op: read,
            now_ms: 1,
            result: Ok(None),
        },
    );
    op(&effects, |e| match e {
        Effect::ReadCapacityPeers { op, .. } => Some(*op),
        _ => None,
    })
}

fn peer(node: &str, sampled_ms: u64) -> CapacityPeer {
    CapacityPeer {
        node: node.into(),
        addr: node.into(),
        expires_ms: 100_000,
        peer_protocol: 1,
        sampled_ms,
        owned_cells: Some(0),
        placement_weight: Some(1),
        bucket_format: Some(1),
        resident_cells: 0,
        host_websockets: 0,
        rss_bytes: 0,
        in_use_bytes: Some(0),
        pressured: false,
        memory_headroom: Some(true),
        restoring: 0,
        paced_handoff: true,
        rebalance_paused: false,
        draining: false,
    }
}

fn refuse_b(state: &mut State) -> State {
    let lookup = capacity_lookup(state, 2);
    let effects = on_event(
        state,
        Event::CapacityPeersRead {
            op: lookup,
            now_ms: 1,
            result: Ok(vec![peer("b", 1)]),
        },
    );
    assert!(effects.iter().any(|e| matches!(e, Effect::Complete { request: 2, result: Ok(Route::Remote { node, epoch: 0, .. }) } if node == "b")));
    // The actual receiver refuses the epoch-zero handoff at its hard cap.
    let mut b = full_node("b");
    let effects = on_event(
        &mut b,
        Event::CapacityRequestAt {
            request: 2,
            cell: "x".into(),
            now_mono_ms: 1,
        },
    );
    let read = op(&effects, |e| match e {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut b,
        Event::OwnerRead {
            op: read,
            now_ms: 1,
            result: Ok(None),
        },
    );
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Complete {
            request: 2,
            result: Err(RequestError::CapacityExhausted)
        }
    )));
    on_event(
        state,
        Event::InvalidateRemote {
            cell: "x".into(),
            node: "b".into(),
            epoch: 0,
        },
    );
    b
}

fn failed_lookup(state: &mut State) -> (Timer, u64) {
    let lookup = capacity_lookup(state, 3);
    let effects = on_event(
        state,
        Event::CapacityPeersRead {
            op: lookup,
            now_ms: 1,
            result: Err(celld_logic::Failure::Definite),
        },
    );
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, Effect::EnsureDurable { .. })),
        "a failed lookup must not evict a resident"
    );
    effects
        .iter()
        .find_map(|e| match e {
            Effect::ScheduleTimer {
                timer: timer @ Timer::QueuedActivation { .. },
                at_mono_ms,
            } => Some((timer.clone(), *at_mono_ms)),
            _ => None,
        })
        .expect("the failed lookup must queue its caller")
}

fn terminal_refusal_is_forgotten(cancel: bool) {
    let mut a = full_node("a");
    let mut b = refuse_b(&mut a);
    let (timer, at) = failed_lookup(&mut a);
    if cancel {
        on_event(&mut a, Event::Cancel { request: 3 });
    } else {
        let effects = on_event(
            &mut a,
            Event::TimerFired {
                timer,
                now_ms: at,
                now_mono_ms: at,
            },
        );
        assert!(effects.iter().any(|e| matches!(
            e,
            Effect::Complete {
                request: 3,
                result: Err(RequestError::CapacityExhausted)
            }
        )));
    }
    // B actually gains room before advertising a newer sample.
    on_event(&mut b, Event::ActivityFinished { request: 1 });
    let effects = on_event(
        &mut b,
        Event::Evict {
            cell: "resident".into(),
        },
    );
    let proof = op(&effects, |e| match e {
        Effect::EnsureDurable { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut b,
        Event::DurabilityChecked {
            op: proof,
            result: Ok(()),
        },
    );
    let stop = op(&effects, |e| match e {
        Effect::StopRuntime { op, .. } => Some(*op),
        _ => None,
    });
    on_event(&mut b, Event::RuntimeStopped { op: stop });
    // Unlike the failed lookup, this is a new placement and must be allowed
    // to revisit the formerly full B.
    let lookup = capacity_lookup(&mut a, 4);
    let effects = on_event(
        &mut a,
        Event::CapacityPeersRead {
            op: lookup,
            now_ms: at,
            result: Ok(vec![peer("b", at)]),
        },
    );
    assert!(effects.iter().any(|e| matches!(e, Effect::Complete { request: 4, result: Ok(Route::Remote { node, epoch: 0, .. }) } if node == "b")), "fresh placement excluded B: {effects:?}");
    let effects = on_event(
        &mut b,
        Event::CapacityRequestAt {
            request: 4,
            cell: "x".into(),
            now_mono_ms: at,
        },
    );
    let read = op(&effects, |e| match e {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut b,
        Event::OwnerRead {
            op: read,
            now_ms: at,
            result: Ok(None),
        },
    );
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::CasOwner { cell, .. } if cell == "x")),
        "newly free B did not admit X: {effects:?}"
    );
}

#[test]
fn capacity_refusal_timeout_allows_a_new_placement() {
    terminal_refusal_is_forgotten(false);
}

#[test]
fn capacity_refusal_cancellation_allows_a_new_placement() {
    terminal_refusal_is_forgotten(true);
}

#[test]
fn cancelling_one_caller_keeps_the_other_callers_refusals() {
    let mut a = full_node("a");
    refuse_b(&mut a);
    let lookup = capacity_lookup(&mut a, 3);
    on_event(
        &mut a,
        Event::Request {
            request: 4,
            cell: "x".into(),
        },
    );
    on_event(&mut a, Event::Cancel { request: 3 });
    let effects = on_event(
        &mut a,
        Event::CapacityPeersRead {
            op: lookup,
            now_ms: 2,
            result: Ok(vec![peer("b", 2), peer("c", 2)]),
        },
    );
    assert!(effects.iter().any(|e| matches!(e, Effect::Complete { request: 4, result: Ok(Route::Remote { node, epoch: 0, .. }) } if node == "c")), "ongoing placement returned to B: {effects:?}");
}

#[test]
fn cancelling_the_last_caller_keeps_the_alarms_refusals() {
    let mut a = full_node("a");
    refuse_b(&mut a);
    let lookup = capacity_lookup(&mut a, 3);
    on_event(
        &mut a,
        Event::WakeHint {
            cell: "x".into(),
            entry_ms: 1,
            scope: WakeHintScope::Fleet,
        },
    );
    on_event(&mut a, Event::Cancel { request: 3 });
    on_event(
        &mut a,
        Event::Request {
            request: 4,
            cell: "x".into(),
        },
    );
    let effects = on_event(
        &mut a,
        Event::CapacityPeersRead {
            op: lookup,
            now_ms: 2,
            // Both samples supersede the node-wide rejection of B. Only
            // this still-live placement's refusal should exclude it now.
            result: Ok(vec![peer("b", 2), peer("c", 2)]),
        },
    );
    assert!(effects.iter().any(|e| matches!(e, Effect::Complete { request: 4, result: Ok(Route::Remote { node, epoch: 0, .. }) } if node == "c")), "alarm placement returned to B: {effects:?}");
}

#[test]
fn remaining_alarm_demand_stays_queued_after_client_timeout_or_cancellation() {
    for cancel in [false, true] {
        let mut a = full_node("a");
        refuse_b(&mut a);
        let (timer, at) = failed_lookup(&mut a);
        on_event(
            &mut a,
            Event::WakeHint {
                cell: "x".into(),
                entry_ms: 1,
                scope: WakeHintScope::Fleet,
            },
        );
        if cancel {
            on_event(&mut a, Event::Cancel { request: 3 });
        } else {
            on_event(
                &mut a,
                Event::TimerFired {
                    timer,
                    now_ms: at,
                    now_mono_ms: at,
                },
            );
        }
        let effects = on_event(
            &mut a,
            Event::Request {
                request: 4,
                cell: "x".into(),
            },
        );
        assert!(
            !effects.iter().any(|e| matches!(
                e,
                Effect::ReadOwner { .. }
                    | Effect::ReadCapacityPeers { .. }
                    | Effect::Complete { .. }
            )),
            "alarm placement was retired: {effects:?}"
        );
        // A timeout spent the queue's deadline, so request 4 arms its own:
        // without one, nothing refuses it if the gate never opens. After a
        // cancellation the first deadline still stands.
        let rearmed = effects.iter().any(|e| {
            matches!(
                e,
                Effect::ScheduleTimer {
                    timer: Timer::QueuedActivation { .. },
                    ..
                }
            )
        });
        assert_eq!(rearmed, !cancel, "cancel {cancel}: {effects:?}");
    }
}

#[test]
fn cancelling_a_joined_caller_preserves_confirmation_and_resume_demand() {
    for resume in [true, false] {
        let mut state = leased_node("a", 2, 1, resume);
        let effects = on_event(
            &mut state,
            Event::LocalCellsRead {
                result: Ok(vec![
                    LocalCell {
                        id: "first".into(),
                        epoch: 7,
                        live: true,
                    },
                    LocalCell {
                        id: "second".into(),
                        epoch: 7,
                        live: true,
                    },
                ]),
            },
        );
        let first = op(&effects, |e| match e {
            Effect::ReadOwner { op, cell } if cell == "first" => Some(*op),
            _ => None,
        });
        on_event(
            &mut state,
            Event::Request {
                request: 10,
                cell: "second".into(),
            },
        );
        on_event(&mut state, Event::Cancel { request: 10 });
        // The first inventory read finishes. The second still needs its own
        // read, even though the only client that joined it has gone away.
        let effects = on_event(
            &mut state,
            Event::OwnerRead {
                op: first,
                now_ms: 1,
                result: Err(celld_logic::Failure::Definite),
            },
        );
        let second = op(&effects, |e| match e {
            Effect::ReadOwner { op, cell } if cell == "second" => Some(*op),
            _ => None,
        });
        if resume {
            assert!(
                !state.ready_to_serve(),
                "resume demand settled before its owner read"
            );
        } else {
            assert!(
                !state.ownership_confirmed(),
                "confirmation settled before its owner read"
            );
        }
        on_event(
            &mut state,
            Event::OwnerRead {
                op: second,
                now_ms: 1,
                result: Err(celld_logic::Failure::Definite),
            },
        );
        assert!(state.ready_to_serve());
        assert!(state.ownership_confirmed());
    }
}
