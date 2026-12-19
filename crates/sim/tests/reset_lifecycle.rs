use celld_logic::{
    on_event, pressure, wake, CasOutcome, Channel, Config, Effect, Event, Failure, OpId,
    OwnershipOnEvict, Phase, ProofSource, RequestError, RestoreOutcome, RestoredAlarm, State,
    StopCause, Timer, WebSocketKind,
};

fn reset_test_state() -> State {
    State::new(
        "n0",
        Config {
            max_resident: 4,
            max_activations: 4,
            max_evictions: 1,
            max_releases: 1,
            max_outbound_websockets: 8,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: false,
            peer_protocol: 1,
            operation_deadline_ms: None,
            owner_log_recovery_backoff_ms: 1000,
            owner_log_recovery_attempts: 4,
            alarm_resident_ms: 1000,
            idle_evict_ms: None,
            pressure: pressure::PressureConfig::default(),
        },
    )
}

fn reset_test_activate(
    state: &mut State,
    request: u64,
    alarm: Option<RestoredAlarm>,
) -> Vec<Effect> {
    let prior_epoch = match state.phase("c") {
        None => None,
        Some(Phase::Inactive) => Some(1),
        phase => panic!("unexpected activation fixture: {phase:?}"),
    };
    let effects = on_event(
        state,
        Event::Request {
            request,
            cell: "c".into(),
        },
    );
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("read ownership");
    let effects = on_event(
        state,
        Event::OwnerRead {
            op,
            now_ms: 0,
            result: Ok(prior_epoch.map(|epoch| celld_logic::OwnerRecord {
                node: Some("n0".into()),
                epoch,
                etag: "prior".into(),
            })),
        },
    );
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::CasOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("claim ownership");
    let effects = on_event(
        state,
        Event::OwnerCasCompleted {
            op,
            result: Ok(CasOutcome::Applied),
        },
    );
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::Restore { op, .. } => Some(*op),
            _ => None,
        })
        .expect("restore");
    let effects = on_event(
        state,
        Event::RestoreCompleted {
            op,
            result: Ok(RestoreOutcome {
                restored: true,
                alarm,
            }),
        },
    );
    let mut timers = effects.clone();
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::StartRuntime { op, .. } => Some(*op),
            _ => None,
        })
        .expect("start");
    let effects = on_event(
        state,
        Event::RuntimeStarted {
            op,
            isolate: None,
            generation: 0,
            result: Ok(()),
        },
    );
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::Publish { op, .. } => Some(*op),
            _ => None,
        })
        .expect("publish");
    timers.extend(on_event(state, Event::Published { op, result: Ok(()) }));
    assert!(matches!(state.phase("c"), Some(Phase::Resident { .. })));
    timers
}

fn reset_test_gate(state: &mut State, request: u64, channel: Channel) -> OpId {
    let effects = on_event(
        state,
        Event::Output {
            request,
            channel,
            position: Some(20),
            observed: None,
            epoch: None,
        },
    );
    effects
        .iter()
        .find_map(|e| match e {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
        .expect("durability gate")
}

fn reset_test_fail(state: &mut State, op: OpId, ownership: bool, failure: Failure) -> Vec<Effect> {
    if ownership {
        let effects = on_event(
            state,
            Event::DurableReached {
                op,
                result: Ok(20),
                source: ProofSource::Bucket,
                now_mono_ms: 10,
            },
        );
        assert!(effects
            .iter()
            .any(|e| matches!(e, Effect::VerifyOwnership { .. })));
        on_event(
            state,
            Event::OwnershipVerified {
                op,
                result: Err(failure),
                now_mono_ms: 10,
            },
        )
    } else {
        on_event(
            state,
            Event::DurableReached {
                op,
                result: Err(failure),
                source: ProofSource::Fleet,
                now_mono_ms: 10,
            },
        )
    }
}

#[test]
fn reset_closes_sockets_and_rejects_late_registration_and_output() {
    for ownership in [false, true] {
        for failure in [Failure::Definite, Failure::Ambiguous] {
            for kind in [
                WebSocketKind::Regular,
                WebSocketKind::Outbound,
                WebSocketKind::Hibernatable,
            ] {
                let mut state = reset_test_state();
                reset_test_activate(&mut state, 1, None);
                on_event(
                    &mut state,
                    Event::WebSocketOpened {
                        cell: "c".into(),
                        websocket: 100,
                        kind,
                    },
                );
                let gate = reset_test_gate(&mut state, 1, Channel::Response);
                let effects = reset_test_fail(&mut state, gate, ownership, failure);
                assert!(
                    effects
                        .iter()
                        .any(|e| matches!(e, Effect::CloseWebSocket { websocket: 100, .. })),
                    "reset must close the shell resource: {effects:?}"
                );
                assert_eq!(state.websocket_count("c"), 0);
                assert!(effects.iter().any(|e| matches!(
                    e,
                    Effect::Release {
                        result: Err(RequestError::DurabilityUnproven),
                        ..
                    }
                )));
                let stop = effects
                    .iter()
                    .find_map(|e| match e {
                        Effect::StopRuntime {
                            op,
                            cause: StopCause::Reset,
                            ..
                        } => Some(*op),
                        _ => None,
                    })
                    .expect("discard runtime");
                for stopped in [false, true] {
                    if stopped {
                        on_event(&mut state, Event::RuntimeStopped { op: stop });
                    }
                    let effects = on_event(
                        &mut state,
                        Event::WebSocketOpened {
                            cell: "c".into(),
                            websocket: 101,
                            kind,
                        },
                    );
                    assert!(effects
                        .iter()
                        .any(|e| matches!(e, Effect::CloseWebSocket { websocket: 101, .. })));
                    assert_eq!(state.websocket_count("c"), 0);
                    let effects = on_event(
                        &mut state,
                        Event::Output {
                            request: 1,
                            channel: Channel::Fetch,
                            position: None,
                            observed: None,
                            epoch: None,
                        },
                    );
                    assert!(effects.iter().any(|e| matches!(
                        e,
                        Effect::Release {
                            result: Err(RequestError::DurabilityUnproven),
                            ..
                        }
                    )));
                    assert!(on_event(
                        &mut state,
                        Event::DurableReached {
                            op: gate,
                            result: Ok(20),
                            source: ProofSource::Fleet,
                            now_mono_ms: 10,
                        }
                    )
                    .is_empty());
                    assert!(on_event(
                        &mut state,
                        Event::OwnershipVerified {
                            op: gate,
                            result: Ok(()),
                            now_mono_ms: 11,
                        }
                    )
                    .is_empty());
                }
                reset_test_activate(&mut state, 2, None);
                on_event(
                    &mut state,
                    Event::WebSocketOpened {
                        cell: "c".into(),
                        websocket: 102,
                        kind,
                    },
                );
                on_event(
                    &mut state,
                    Event::WebSocketClosed {
                        cell: "c".into(),
                        websocket: 100,
                    },
                );
                assert!(state.holds_websocket("c", 102));
            }
        }
    }
}

#[test]
fn reset_retires_inflight_alarm_without_consuming_its_durable_wake() {
    for ownership in [false, true] {
        for failure in [Failure::Definite, Failure::Ambiguous] {
            for commit_at_gate in [false, true] {
                let mut state = reset_test_state();
                let effects = reset_test_activate(
                    &mut state,
                    1,
                    Some(RestoredAlarm {
                        at_ms: 10,
                        covered: true,
                    }),
                );
                let timer = effects
                    .iter()
                    .find_map(|e| match e {
                        Effect::ScheduleTimer {
                            timer: timer @ Timer::CellAlarm { .. },
                            ..
                        } => Some(timer.clone()),
                        _ => None,
                    })
                    .expect("alarm timer");
                let effects = on_event(
                    &mut state,
                    Event::TimerFired {
                        timer,
                        now_ms: 10,
                        now_mono_ms: 10,
                    },
                );
                let (alarm, epoch) = effects
                    .iter()
                    .find_map(|e| match e {
                        Effect::FireAlarm { op, epoch, .. } => Some((*op, *epoch)),
                        _ => None,
                    })
                    .expect("fire alarm");
                let mut alarm_gate = None;
                if commit_at_gate {
                    let effects = on_event(
                        &mut state,
                        Event::AlarmFinished {
                            op: alarm,
                            cell: "c".into(),
                            epoch,
                            now_ms: 11,
                            now_mono_ms: 11,
                            result: Ok((wake::AlarmSnapshot::without_wake(None), false, Some(21))),
                        },
                    );
                    alarm_gate = effects.iter().find_map(|e| match e {
                        Effect::AwaitDurable { op, .. } => Some(*op),
                        _ => None,
                    });
                    assert!(alarm_gate.is_some());
                }
                let gate = reset_test_gate(&mut state, 1, Channel::Response);
                let effects = reset_test_fail(&mut state, gate, ownership, failure);
                assert!(!effects.iter().any(|e| matches!(
                    e,
                    Effect::ReconcileWakeEntry { .. } | Effect::FireAlarm { .. }
                )));
                let stop = effects
                    .iter()
                    .find_map(|e| match e {
                        Effect::StopRuntime {
                            op,
                            cause: StopCause::Reset,
                            ..
                        } => Some(*op),
                        _ => None,
                    })
                    .expect("reset stop");
                let late = || Event::AlarmFinished {
                    op: alarm,
                    cell: "c".into(),
                    epoch,
                    now_ms: 12,
                    now_mono_ms: 12,
                    result: Ok((wake::AlarmSnapshot::without_wake(None), false, Some(21))),
                };
                assert!(on_event(&mut state, late()).is_empty());
                if let Some(op) = alarm_gate {
                    assert!(on_event(
                        &mut state,
                        Event::DurableReached {
                            op,
                            result: Ok(21),
                            source: ProofSource::Fleet,
                            now_mono_ms: 12,
                        }
                    )
                    .is_empty());
                }
                on_event(&mut state, Event::RuntimeStopped { op: stop });
                assert!(on_event(&mut state, late()).is_empty());
                let effects = reset_test_activate(
                    &mut state,
                    2,
                    Some(RestoredAlarm {
                        at_ms: 10,
                        covered: true,
                    }),
                );
                assert!(on_event(&mut state, late()).is_empty());
                let timer = effects
                    .iter()
                    .find_map(|e| match e {
                        Effect::ScheduleTimer {
                            timer: timer @ Timer::CellAlarm { .. },
                            ..
                        } => Some(timer.clone()),
                        _ => None,
                    })
                    .unwrap();
                let effects = on_event(
                    &mut state,
                    Event::TimerFired {
                        timer,
                        now_ms: 20,
                        now_mono_ms: 20,
                    },
                );
                assert_eq!(
                    effects
                        .iter()
                        .filter(|e| matches!(e, Effect::FireAlarm { .. }))
                        .count(),
                    1
                );
                assert!(state.validate().is_ok());
            }
        }
    }
}

#[test]
fn successful_proof_keeps_sockets_and_settles_alarm_once() {
    let mut state = reset_test_state();
    let effects = reset_test_activate(
        &mut state,
        1,
        Some(RestoredAlarm {
            at_ms: 10,
            covered: true,
        }),
    );
    on_event(
        &mut state,
        Event::WebSocketOpened {
            cell: "c".into(),
            websocket: 100,
            kind: WebSocketKind::Regular,
        },
    );
    let timer = effects
        .iter()
        .find_map(|e| match e {
            Effect::ScheduleTimer {
                timer: timer @ Timer::CellAlarm { .. },
                ..
            } => Some(timer.clone()),
            _ => None,
        })
        .unwrap();
    let effects = on_event(
        &mut state,
        Event::TimerFired {
            timer,
            now_ms: 10,
            now_mono_ms: 10,
        },
    );
    let (alarm, epoch) = effects
        .iter()
        .find_map(|e| match e {
            Effect::FireAlarm { op, epoch, .. } => Some((*op, *epoch)),
            _ => None,
        })
        .unwrap();
    let effects = on_event(
        &mut state,
        Event::AlarmFinished {
            op: alarm,
            cell: "c".into(),
            epoch,
            now_ms: 11,
            now_mono_ms: 11,
            result: Ok((wake::AlarmSnapshot::without_wake(None), false, Some(21))),
        },
    );
    let gate = effects
        .iter()
        .find_map(|e| match e {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    let effects = on_event(
        &mut state,
        Event::DurableReached {
            op: gate,
            result: Ok(21),
            source: ProofSource::Fleet,
            now_mono_ms: 11,
        },
    );
    assert!(effects
        .iter()
        .any(|e| matches!(e, Effect::VerifyOwnership { op, .. } if *op == gate)));
    assert!(!effects
        .iter()
        .any(|e| matches!(e, Effect::ReconcileWakeEntry { .. })));
    let effects = on_event(
        &mut state,
        Event::OwnershipVerified {
            op: gate,
            result: Ok(()),
            now_mono_ms: 11,
        },
    );
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, Effect::ReconcileWakeEntry { .. }))
            .count(),
        1
    );
    assert!(!effects.iter().any(|e| matches!(
        e,
        Effect::CloseWebSocket { .. } | Effect::StopRuntime { .. }
    )));
    assert!(state.holds_websocket("c", 100));
    assert!(on_event(
        &mut state,
        Event::DurableReached {
            op: gate,
            result: Ok(21),
            source: ProofSource::Fleet,
            now_mono_ms: 11,
        }
    )
    .is_empty());
}

/// A storage failure while an eviction proves the cell refuses the proof
/// and resets the cell, so the eviction cannot keep a database the node
/// cannot read. The proof's late answer changes nothing.
#[test]
fn storage_failure_during_an_eviction_proof_resets_the_cell() {
    let mut state = reset_test_state();
    reset_test_activate(&mut state, 1, None);
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    let effects = on_event(&mut state, Event::Evict { cell: "c".into() });
    let (proof, epoch) = effects
        .iter()
        .find_map(|e| match e {
            Effect::EnsureDurable { op, epoch, .. } => Some((*op, *epoch)),
            _ => None,
        })
        .expect("an eviction proves the cell");
    let cell = "c".to_string();
    let effects = on_event(&mut state, Event::StorageFailed { cell, epoch });
    let reset = |e: &Effect| {
        matches!(
            e,
            Effect::StopRuntime {
                cause: StopCause::Reset,
                ..
            }
        )
    };
    assert!(effects.iter().any(reset), "{effects:?}");
    let late = on_event(
        &mut state,
        Event::DurabilityChecked {
            op: proof,
            result: Ok(()),
        },
    );
    let stops = |e: &Effect| matches!(e, Effect::StopRuntime { .. });
    assert!(!late.iter().any(stops), "{late:?}");
}
