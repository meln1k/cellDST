use celld_logic::{
    on_event, pressure, wake, CasOutcome, Channel, Config, Effect, Event, Failure, OpId,
    OwnershipOnEvict, Phase, ProofSource, RequestError, RestoreOutcome, RestoredAlarm,
    RuntimeFailure, State, StopCause, Timer, Unverified, WebSocketKind,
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
    assert!(!state.restarts_in_place("c"), "an activation restores");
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
                result: Err(Unverified::Refused(failure)),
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

/// An idle cell evicting, up to its proof: the proof's op and epoch.
fn evict_to_proof(state: &mut State) -> (OpId, u64) {
    reset_test_activate(state, 1, None);
    on_event(state, Event::ActivityFinished { request: 1 });
    let effects = on_event(state, Event::Evict { cell: "c".into() });
    (effects.iter())
        .find_map(|e| match e {
            Effect::EnsureDurable { op, epoch, .. } => Some((*op, *epoch)),
            _ => None,
        })
        .expect("an eviction proves the cell")
}

fn resets(effects: &[Effect]) -> bool {
    (effects.iter()).any(|e| {
        matches!(
            e,
            Effect::StopRuntime {
                cause: StopCause::Reset,
                ..
            }
        )
    })
}

/// The cell's database fails while its eviction proves it. The shell marks
/// the database, so the core needs neither the report nor the proof's
/// answer first: a report before the answer changes nothing, and the proof
/// that fails on storage refuses the eviction and resets the cell.
#[test]
fn a_proof_that_fails_on_storage_resets_the_cell() {
    let mut state = reset_test_state();
    let (proof, epoch) = evict_to_proof(&mut state);
    let cell = "c".to_string();
    let reported = on_event(&mut state, Event::StorageFailed { cell, epoch });
    assert!(reported.is_empty(), "{reported:?}");
    let answered = on_event(
        &mut state,
        Event::DurabilityChecked {
            op: proof,
            result: Err(RuntimeFailure::Storage),
        },
    );
    assert!(resets(&answered), "{answered:?}");
}

/// The report arrives after a proof that passed: the eviction stop under
/// way fails on the marked database, and the core discards it with a reset
/// stop instead of restarting the cell on it.
#[test]
fn an_eviction_stop_that_fails_on_storage_discards_the_database() {
    let mut state = reset_test_state();
    let (proof, epoch) = evict_to_proof(&mut state);
    let proved = on_event(
        &mut state,
        Event::DurabilityChecked {
            op: proof,
            result: Ok(()),
        },
    );
    let stop = (proved.iter())
        .find_map(|e| match e {
            Effect::StopRuntime {
                op,
                cause: StopCause::Evict { .. },
                ..
            } => Some(*op),
            _ => None,
        })
        .expect("a proved eviction stops the runtime");
    let cell = "c".to_string();
    let reported = on_event(&mut state, Event::StorageFailed { cell, epoch });
    assert!(!resets(&reported), "{reported:?}");
    let failed = on_event(
        &mut state,
        Event::RuntimeStopFailed {
            op: stop,
            failure: RuntimeFailure::Storage,
        },
    );
    assert!(resets(&failed), "{failed:?}");
}

/// An eviction stop that a request cancels, or that runs out its deadline,
/// starts the runtime again on the database the node holds open, at the
/// epoch it holds: a restart in place, which the system DST does not count
/// as a second activation of that epoch. It ends once the cell is resident.
#[test]
fn an_eviction_taken_back_restarts_in_place() {
    for taken_back in [true, false] {
        let mut state = reset_test_state();
        let (proof, epoch) = evict_to_proof(&mut state);
        let proved = on_event(
            &mut state,
            Event::DurabilityChecked {
                op: proof,
                result: Ok(()),
            },
        );
        let op = (proved.iter())
            .find_map(|e| match e {
                Effect::StopRuntime { op, .. } => Some(*op),
                _ => None,
            })
            .expect("a proved eviction stops the runtime");
        let event = match taken_back {
            true => Event::RuntimeStopCancelled { op },
            false => Event::RuntimeStopFailed {
                op,
                failure: RuntimeFailure::Failed,
            },
        };
        let restarted = on_event(&mut state, event);
        let op = (restarted.iter())
            .find_map(|e| match e {
                Effect::StartRuntime {
                    op,
                    cell,
                    epoch: at,
                } if cell == "c" => {
                    assert_eq!(*at, epoch, "a restart in place keeps the epoch");
                    Some(*op)
                }
                _ => None,
            })
            .expect("the runtime starts again");
        assert!(state.restarts_in_place("c"));
        let started = on_event(
            &mut state,
            Event::RuntimeStarted {
                op,
                isolate: None,
                generation: 0,
                result: Ok(()),
            },
        );
        let op = (started.iter())
            .find_map(|e| match e {
                Effect::Publish { op, .. } => Some(*op),
                _ => None,
            })
            .expect("publish");
        on_event(&mut state, Event::Published { op, result: Ok(()) });
        assert!(!state.restarts_in_place("c"));
    }
}
