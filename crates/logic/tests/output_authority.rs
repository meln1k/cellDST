use celld_logic::*;

fn operation(effects: &[Effect]) -> OpId {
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

fn ownership_read(effects: &[Effect]) -> OpId {
    assert!(!effects
        .iter()
        .any(|effect| matches!(effect, Effect::Release { result: Ok(()), .. })));
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::VerifyOwnership { op, cell, epoch } if cell == "c" && *epoch == 1 => Some(*op),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected fresh ownership read: {effects:?}"))
}

fn resident() -> State {
    let mut state = State::new("holder", config(false));
    activate(&mut state);
    state
}

/// A resident holder whose authority comes from a 5 s node lease, renewed at
/// monotonic instant 1.
fn leased_resident() -> State {
    let mut state = State::new("holder", config(true));
    let spec = NodeLeaseSpec {
        addr: "holder".into(),
        peer_protocol: 1,
        generation: "g".into(),
        resume_generation: None,
        ttl_ms: 5_000,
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
    on_event(&mut state, Event::LocalCellsRead { result: Ok(vec![]) });
    assert!(state.node_authoritative());
    activate(&mut state);
    state
}

fn config(require_node_lease: bool) -> Config {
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

fn activate(state: &mut State) {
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

fn output(
    state: &mut State,
    request: RequestId,
    channel: Channel,
    observed: Option<u64>,
) -> Vec<Effect> {
    on_event(
        state,
        Event::OutputAt {
            request,
            channel,
            position: None,
            observed,
            epoch: Some(1),
            now_mono_ms: 200,
        },
    )
}

fn write_awaiting_ownership(state: &mut State, source: ProofSource) -> OpId {
    let effects = on_event(
        state,
        Event::OutputAt {
            request: 1,
            channel: Channel::Response,
            position: Some(7),
            observed: None,
            epoch: Some(1),
            now_mono_ms: 150,
        },
    );
    let op = operation(&effects);
    let effects = on_event(
        state,
        Event::DurableReached {
            op,
            result: Ok(7),
            source,
        },
    );
    ownership_read(&effects)
}

#[test]
fn clean_and_already_proven_outputs_refuse_superseded_ownership_on_every_channel() {
    for channel in [
        Channel::Response,
        Channel::Fetch,
        Channel::WsHibernatable,
        Channel::WsSelf,
        Channel::Service,
        Channel::CellRpc,
        Channel::R2,
        Channel::Tcp,
        Channel::Queue,
        Channel::Sync,
    ] {
        for observed in [None, Some(7)] {
            let mut state = resident();
            if observed.is_some() {
                let op = write_awaiting_ownership(&mut state, ProofSource::Bucket);
                on_event(
                    &mut state,
                    Event::OwnershipVerified {
                        op,
                        result: Ok(()),
                        now_mono_ms: 200,
                    },
                );
            }
            // A successor has now acquired the cell and acknowledged a write.
            // This new request's sample belongs to the old holder. Its locally
            // durable position does not prove that this epoch still owns it.
            on_event(&mut state, Event::ActivityFinished { request: 1 });
            on_event(
                &mut state,
                Event::RequestAt {
                    request: 2,
                    cell: "c".into(),
                    now_mono_ms: 200,
                },
            );
            let effects = output(&mut state, 2, channel, observed);
            let op = ownership_read(&effects);
            let effects = on_event(
                &mut state,
                Event::OwnershipVerified {
                    op,
                    result: Err(Failure::Definite),
                    now_mono_ms: 200,
                },
            );
            assert!(effects.iter().any(|effect| matches!(effect,
                Effect::Release { request: 2, channel: released, result: Err(_) } if *released == channel
            )));
            let late = on_event(
                &mut state,
                Event::OwnershipVerified {
                    op,
                    result: Ok(()),
                    now_mono_ms: 200,
                },
            );
            assert!(!late
                .iter()
                .any(|effect| matches!(effect, Effect::Release { .. })));
        }
    }
}

#[test]
fn delayed_ownership_completion_covers_old_samples_not_later_outputs_or_chunks() {
    for source in [ProofSource::Bucket, ProofSource::Fleet] {
        let mut state = resident();
        // This immutable response was sampled while we still owned the cell.
        let old = write_awaiting_ownership(&mut state, source);
        // The GET succeeded at the store, but its completion is delayed until
        // after takeover and a successor acknowledgement. The first request
        // overlaps that write and may still return its old snapshot.
        on_event(
            &mut state,
            Event::RequestAt {
                request: 2,
                cell: "c".into(),
                now_mono_ms: 200,
            },
        );
        let effects = output(&mut state, 2, Channel::Fetch, None);
        let later = ownership_read(&effects);
        assert_ne!(old, later);
        // A duplicate durability completion cannot release either sample or
        // issue another GET that could be mistaken for the original one.
        assert!(on_event(
            &mut state,
            Event::DurableReached {
                op: old,
                result: Ok(7),
                source,
            }
        )
        .is_empty());
        let effects = on_event(
            &mut state,
            Event::OwnershipVerified {
                op: old,
                result: Ok(()),
                now_mono_ms: 200,
            },
        );
        let released: Vec<_> = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Release {
                    request,
                    result: Ok(()),
                    ..
                } => Some(*request),
                _ => None,
            })
            .collect();
        assert_eq!(released, [1]);
        // The same stream's next chunk is another sample, not part of the
        // already-authorized response head. Cached durability is insufficient.
        let effects = output(&mut state, 1, Channel::Response, Some(7));
        let chunk = ownership_read(&effects);
        assert_ne!(chunk, old);
        assert_ne!(chunk, later);
        let effects = on_event(
            &mut state,
            Event::OwnershipVerified {
                op: later,
                result: Err(Failure::Definite),
                now_mono_ms: 200,
            },
        );
        for (request, channel) in [(2, Channel::Fetch), (1, Channel::Response)] {
            assert_eq!(effects.iter().filter(|effect| matches!(effect,
                Effect::Release { request: r, channel: c, result: Err(_) } if *r == request && *c == channel
            )).count(), 1);
        }
        assert!(on_event(
            &mut state,
            Event::OwnershipVerified {
                op: chunk,
                result: Ok(()),
                now_mono_ms: 200,
            }
        )
        .is_empty());
    }
}

#[test]
fn gate_deadline_spans_durability_and_ownership_and_ignores_late_success() {
    for (write, source) in [
        (false, None),
        (true, None),
        (true, Some(ProofSource::Bucket)),
        (true, Some(ProofSource::Fleet)),
    ] {
        let mut state = resident();
        let effects = on_event(
            &mut state,
            Event::OutputAt {
                request: 1,
                channel: Channel::Response,
                position: write.then_some(7),
                observed: None,
                epoch: Some(1),
                now_mono_ms: 200,
            },
        );
        let op = if write {
            operation(&effects)
        } else {
            ownership_read(&effects)
        };
        let deadlines: Vec<_> = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::ScheduleTimer {
                    timer: Timer::OperationDeadline { op },
                    at_mono_ms,
                } => Some((*op, *at_mono_ms)),
                _ => None,
            })
            .collect();
        assert_eq!(deadlines, [(op, 15_200)]);

        // Spend almost the entire gate budget before durability completes.
        // Starting the owner read must not grant another 15 seconds.
        on_event(
            &mut state,
            Event::RequestAt {
                request: 2,
                cell: "c".into(),
                now_mono_ms: 15_199,
            },
        );
        if let Some(source) = source {
            let effects = on_event(
                &mut state,
                Event::DurableReached {
                    op,
                    result: Ok(7),
                    source,
                },
            );
            assert_eq!(ownership_read(&effects), op);
            assert!(!effects
                .iter()
                .any(|effect| matches!(effect, Effect::ScheduleTimer { .. })));
            assert!(on_event(
                &mut state,
                Event::DurableReached {
                    op,
                    result: Ok(7),
                    source,
                }
            )
            .is_empty());
        }
        on_event(&mut state, Event::ActivityFinished { request: 1 });
        let effects = on_event(
            &mut state,
            Event::TimerFired {
                timer: Timer::OperationDeadline { op },
                now_ms: 15_200,
                now_mono_ms: 15_200,
            },
        );
        assert_eq!(
            effects
                .iter()
                .filter(|effect| matches!(
                    effect,
                    Effect::Release {
                        request: 1,
                        result: Err(_),
                        ..
                    }
                ))
                .count(),
            1
        );
        assert!(effects.iter().any(|effect| matches!(
            effect,
            Effect::StopRuntime {
                cause: StopCause::Reset,
                ..
            }
        )));
        assert!(on_event(
            &mut state,
            Event::OwnershipVerified {
                op,
                result: Ok(()),
                now_mono_ms: 15_200,
            }
        )
        .is_empty());
        assert!(on_event(
            &mut state,
            Event::DurableReached {
                op,
                result: Ok(7),
                source: ProofSource::Bucket,
            }
        )
        .is_empty());
    }
}

#[test]
fn ownership_answer_delivered_after_the_node_lease_lapsed_refuses_the_write() {
    // Seed 660217: the owner GET completes, then the process pauses past its
    // lease before the answer reaches the core. Meanwhile a successor took the
    // cell over and declared this fleet-proven but unacknowledged write lost.
    // Acting on the answer at or past the lease's end fences the node, as its
    // fence timer would have, and the fence refuses the write.
    let refused = Err(RequestError::NodeFenced);
    for (delivered_at, verdict) in [(4_999, Ok(())), (5_001, refused), (16_000, refused)] {
        let mut state = leased_resident();
        let op = write_awaiting_ownership(&mut state, ProofSource::Fleet);
        let effects = on_event(
            &mut state,
            Event::OwnershipVerified {
                op,
                result: Ok(()),
                now_mono_ms: delivered_at,
            },
        );
        let released: Vec<_> = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Release {
                    request: 1, result, ..
                } => Some(*result),
                _ => None,
            })
            .collect();
        assert_eq!(released, [verdict], "delivered at {delivered_at}");
        let halted = effects
            .iter()
            .any(|effect| matches!(effect, Effect::Halt { .. }));
        assert_eq!(halted, verdict.is_err(), "delivered at {delivered_at}");
    }
}
