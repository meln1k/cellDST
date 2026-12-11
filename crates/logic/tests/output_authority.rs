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
        .any(|effect| matches!(effect, Effect::Release { result: Ok(_), .. })));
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
    leased_resident_renewing(5_000).0
}

/// [`leased_resident`] on a lease of `ttl_ms`, and the generation of its
/// lease's renew timer.
fn leased_resident_renewing(ttl_ms: u64) -> (State, u64) {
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
            now_mono_ms: 150,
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
                now_mono_ms: 200,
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
                    result: Ok(OwnershipBasis::Read),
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
                    now_mono_ms: 15_199,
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
                    now_mono_ms: 15_199,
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
                now_mono_ms: 15_200,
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
    let read = Ok(OwnershipBasis::Read);
    for (delivered_at, verdict) in [(4_999, read), (5_001, refused), (16_000, refused)] {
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

/// A clean read at `now_mono_ms`: whether it left at once on the lease, or
/// the ownership read it waits on.
fn clean_read(state: &mut State, request: RequestId, now_mono_ms: u64) -> Option<OpId> {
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
fn released_on_lease(effects: &[Effect], request: RequestId) -> bool {
    effects.iter().any(|effect| {
        matches!(effect, Effect::Release { request: r, result: Ok(OwnershipBasis::Lease), .. } if *r == request)
    })
}

/// Renew the lease from `leased_resident_renewing`: the write is issued at
/// 1,667 and lands at `lands_at`.
fn renew(state: &mut State, generation: u64, lands_at: u64) {
    let effects = on_event(
        state,
        Event::TimerFired {
            timer: Timer::NodeLeaseRenew { generation },
            now_ms: 1_667,
            now_mono_ms: 1_667,
        },
    );
    let cas = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::CasNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .expect("renewal write");
    on_event(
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
}

/// A resident cell on a 5 s lease anchored at 1, whose first clean read
/// read the record: the lease vouches for that read until 3,334, the start
/// of its last third. Also the renew timer's generation.
fn read_once_under_lease() -> (State, u64) {
    let (mut state, generation) = leased_resident_renewing(5_000);
    let read = clean_read(&mut state, 2, 200).expect("the first read reads the record");
    on_event(
        &mut state,
        Event::OwnershipVerified {
            op: read,
            result: Ok(()),
            now_mono_ms: 250,
        },
    );
    (state, generation)
}

/// A write of request `request` at `at`, proven by `source` at `proved_at`:
/// the effects of its durability proof.
fn proven_write(
    state: &mut State,
    request: RequestId,
    source: ProofSource,
    at: u64,
    proved_at: u64,
) -> Vec<Effect> {
    on_event(
        state,
        Event::RequestAt {
            request,
            cell: "c".into(),
            now_mono_ms: at,
        },
    );
    let effects = on_event(
        state,
        Event::OutputAt {
            request,
            channel: Channel::Response,
            position: Some(7),
            observed: None,
            epoch: Some(1),
            now_mono_ms: at,
        },
    );
    on_event(
        state,
        Event::DurableReached {
            op: operation(&effects),
            result: Ok(7),
            source,
            now_mono_ms: proved_at,
        },
    )
}

#[test]
fn a_clean_read_reuses_an_ownership_read_until_the_lease_margin() {
    let (mut state, _) = read_once_under_lease();
    // Later clean reads leave at once, up to the margin.
    assert_eq!(clean_read(&mut state, 3, 300), None);
    assert_eq!(clean_read(&mut state, 4, 3_334), None);
    // A fleet-proven write is acknowledged on the same read; a bucket-proven
    // one still reads the record, which costs it nothing it did not pay.
    let effects = proven_write(&mut state, 6, ProofSource::Fleet, 3_334, 3_334);
    assert!(released_on_lease(&effects, 6), "{effects:?}");
    ownership_read(&proven_write(
        &mut state,
        7,
        ProofSource::Bucket,
        3_334,
        3_334,
    ));
    // Inside the margin the lease no longer vouches, though it still holds:
    // reads and fleet-proven writes read the record again.
    assert!(clean_read(&mut state, 5, 3_335).is_some());
    ownership_read(&proven_write(
        &mut state,
        8,
        ProofSource::Fleet,
        3_335,
        3_335,
    ));
    assert!(state.node_authoritative());
}

#[test]
fn a_renewal_before_the_margin_keeps_an_ownership_read() {
    let (mut state, generation) = read_once_under_lease();
    renew(&mut state, generation, 1_700);
    assert_eq!(clean_read(&mut state, 3, 4_000), None);
}

#[test]
fn a_renewal_inside_the_margin_ends_an_ownership_read() {
    // A peer whose clock runs ahead by less than the margin may have read
    // the old record as dead and taken the cell, so the renewed lease
    // vouches only for reads made after it.
    let (mut state, generation) = read_once_under_lease();
    renew(&mut state, generation, 3_400);
    let read = clean_read(&mut state, 3, 3_500).expect("the gap ends the proof");
    on_event(
        &mut state,
        Event::OwnershipVerified {
            op: read,
            result: Ok(()),
            now_mono_ms: 3_550,
        },
    );
    assert_eq!(clean_read(&mut state, 4, 3_600), None);
}

#[test]
fn an_ownership_read_stops_vouching_once_it_is_older_than_its_max_age() {
    // A lifecycle rule can delete the record while the lease holds, and a
    // peer repairs it at another epoch once its own hold ends, without
    // waiting for this node's lease, which here vouches until 20,001.
    let mut state = leased_resident_renewing(30_000).0;
    let read = clean_read(&mut state, 2, 200).expect("the first read reads the record");
    on_event(
        &mut state,
        Event::OwnershipVerified {
            op: read,
            result: Ok(()),
            now_mono_ms: 250,
        },
    );
    // The read is dated by its gate's opening, at 200. A release on the
    // lease does not make it younger.
    let last = 200 + OWNERSHIP_PROOF_MAX_AGE_MS - 1;
    let effects = proven_write(&mut state, 3, ProofSource::Fleet, last - 100, last - 100);
    assert!(released_on_lease(&effects, 3), "{effects:?}");
    assert_eq!(clean_read(&mut state, 4, last), None);
    // A fleet proof is judged when it lands: a write sampled while the read
    // vouched, proven a moment after it aged out, reads the record.
    ownership_read(&proven_write(
        &mut state,
        5,
        ProofSource::Fleet,
        last,
        last + 1,
    ));
}
