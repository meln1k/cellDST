// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Effect dispatch keeps ordinary work off the core's lease timer thread.

use super::{CompletedEffect, EffectFuture, Ownership, TimerArm, TimerSlots};
use crate::asyncrt::{delay_queue, DelayQueue};
use crate::ownership_store::now_ms;
use celld_logic::{CasGuard, Event, Failure, LeaseCasOutcome, NodeLeaseRecord, OpId};
use futures_util::stream::FuturesUnordered;
use std::future::Future;

enum EffectJob {
    Spawn(EffectFuture),
    // Lease authority must progress even when the host workers are occupied.
    Lease(EffectFuture),
}

pub(crate) enum LeaseRequest {
    ReadSelf {
        op: OpId,
        node: String,
    },
    Cas {
        op: OpId,
        guard: CasGuard,
        record: NodeLeaseRecord,
        authority_expires_ms: Option<u64>,
    },
}

/// Futures and timer arms emitted by one Actor transition.
#[derive(Default)]
pub struct StepOutput {
    effects: Vec<EffectJob>,
    pub timers: Vec<TimerArm>,
}

impl StepOutput {
    /// Queue ordinary effect work. In production the drain spawns it on the host
    /// runtime immediately after the Actor step, so it runs to completion and
    /// the core polls only its join handle.
    ///
    /// The difference from `spawn_detached` is only visible when a deterministic
    /// driver takes the queue: dropping an unpolled future discards this work
    /// before it starts.
    pub(crate) fn spawn_scoped(
        &mut self,
        future: impl Future<Output = CompletedEffect> + Send + 'static,
    ) {
        self.effects.push(EffectJob::Spawn(Box::pin(future)));
    }

    /// Production behavior is identical to `spawn_scoped`: the work runs to
    /// completion on the host runtime and the core polls only a join handle.
    ///
    /// This method exists because deterministic worlds drop queued futures and
    /// name these tasks by their `actor.rs` spawn site. Starting the work at the
    /// call keeps seeded stop, restore, and durability regressions on their
    /// existing schedules.
    ///
    /// `#[track_caller]` is load-bearing: the simulated spawn records the caller
    /// location as the task's spawn site.
    #[track_caller]
    pub(crate) fn spawn_detached(
        &mut self,
        future: impl Future<Output = CompletedEffect> + Send + 'static,
    ) {
        let task = crate::asyncrt::spawn(future);
        self.spawn_scoped(async move { task.await.expect("actor effect task panicked") });
    }

    pub(crate) fn lease(&mut self, request: LeaseRequest, ownership: &Ownership) {
        let ownership = ownership.clone();
        let future: EffectFuture = match request {
            LeaseRequest::ReadSelf { op, node } => Box::pin(async move {
                let result = ownership.read_self_node_lease(&node).await;
                CompletedEffect::plain(Event::SelfNodeLeaseRead {
                    op,
                    now_ms: now_ms(),
                    now_mono_ms: crate::asyncrt::mono_ms(),
                    result,
                })
            }),
            LeaseRequest::Cas {
                op,
                guard,
                record,
                authority_expires_ms,
            } => Box::pin(async move {
                let attempt_started_mono_ms = crate::asyncrt::mono_ms();
                let node = record.node.clone();
                let candidate_expires_ms = record.expires_ms;
                // Logged before the CAS: with only the completion line, a
                // renewal hung on a storage tail is indistinguishable from
                // a timer that never fired (the n6 fence, 2026-08-11).
                tracing::info!(
                    event = "node_lease_attempt_started",
                    %node,
                    attempt = if authority_expires_ms.is_some() {
                        "renew"
                    } else {
                        "acquire"
                    },
                    prior_authority_headroom_ms = authority_expires_ms
                        .map(|expires_ms| expires_ms.saturating_sub(now_ms()))
                        .unwrap_or(0),
                    "node lease attempt started"
                );
                // A renewal must return while proven authority remains,
                // because only a returned attempt lets the ambiguity
                // read-back run before the watchdog. The 10:15Z R2
                // brownout fenced 9 nodes whose sole hung attempt was
                // still inside the transport's 15 s timeout when the
                // 10 s TTL expired. Bound the attempt to half the
                // remaining authority (capped, floored) and map timeout
                // to Ambiguous — the same conservative outcome a lost
                // response already produces, so safety is unchanged.
                // The stamp survives a timed-out attempt: the backend
                // writes it through the out-parameter synchronously at
                // serialization, before the transport await, so even a
                // dropped future has reported what the possibly-landed
                // body carried.
                let mut stamped_log_state = None;
                let result = match authority_expires_ms {
                    Some(expires_ms) => {
                        let remaining = expires_ms.saturating_sub(now_ms());
                        let bound =
                            std::time::Duration::from_millis((remaining / 2).clamp(250, 2_500));
                        match crate::asyncrt::timeout(
                            bound,
                            ownership.cas_node_lease(guard, record, &mut stamped_log_state),
                        )
                        .await
                        {
                            Ok(result) => result,
                            Err(_) => Err(Failure::Ambiguous),
                        }
                    }
                    None => {
                        ownership
                            .cas_node_lease(guard, record, &mut stamped_log_state)
                            .await
                    }
                };
                let completed_ms = now_ms();
                let elapsed_ms = crate::asyncrt::mono_ms().saturating_sub(attempt_started_mono_ms);
                let prior_authority_headroom_ms = authority_expires_ms
                    .map(|expires_ms| expires_ms.saturating_sub(completed_ms))
                    .unwrap_or(0);
                let candidate_headroom_ms = candidate_expires_ms.saturating_sub(completed_ms);
                let attempt = if authority_expires_ms.is_some() {
                    "renew"
                } else {
                    "acquire"
                };
                let outcome = match &result {
                    Ok(LeaseCasOutcome::Applied { .. }) => "applied",
                    Ok(LeaseCasOutcome::Rejected) => "rejected",
                    Err(Failure::Ambiguous) => "ambiguous",
                    Err(Failure::Definite) => "definite_failure",
                };
                if matches!(&result, Ok(LeaseCasOutcome::Applied { .. })) {
                    tracing::info!(
                        event = "node_lease_attempt",
                        %node,
                        attempt,
                        outcome,
                        elapsed_ms,
                        prior_authority_headroom_ms,
                        candidate_headroom_ms,
                        "node lease attempt completed"
                    );
                } else {
                    tracing::warn!(
                        event = "node_lease_attempt",
                        %node,
                        attempt,
                        outcome,
                        elapsed_ms,
                        prior_authority_headroom_ms,
                        candidate_headroom_ms,
                        "node lease attempt did not apply"
                    );
                }
                CompletedEffect::plain(Event::NodeLeaseCasCompleted {
                    op,
                    now_mono_ms: crate::asyncrt::mono_ms(),
                    result,
                    stamped_log_state,
                })
            }),
        };
        self.effects.push(EffectJob::Lease(future));
    }
}

pub(crate) fn drain_step_output(
    out: &mut StepOutput,
    effects: &mut FuturesUnordered<EffectFuture>,
    delays: &mut DelayQueue<TimerArm>,
    leases: &mut DelayQueue<TimerArm>,
    timers: &mut TimerSlots<delay_queue::Key>,
) {
    for job in out.effects.drain(..) {
        match job {
            EffectJob::Spawn(future) => {
                // Spawn only at the production drain so deterministic drivers
                // can take the futures and retain their existing schedule.
                let task = crate::asyncrt::spawn(future);
                effects.push(Box::pin(async move {
                    task.await.expect("actor effect task panicked")
                }));
            }
            EffectJob::Lease(future) => effects.push(future),
        }
    }
    for arm in out.timers.drain(..) {
        // Slots never change timer kind, so a displaced key belongs to the
        // same queue as its replacement. Lease authority must not queue behind
        // thousands of earlier expired cell alarms or operation deadlines.
        let delays = if matches!(
            arm.slot,
            super::TimerSlot::NodeLeaseRenew | super::TimerSlot::NodeLeaseFence
        ) {
            &mut *leases
        } else {
            &mut *delays
        };
        let delay = std::time::Duration::from_millis(
            arm.at_mono_ms.saturating_sub(crate::asyncrt::mono_ms()),
        );
        let key = delays.insert(arm.clone(), delay);
        if let Some(displaced) = timers.install(&arm, key) {
            delays.remove(&displaced);
        }
    }
}

// The actor's tests on the production runtime and timer queues, not the
// simulated ones.
#[cfg(all(test, not(celld_internal_tests)))]
mod tests {
    use super::super::{
        report_stopped_when_released, Actor, ActorIdentity, ActorInput, AdmissionLimits,
        GateTicket, Message, TimerSlot, WebSocketOpening, MAX_EVICTIONS,
    };
    use super::*;
    use crate::asyncrt::test_runtime as runtime;
    use celld_logic::{OwnerRecord, RequestError, Route, Timer};
    use futures_util::StreamExt;
    use std::collections::BTreeSet;
    use tokio::sync::{mpsc, oneshot};

    /// Run every effect job the Actor queued, feeding each completion back,
    /// until it queues no more.
    async fn complete(actor: &mut Actor, out: &mut StepOutput) {
        while !out.effects.is_empty() {
            for job in std::mem::take(&mut out.effects) {
                let (EffectJob::Spawn(future) | EffectJob::Lease(future)) = job;
                actor.step(ActorInput::Completed(future.await), out);
            }
        }
    }

    /// Route `request` for cell `c`, which must stay on this node.
    async fn route_local(actor: &mut Actor, out: &mut StepOutput, request: u64) {
        let (reply, routed) = oneshot::channel();
        let message = Message::Request {
            request,
            cell: "c".into(),
            capacity_handoff: false,
            handoff_accept: None,
            resident_work: None,
            reply,
        };
        actor.step(ActorInput::Message(message), out);
        complete(actor, out).await;
        assert_eq!(routed.await.unwrap().unwrap().route, Route::Local);
    }

    /// A started, hostless Actor named `node` on in-memory ownership, with
    /// cell `c` activated here for request 1.
    async fn local_actor(node: &str) -> (Actor, StepOutput) {
        let (fence, _) = mpsc::unbounded_channel();
        let limits = AdmissionLimits {
            resident: 4,
            activations: 4,
            evictions: MAX_EVICTIONS,
            releases: 1,
            placement_weight: 1,
        };
        let identity = ActorIdentity {
            node: node.into(),
            advertise: node.into(),
            region: "test".into(),
        };
        let mut actor = Actor::from_environment(limits, false, fence, None, None, identity, None)
            .await
            .unwrap();
        let mut out = StepOutput::default();
        actor.start(&mut out);
        complete(&mut actor, &mut out).await;
        route_local(&mut actor, &mut out, 1).await;
        (actor, out)
    }

    /// Point the in-memory ownership record of cell `c` at `node`.
    async fn set_owner(actor: &Actor, node: &str, epoch: u64) {
        let Ownership::Memory(memory) = &actor.ownership else {
            unreachable!("hostless actors own cells in memory")
        };
        let record = OwnerRecord {
            node: Some(node.into()),
            epoch,
            etag: format!("{node}-{epoch}"),
        };
        memory.lock().await.owners.insert("c".into(), record);
    }

    /// Ask the Actor to release request 1's output, and return its verdict.
    async fn output(
        actor: &mut Actor,
        out: &mut StepOutput,
        ticket: GateTicket,
    ) -> Result<(), RequestError> {
        let (reply, released) = oneshot::channel();
        let message = Message::Output {
            request: 1,
            ticket,
            reply,
        };
        actor.step(ActorInput::Message(message), out);
        complete(actor, out).await;
        released.await.unwrap()
    }

    #[test]
    fn write_output_keeps_one_deadline_through_ownership_verification() {
        runtime().block_on(async {
            let cells = crate::storage::Cells::default();
            let _turn = cells.install();
            let (mut actor, mut out) = local_actor("holder").await;
            out.timers.clear();
            // The hostless durability adapter completes immediately. The
            // real Actor still executes both gate stages and arms its actual
            // timer slots, including their duplicate-operation assertion.
            let ticket = GateTicket::response(Some(7), None);
            assert_eq!(output(&mut actor, &mut out, ticket).await, Ok(()));
            let deadlines = (out.timers.iter())
                .filter(|arm| matches!(arm.timer, Timer::OperationDeadline { .. }))
                .count();
            assert_eq!(deadlines, 1);
        });
    }

    #[test]
    fn outbound_handshake_cannot_register_with_a_replacement_runtime() {
        use crate::ws_registry::{ws_next_id, ws_register, ws_register_outbound, WsOut};

        runtime().block_on(async {
            let cells = crate::storage::Cells::default();
            let _turn = cells.install();
            let (mut actor, mut out) = local_actor("old").await;
            crate::storage::open("c", ":memory:").unwrap();
            let old_origin = crate::storage::cell_lifetime("c").unwrap();

            // A later owner makes the output gate reset the old runtime.
            set_owner(&actor, "successor", 2).await;
            let ticket = GateTicket::response(None, None);
            let refused = output(&mut actor, &mut out, ticket).await;
            assert_eq!(refused, Err(RequestError::DurabilityUnproven));
            // This actor has no V8 host. Perform the database close that the
            // real stop adapter performs before acknowledging RuntimeStopped.
            crate::storage::close("c");
            set_owner(&actor, "old", 3).await;
            route_local(&mut actor, &mut out, 2).await;
            crate::storage::open_at_epoch("c", ":memory:", 3, false, None, false).unwrap();
            let replaced_origin = crate::storage::cell_lifetime("c").unwrap();
            // Reopening at the same epoch also retires the old identity.
            crate::storage::close("c");
            crate::storage::open_at_epoch("c", ":memory:", 3, false, None, false).unwrap();
            let current_origin = crate::storage::cell_lifetime("c").unwrap();
            for (origin, held) in [
                (old_origin, false),
                (replaced_origin, false),
                (current_origin, true),
            ] {
                let socket = ws_next_id();
                ws_register_outbound(socket, "c", None);
                let (transport, mut frames) = mpsc::unbounded_channel();
                ws_register(socket, transport);
                let (reply, registration) = oneshot::channel();
                let message = Message::WebSocketOpened {
                    cell: "c".into(),
                    websocket: socket,
                    opening: WebSocketOpening::Outbound(origin),
                    reply,
                };
                actor.step(ActorInput::Message(message), &mut out);
                let closed = matches!(frames.try_recv(), Ok(WsOut::Close(_, _)));
                assert_eq!(
                    (registration.await.unwrap(), closed),
                    (held, !held),
                    "an old runtime's handshake must not register after reactivation"
                );
                let message = Message::WebSocketClosed {
                    cell: "c".into(),
                    websocket: socket,
                };
                actor.step(ActorInput::Message(message), &mut out);
                crate::ws_registry::ws_unregister(socket);
            }
            crate::storage::close("c");
        });
    }

    #[test]
    fn outbound_open_callback_cannot_move_to_a_reopened_realm() {
        use crate::js::WorkerConfigOptions;
        use crate::js::{CellJob, CellStorage, RequestBody, Worker, WorkerConfig};
        use std::sync::Arc;

        const SRC: &str = concat!(
            "export class Counter { fetch(req) {",
            " if (req.url.endsWith('/state')) return new Response(String(this.socket.readyState));",
            " this.socket = new WebSocket('ws://unused.test/');",
            " return new Response('ok'); } }",
            " export default { fetch() { return new Response('worker'); } };",
        );
        fn fetch(
            url: &str,
            reply: oneshot::Sender<anyhow::Result<crate::js::HttpResponse>>,
        ) -> CellJob {
            CellJob::Fetch {
                request_id: None,
                scope: "Counter:c".into(),
                name: None,
                url: url.into(),
                method: "GET".into(),
                body: RequestBody::Bytes(Default::default()),
                headers: vec![],
                reply,
                order: None,
                settled: None,
            }
        }

        runtime().block_on(async {
            crate::js::Engine::init();
            let (dial, mut dials) = mpsc::unbounded_channel();
            crate::js::set_outbound_ws_tx(dial);
            let config = WorkerConfig::new(WorkerConfigOptions {
                do_classes: vec!["Counter".into()],
                ..WorkerConfigOptions::for_test(SRC, "handshake-test")
            });
            let mut worker = Worker::load_config(Arc::new(config)).unwrap();
            let storage = || CellStorage {
                path: ":memory:",
                epoch: 7,
                replicated_wake: false,
                vfs: None,
            };
            let mut origins = Vec::new();
            let mut websocket = 0;
            for _ in 0..2 {
                worker.own_cell("Counter:c", Some(storage())).unwrap();
                let (reply, _response) = oneshot::channel();
                let (_entry, _ops) = worker.turn_begin_cell(fetch("https://test/", reply), None);
                let dial = dials.try_recv().expect("real JS constructor starts a dial");
                websocket = dial.id;
                origins.push(
                    dial.origin
                        .expect("cell dial carries its initiating lifetime"),
                );
                // Keep the reply alive only for this turn; it must not keep
                // the runtime alive after own_cell gives its storage back.
                drop(dial.reply);
                if origins.len() == 1 {
                    worker.own_cell("Counter:c", None).unwrap();
                    assert!(!origins[0].is_live());
                }
            }
            for (origin, expected) in origins.into_iter().zip([false, true]) {
                let (reply, response) = oneshot::channel();
                let open = CellJob::WsOpen {
                    scope: "Counter:c".into(),
                    ws_id: websocket,
                    facet_opening: None,
                    origin,
                    protocol: String::new(),
                    reply,
                };
                let (_entry, _ops) = worker.turn_begin_cell(open, None);
                let opened = response.await.unwrap();
                assert_eq!(opened.is_ok(), expected, "{opened:?}");
                let (reply, response) = oneshot::channel();
                let (_entry, _ops) =
                    worker.turn_begin_cell(fetch("https://test/state", reply), None);
                let state = response.await.unwrap().unwrap().body;
                assert_eq!(state, if expected { b"1" } else { b"0" });
            }
            worker.own_cell("Counter:c", None).unwrap();
        });
    }

    #[test]
    fn lease_renewal_is_not_queued_behind_expired_cell_deadlines() {
        runtime().block_on(async {
            let mut out = StepOutput::default();
            let now = crate::asyncrt::mono_ms();
            for op in 0..800 {
                out.timers.push(TimerArm {
                    slot: TimerSlot::OperationDeadline(op),
                    ordinal: op,
                    timer: Timer::OperationDeadline { op },
                    at_mono_ms: now,
                });
            }
            // Replacement must remove the old lease key, not an unrelated
            // cell deadline with the same queue-local key.
            for (ordinal, generation, delay) in [(800, 1, 5_000), (801, 2, 100)] {
                out.timers.push(TimerArm {
                    slot: TimerSlot::NodeLeaseRenew,
                    ordinal,
                    timer: Timer::NodeLeaseRenew { generation },
                    at_mono_ms: now + delay,
                });
            }
            let mut effects = FuturesUnordered::new();
            let mut delays = DelayQueue::new();
            let mut leases = DelayQueue::new();
            let mut slots = TimerSlots::default();
            drain_step_output(&mut out, &mut effects, &mut delays, &mut leases, &mut slots);
            let started = crate::asyncrt::mono_ms();
            let mut delivered = BTreeSet::new();
            loop {
                let arm = crate::asyncrt::select! {
                    Some(expired) = delays.next(), if !delays.is_empty() => expired.into_inner(),
                    Some(expired) = leases.next(), if !leases.is_empty() => expired.into_inner(),
                };
                assert!(slots.fire(&arm.slot, arm.ordinal).is_some());
                match arm.timer {
                    Timer::NodeLeaseRenew { generation } => {
                        assert_eq!(generation, 2);
                        assert!(
                            crate::asyncrt::mono_ms() - started < 1_000,
                            "lease timer starved by cell deadline backlog"
                        );
                        assert!(delivered.len() < 800);
                        assert!(leases.is_empty());
                        break;
                    }
                    Timer::OperationDeadline { op } => {
                        assert!(delivered.insert(op));
                    }
                    other => panic!("unexpected timer: {other:?}"),
                }
                let step = crate::asyncrt::mono_ms();
                while crate::asyncrt::mono_ms() - step < 2 {
                    std::hint::spin_loop();
                }
                tokio::task::yield_now().await;
            }
            while let Some(expired) = delays.next().await {
                let arm = expired.into_inner();
                assert!(slots.fire(&arm.slot, arm.ordinal).is_some());
                let Timer::OperationDeadline { op } = arm.timer else {
                    panic!("unexpected timer");
                };
                assert!(delivered.insert(op));
            }
            assert_eq!(delivered, (0..800).collect());
        });
    }

    /// An unbounded cleanup whose release cannot read the database reports
    /// the stop failed on storage at once, so the core can discard it, instead of
    /// retrying an attempt that fails the same way forever.
    #[test]
    fn an_unreadable_cleanup_reports_its_stop_failed() {
        runtime().block_on(async {
            let mut attempts = 0;
            let stop =
                report_stopped_when_released(9, "c".into(), 1, "stop_runtime_retry", None, || {
                    attempts += 1;
                    async {
                        Err(anyhow::anyhow!("final durability failed").context(
                            crate::replication::DatabaseUnreadable {
                                cell: "c".into(),
                                epoch: 1,
                            },
                        ))
                    }
                });
            // Without the report, the loop retries forever.
            let completed = crate::asyncrt::timeout(std::time::Duration::from_secs(5), stop)
                .await
                .expect("the stop reports instead of retrying");
            assert!(matches!(
                completed.event,
                Event::RuntimeStopFailed {
                    op: 9,
                    failure: celld_logic::RuntimeFailure::Storage
                }
            ));
            assert_eq!(attempts, 1);
        });
    }
}
