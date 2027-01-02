//! The core's decisions as `tracing` events, on target `celld::core_audit`.
//!
//! The actor turns each event the core applies into [`Fact`]s: one per
//! decision a reader needs with its fields (an adoption, a claim, a runtime
//! start), then one `core_event` that names the event and its effects and
//! gives every cell's phase. `main` turns the target off unless `RUST_LOG`
//! names it, so a node pays one callsite check per event; an operator who
//! turns it on reads what the core decided and why. The system DST's checks
//! receive the same facts directly, from the process's
//! [`CoreObserver`](crate::asyncrt::CoreObserver).

use celld_logic::{Effect, Event, State, Timer};
use std::fmt;

/// The names of an enum's variants, and the name of a value's variant.
/// The match is exhaustive, so a new variant stops the build until it is
/// listed.
macro_rules! variant_names {
    ($all:ident, $name:ident, $ty:ident: $($variant:ident)*) => {
        pub const $all: &[&str] = &[$(stringify!($variant),)*];

        pub fn $name(value: &$ty) -> &'static str {
            match value {
                $($ty::$variant { .. } => stringify!($variant),)*
            }
        }
    };
}

variant_names!(EFFECTS, effect_name, Effect:
    EvictionAdmission EvictionFinished ScheduleTimer ReadSelfNodeLease CasNodeLease
    ReadLocalCells DiscardLocal ReadOwner RepairOwner ReadNodeLease RecoverNodeLog ReadCapacityPeers
    CasOwner ReconcileWakeEntry ReleaseOwner AdoptReleased CancelCellActivity Restore StartRuntime
    Publish EnsureDurable AwaitDurable VerifyOwnership StopRuntime AbandonEvictionStop
    FireAlarm Complete Release CompleteWorker CloseWebSocket Halt
);

variant_names!(EVENTS, event_name, Event:
    StartNodeLease SelfNodeLeaseRead NodeLeaseCasCompleted LocalCellsRead TimerFired Request
    RequestAt CapacityRequestAt HandoffRequestAt WebSocketRequestAt GateRequestAt
    WorkerRequest BeginPreserve Cancel ActivityFinished Output OutputAt DurableReached
    OwnershipVerified WebSocketOpened WebSocketClosed AlarmObserved AlarmFinished WakeHint
    WakeHintAt OwnerRead OwnerLost OwnerRepaired NodeLogRecovered NudgeNodeLease NodeLeaseRead
    CapacityPeersRead OwnerCasCompleted OwnerReleased SuccessorAdopted RestoreCompleted RuntimeStarted
    GenerationChanged Published DurabilityChecked RuntimeStopped RuntimeStopFailed
    RuntimeStopCancelled Evict EvictRequested LoadSampled HeapsCondemned InvalidateRemote StorageFailed
    NodeFenced
    ReleaseAll Rebalance
);

variant_names!(TIMERS, timer_name, Timer:
    NodeLeaseRenew NodeLeaseFence CellAlarm OperationDeadline QueuedActivation
    OwnerLogRecoveryRetry DrainGrace
);

/// One thing the core decided in an applied event, in the order the actor
/// emits them: the event's facts, its effects' facts, then [`Applied`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fact {
    /// `Event::ReleaseAll`: the process's drain began.
    ReleaseAll,
    /// `Event::SuccessorAdopted` with a successor: `node` took the cell
    /// offered by operation `op` at `epoch`.
    SuccessorAdopted { op: u64, node: String, epoch: u64 },
    /// `Effect::AdoptReleased`: the core asks a peer to adopt `cell`.
    AdoptReleased {
        op: u64,
        cell: String,
        released_epoch: u64,
    },
    /// `Effect::CasOwner`: a claim of `cell` at `epoch`. `absent`: the
    /// claim is over no record. `guard` is the guard's `Debug` form.
    CasOwner {
        cell: String,
        epoch: u64,
        takeover: bool,
        absent: bool,
        guard: String,
    },
    /// `Effect::ReadOwner`: the core reads `cell`'s owner record.
    ReadOwner { cell: String },
    /// `Effect::StartRuntime`. `in_place`: the core restarts the runtime on
    /// the database it holds open, at the epoch it already holds
    /// (`State::restarts_in_place`): a generation swap's second half, or a
    /// bounded eviction it gave up. Every other start is an activation, at an
    /// epoch the process has not started before.
    StartRuntime {
        cell: String,
        epoch: u64,
        in_place: bool,
    },
    /// `Effect::CasNodeLease`: the core writes the node's lease, as
    /// operation `op`.
    CasNodeLease { op: u64 },
    /// `Event::NodeLeaseCasCompleted`: the shell reported how lease write
    /// `op` ended.
    NodeLeaseCasCompleted { op: u64, outcome: LeaseCasOutcome },
    /// `Effect::CancelCellActivity`. `with_requests`: it cancels running
    /// requests, not only sockets or an alarm.
    CancelCellActivity { cell: String, with_requests: bool },
    /// `Effect::StopRuntime`. `reset`: its cause is `StopCause::Reset`.
    StopRuntime {
        cell: String,
        epoch: u64,
        reset: bool,
    },
    /// The event itself.
    Applied(Applied),
}

/// How the shell reported a lease write ended
/// (`Event::NodeLeaseCasCompleted::result`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeaseCasOutcome {
    Applied {
        etag: String,
    },
    Rejected,
    /// `Failure::Definite`: the write did not commit.
    NotCommitted,
    Ambiguous,
}

impl LeaseCasOutcome {
    fn of(result: &Result<celld_logic::LeaseCasOutcome, celld_logic::Failure>) -> Self {
        match result {
            Ok(celld_logic::LeaseCasOutcome::Applied { etag }) => {
                Self::Applied { etag: etag.clone() }
            }
            Ok(celld_logic::LeaseCasOutcome::Rejected) => Self::Rejected,
            Err(celld_logic::Failure::Definite) => Self::NotCommitted,
            Err(celld_logic::Failure::Ambiguous) => Self::Ambiguous,
        }
    }
}

/// `applied <etag>`, `rejected`, `not-committed` or `ambiguous`.
impl fmt::Display for LeaseCasOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Applied { etag } => write!(formatter, "applied {etag}"),
            Self::Rejected => formatter.write_str("rejected"),
            Self::NotCommitted => formatter.write_str("not-committed"),
            Self::Ambiguous => formatter.write_str("ambiguous"),
        }
    }
}

/// An applied event: what it was, what the core returned, and the state
/// it left.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied {
    pub event: &'static str,
    /// The timer that fired, for `Event::TimerFired`.
    pub timer: Option<&'static str>,
    pub effects: Vec<&'static str>,
    /// The timer of each `Effect::ScheduleTimer`.
    pub timers: Vec<&'static str>,
    /// Every cell the core holds, with its phase's reported name.
    pub cells: Vec<(String, &'static str)>,
    /// Each probed branch taken since the core started, with its count.
    pub probes: Vec<(celld_logic::Probe, u64)>,
    /// The event and the effects, as `{event:?} => {effects:?}`.
    pub detail: String,
}

/// Whether the audit is on: the actor clones an event for it only then.
pub fn enabled() -> bool {
    #[cfg(celld_internal_tests)]
    if crate::asyncrt::observer().is_some() {
        return true;
    }
    tracing::enabled!(target: "celld::core_audit", tracing::Level::INFO)
}

/// What the core decided when it applied `event` and returned `effects`,
/// leaving `state`.
pub fn facts(state: &State, event: &Event, effects: &[Effect]) -> Vec<Fact> {
    let mut facts = Vec::new();
    match event {
        Event::ReleaseAll { .. } => facts.push(Fact::ReleaseAll),
        Event::SuccessorAdopted {
            op,
            result: Ok(adopted),
        } => facts.push(Fact::SuccessorAdopted {
            op: *op,
            node: adopted.node.clone(),
            epoch: adopted.epoch,
        }),
        Event::NodeLeaseCasCompleted { op, result, .. } => {
            facts.push(Fact::NodeLeaseCasCompleted {
                op: *op,
                outcome: LeaseCasOutcome::of(result),
            })
        }
        _ => {}
    }
    for effect in effects {
        facts.extend(match effect {
            Effect::AdoptReleased {
                op,
                cell,
                released_epoch,
                ..
            } => Some(Fact::AdoptReleased {
                op: *op,
                cell: cell.clone(),
                released_epoch: *released_epoch,
            }),
            Effect::CasOwner {
                cell,
                guard,
                epoch,
                takeover,
                ..
            } => Some(Fact::CasOwner {
                cell: cell.clone(),
                epoch: *epoch,
                takeover: *takeover,
                absent: matches!(guard, celld_logic::CasGuard::Absent),
                guard: format!("{guard:?}"),
            }),
            Effect::ReadOwner { cell, .. } => Some(Fact::ReadOwner { cell: cell.clone() }),
            Effect::StartRuntime { cell, epoch, .. } => Some(Fact::StartRuntime {
                cell: cell.clone(),
                epoch: *epoch,
                in_place: state.restarts_in_place(cell),
            }),
            Effect::CasNodeLease { op, .. } => Some(Fact::CasNodeLease { op: *op }),
            Effect::CancelCellActivity { cell, requests, .. } => Some(Fact::CancelCellActivity {
                cell: cell.clone(),
                with_requests: !requests.is_empty(),
            }),
            Effect::StopRuntime {
                cell, epoch, cause, ..
            } => Some(Fact::StopRuntime {
                cell: cell.clone(),
                epoch: *epoch,
                reset: matches!(cause, celld_logic::StopCause::Reset),
            }),
            _ => None,
        });
    }
    facts.push(Fact::Applied(Applied {
        event: event_name(event),
        timer: match event {
            Event::TimerFired { timer, .. } => Some(timer_name(timer)),
            _ => None,
        },
        effects: effects.iter().map(effect_name).collect(),
        timers: (effects.iter())
            .filter_map(|effect| match effect {
                Effect::ScheduleTimer { timer, .. } => Some(timer_name(timer)),
                _ => None,
            })
            .collect(),
        cells: (state.cell_phases())
            .map(|(cell, phase)| (cell.to_string(), phase))
            .collect(),
        probes: (state.probes()).filter(|(_, count)| *count > 0).collect(),
        detail: format!("{event:?} => {effects:?}"),
    }));
    facts
}

/// Emit `facts` on `celld::core_audit`, each under its own event name, and
/// hand them to the system DST's observer when it watches this process.
pub fn emit(facts: &[Fact]) {
    #[cfg(celld_internal_tests)]
    if let Some(observer) = crate::asyncrt::observer() {
        observer.facts(facts);
    }
    for fact in facts {
        match fact {
            Fact::ReleaseAll => tracing::info!(target: "celld::core_audit", "core_release_all"),
            Fact::SuccessorAdopted { op, node, epoch } => tracing::info!(
                target: "celld::core_audit",
                op, node = %node, epoch, "core_successor_adopted"
            ),
            Fact::AdoptReleased {
                op,
                cell,
                released_epoch,
            } => tracing::info!(
                target: "celld::core_audit",
                op, cell = %cell, released_epoch, "core_adopt_released"
            ),
            Fact::CasOwner {
                cell,
                epoch,
                takeover,
                absent,
                guard,
            } => tracing::info!(
                target: "celld::core_audit",
                cell = %cell, epoch, takeover, absent, guard = %guard, "core_cas_owner"
            ),
            Fact::ReadOwner { cell } => {
                tracing::info!(target: "celld::core_audit", cell = %cell, "core_read_owner")
            }
            Fact::StartRuntime {
                cell,
                epoch,
                in_place,
            } => tracing::info!(
                target: "celld::core_audit",
                cell = %cell, epoch, in_place, "core_start_runtime"
            ),
            Fact::CasNodeLease { op } => {
                tracing::info!(target: "celld::core_audit", op, "core_cas_node_lease")
            }
            Fact::NodeLeaseCasCompleted { op, outcome } => tracing::info!(
                target: "celld::core_audit",
                op, outcome = %outcome, "core_node_lease_cas_completed"
            ),
            Fact::CancelCellActivity {
                cell,
                with_requests,
            } => tracing::info!(
                target: "celld::core_audit",
                cell = %cell, with_requests, "core_cancel_cell_activity"
            ),
            Fact::StopRuntime { cell, epoch, reset } => tracing::info!(
                target: "celld::core_audit",
                cell = %cell, epoch, reset, "core_stop_runtime"
            ),
            Fact::Applied(applied) => tracing::info!(
                target: "celld::core_audit",
                event = applied.event,
                timer = applied.timer.unwrap_or(""),
                effects = %Joined(applied.effects.iter().copied()),
                timers = %Joined(applied.timers.iter().copied()),
                cells = %Joined((applied.cells.iter()).map(|(cell, phase)| Pair(cell, phase))),
                probes = %Joined((applied.probes.iter()).map(|(probe, count)| Pair(probe.name(), count))),
                detail = %applied.detail,
                "core_event"
            ),
        }
    }
}

/// Every event name [`emit`] uses, in the order [`facts`] gives them.
pub const NAMES: &[&str] = &[
    "core_release_all",
    "core_successor_adopted",
    "core_adopt_released",
    "core_cas_owner",
    "core_read_owner",
    "core_start_runtime",
    "core_cas_node_lease",
    "core_node_lease_cas_completed",
    "core_cancel_cell_activity",
    "core_stop_runtime",
    "core_event",
];

/// A comma-separated list, as a field's `Display`.
struct Joined<I>(I);

impl<I: Clone + Iterator<Item = T>, T: fmt::Display> fmt::Display for Joined<I> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, item) in self.0.clone().enumerate() {
            if index > 0 {
                formatter.write_str(",")?;
            }
            write!(formatter, "{item}")?;
        }
        Ok(())
    }
}

/// `key=value`.
struct Pair<K, V>(K, V);

impl<K: fmt::Display, V: fmt::Display> fmt::Display for Pair<K, V> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}={}", self.0, self.1)
    }
}
