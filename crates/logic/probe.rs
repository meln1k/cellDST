//! Code probes: rare branches of the core, named and counted when taken.
//!
//! A probe decides nothing. It records that a branch ran, so a simulator or
//! a fleet can tell which rare paths its runs reached and which none did: a
//! fix whose seeds stop failing proves little if no seed reaches the path it
//! changed. Each probe marks one branch; the list below is the whole set,
//! and [`Probe::ALL`] names every one, so a report can list those never hit.

macro_rules! probes {
    ($($(#[doc = $doc:literal])* $name:ident,)*) => {
        /// One probed branch of the core.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum Probe {
            $($(#[doc = $doc])* $name,)*
        }

        impl Probe {
            /// Every probe, in declaration order.
            pub const ALL: &'static [Probe] = &[$(Probe::$name,)*];
            /// How many probes there are.
            pub const COUNT: usize = Self::ALL.len();

            /// The probe's name, as declared.
            pub fn name(self) -> &'static str {
                match self {
                    $(Probe::$name => stringify!($name),)*
                }
            }
        }
    };
}

probes! {
    // The output gate.
    /// An output was refused because the node held no lease.
    GateRefusedUnauthoritative,
    /// An output sampled at an epoch its cell no longer runs was refused.
    GateRefusedEpochMoved,
    /// A read that observed an unproven write waits for a proof of it.
    GateReadHeldOnObserved,
    /// A read reuses a durability proof from the current residency.
    GateReadUsesProven,
    /// A read finds no open durability barrier on its cell.
    GateReadNoBarrier,
    /// A read with no barrier to trail is released on an earlier ownership
    /// read the node lease still vouches for.
    GateReadUsesLeasedOwnership,
    /// A fleet-proven write is released on an earlier ownership read the
    /// node lease still vouches for.
    GateWriteUsesLeasedOwnership,
    /// A lease renewal read a resident cell's record again in the
    /// background (`refresh_ownership`).
    OwnershipRefreshIssued,
    /// A background read named this node, and became the cell's proof.
    OwnershipRefreshed,
    /// A background read did not name this node, failed, or answered after
    /// a late renewal: the cell's proof is dropped.
    OwnershipRefreshRefused,
    /// A background read found the record naming another node or epoch:
    /// the cell resets, as a refused output's does.
    OwnershipRefreshSuperseded,
    /// A node-lease renewal landed inside the prior lease's ownership
    /// margin, so earlier ownership reads stop vouching for later outputs.
    LeaseRenewedInsideMargin,
    /// A fleet durability proof advances a gate to ownership verification.
    GateProvenByFleet,
    /// An ownership read confirmed this gate's exact node and epoch.
    GateOwnershipConfirmed,
    /// A proof failed outright.
    GateProofFailed,
    /// An ownership read refused a gate.
    GateOwnershipRefused,
    /// An ownership read confirmed a gate, but reached the core after this
    /// node's lease had lapsed.
    GateOwnershipAfterLease,
    /// A gate outlived the operation deadline.
    GateDeadline,

    // Resets: a failed proof stops the runtime.
    /// A reset stops a cell that holds a WebSocket.
    ResetWithWebSocket,
    /// A reset stops a cell while its alarm handler is firing.
    ResetWhileAlarmFiring,
    /// A reset fails an alarm handler's commit still at the gate.
    ResetFailsAlarmCommit,
    /// The cell's local database failed an I/O call or is failed closed,
    /// and the core resets the cell.
    ResetOnStorageFailure,
    /// A runtime whose database failed an I/O call failed to start, and
    /// its stop discards the database instead of proving it.
    CleanupDiscardsFailedStorage,
    /// An eviction's proof failed on the cell's database: the core refuses
    /// the eviction and resets the cell.
    ProofFailedOnStorage,
    /// An eviction stop failed on the cell's database: the core discards
    /// it with a reset stop instead of restarting on it.
    EvictionUnreadableDiscards,
    /// A cleanup's final capture could not read its database, and the core
    /// discards it with a reset stop instead.
    CleanupUnreadableDiscards,
    /// A reset's stop landed with requests queued behind it, which never
    /// reached the discarded runtime.
    ResetStopWithQueuedRequests,

    // Alarms.
    /// A handler's commit finished after its cell left the epoch it fired at.
    AlarmFinishedSuperseded,
    /// A handler failed, or its commit was not proven: the alarm re-arms.
    AlarmFinishedFailed,
    /// A handler settled on an observation that arrived while it ran.
    AlarmSettledOnStagedObservation,
    /// A handler failed or outlived its deadline, its fired alarm was
    /// re-armed as covered, and the newest alarm state staged behind it was
    /// not yet covered by a wake entry.
    AlarmRearmedOverUncovered,
    /// An observation arrived while the alarm was firing and was staged.
    AlarmObservationStaged,
    /// An observation from a runtime being reset was ignored.
    AlarmObservationDuringReset,
    /// An observation older than one already taken was ignored.
    AlarmObservationStale,
    /// An alarm change cancelled the cell's eviction.
    AlarmCancelledEviction,
    /// A covered report of the alarm an evicting cell already holds left
    /// the eviction running.
    AlarmConfirmedEviction,
    /// A restore reported no alarm while the core held one armed, so the
    /// armed one stays.
    RestoreKeepsArmedAlarm,
    /// An alarm timer woke a cell that was not resident here.
    AlarmTimerWokeCell,
    /// An alarm timer on a quiescing cell of a draining node was put off.
    AlarmTimerDeferredForDrain,
    /// An alarm timer on a cell a draining node gave up was dropped.
    AlarmTimerDroppedDraining,
    /// An alarm timer fired while the cell was between phases, and retried.
    AlarmTimerRetried,
    /// A firing alarm cancelled the cell's eviction.
    AlarmFireCancelledEviction,
    /// A firing alarm outlived the operation deadline.
    AlarmDeadline,

    // Activation.
    /// A restore failed: the cell parks dormant.
    RestoreFailed,
    /// A restore failed for a cell a clean reload was resuming.
    ResumeFailed,
    /// A clean reload found its cell's record no longer naming this node at
    /// its database's epoch: a peer took it while the process restarted.
    ResumeSuperseded,
    /// A runtime start outlived its deadline.
    StartTimedOut,
    /// A publish failed.
    PublishFailed,
    /// A dead owner's log recovery failed, and the activation backs off.
    LogRecoveryFailed,
    /// A dead owner's log recovery failed too often, and the requests fail.
    LogRecoveryGaveUp,
    /// An activation's owner read outlived its deadline.
    OwnerReadDeadline,
    /// A node lease read outlived its deadline.
    NodeLeaseReadDeadline,
    /// A log recovery outlived its deadline.
    LogRecoveryDeadline,
    /// A capacity read outlived its deadline.
    CapacityReadDeadline,
    /// An ownership claim outlived its deadline.
    ClaimDeadline,
    /// The read that settles an ambiguous claim outlived its deadline.
    ReconcileDeadline,

    // Remote route refresh-ahead.
    /// A request in a remote route's last third started its background
    /// re-resolve.
    RouteRefreshStarted,
    /// A background re-resolve proved the route again and extended it.
    RouteRefreshExtended,
    /// A background re-resolve could not extend the route, which lapses.
    RouteRefreshSpent,
    /// A background re-resolve read outlived its deadline.
    RouteRefreshDeadline,

    // Capacity placement.
    /// A newer advisory sample made a previously refused peer eligible again.
    CapacityRefusalRefreshed,
    /// A successful capacity lookup found no eligible peer, so demand waits
    /// locally and may shed an idle resident to make room.
    CapacityPeersExhausted,
    /// Demand needs a slot, but no idle resident is safe to shed.
    CapacityShedNoCandidate,
    /// A queued cell's deadline refused its requests, but an alarm wake or a
    /// record confirmation keeps the cell parked behind the gate.
    QueuedKeptParked,

    // Memory pressure.
    /// A latched node's last cut landed, and the futility stop judged that
    /// shedding cannot reach the resume line: it holds the latch, cuts
    /// nothing more and evicts no idle cell.
    ShedStoppedFutile,
    /// The stop would have held, but a cell on its way in at the last cut
    /// has landed since, hiding what the cut gave back, so the walk down
    /// takes a fresh cut instead.
    ShedRecutAfterActivationLanded,

    // Stops and handoffs.
    /// A swap stop ended on a draining node: the cell starts again at the
    /// same epoch, for the drain to prove and evict.
    SwapStopWhileDraining,
    /// A swap's restart failed: the runtime is gone, and its database is
    /// still open at the epoch the swap stopped without a proof, so a
    /// cleanup stop proves and closes it.
    SwapRestartFailed,
    /// A cell's heap was condemned, so the swap pump moves it to another
    /// heap at once.
    SwapOffCondemnedHeap,
    /// A drain's grace ran out while work still ran on a cell being handed
    /// off, so the core cancels it.
    DrainGraceCancelled,
    /// A deploy moved a cell before its maximum age, at a safe point the
    /// cell reached on its own, cutting nothing.
    SwapAtIdlePoint,
    /// A drain within its grace admitted the output gate of work it waits
    /// for, instead of queueing it behind the cell's own handoff.
    DrainGraceGateAdmitted,
    /// A message on a WebSocket reached a resident cell whose forced swap
    /// already cancelled its activity, and queues for the restarted runtime.
    WebSocketAfterSwapCancel,
    /// A runtime start failed outside a swap: a cleanup stop closes the
    /// database its restore opened.
    StartFailed,
    /// A request arrived mid-eviction, so the cell activates again.
    EvictionTurnedAround,
    /// An eviction made for room released the cell's owner record.
    EvictionReleasedOwner,
    /// An eviction's durability proof failed, and the cell stays.
    EvictionRefused,
    /// An eviction's durability proof outlived its deadline.
    EvictionDeadline,
    /// A bounded stop gave up, and the runtime restarts in place.
    StopFailedRestarts,
    /// A draining node refused to claim a cell another node or no node
    /// owns (`refuse_new_ownership_during_drain`).
    ClaimRefusedWhileDraining,
    /// A dormant cell's owner record was released to hand it off.
    DormantReleased,
    /// A dormant cell with WebSockets parked on it was released.
    DormantReleasedWithSockets,
    /// A drain or the balancer kept a dormant cell whose tail no restore
    /// here has folded, rather than release a record a peer would restore
    /// without it.
    DormantKeptUnfolded,
    /// Of those, a cell whose claim here landed with no restore, so the
    /// tail an earlier epoch left in this node's log stays unfolded.
    DormantKeptUnrestored,
    /// A restarted process confirmed a cell its record still names here and
    /// parked it dormant without a restore. Nothing is left to fold: the
    /// process took its lease only after its predecessor's log was sealed
    /// or recovered into the bucket.
    DormantConfirmedUnrestored,
    /// An owner record release outlived its deadline.
    ReleaseDeadline,
    /// An alarm timer or wake hint reached a dormant cell reserved for a
    /// balancing handoff, while its owner-record release was in flight.
    WakeDuringHandoff,
    /// A successor's adoption outlived its deadline.
    AdoptDeadline,

    // Lost owner records.
    /// A read found a cell's owner record lost, and the owner the newest
    /// LTX names is live: the cell routes to it.
    LostRecordRoutedToOwner,
    /// A read found the record lost, and this node would repair it past the
    /// gap, but holds it: a lease has not passed since it first found the
    /// loss. The cell's requests fail.
    LostRecordHeld,
    /// A held cell's cold route was refused without a read.
    LostRecordRefused,
    /// A read found the record lost with its owner's lease dead, or this
    /// node its owner, and asked the shell to repair it.
    LostRecordRepaired,
    /// An owner whose ownership read found its record missing repairs it at
    /// the epoch it holds.
    LostRecordRepairedByOwner,

    // The node lease.
    /// The first lease write failed, and the core retries it.
    InitialLeaseFailed,
    /// The node fenced itself and halts.
    NodeFenced,
    /// An adopted lease's expiry falls less than a TTL after the monotonic
    /// clock's origin, so its anchor cannot name it, and the node fences:
    /// a forward clock step early in uptime.
    LeaseAnchorUnrepresentable,
}
