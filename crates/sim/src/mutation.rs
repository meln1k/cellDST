//! The bugs a run can plant in the simulated shell or bucket, each caught
//! by a check (`SimConfig::mutation`).

/// A known bug planted in the simulated shell or bucket, never in the core.
/// Each one breaks a promise the core relies on, so the check that guards
/// the matching property must fire. A check that stays quiet under its
/// mutation proves nothing when it stays quiet on real code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    /// The bucket applies every owner write whatever its guard, so two
    /// nodes can both win one epoch. Caught by `two-writers`.
    IgnoreCasGuard,
    /// An owner write answers `Applied` but never reaches the bucket. Caught
    /// by `unclaimed-runtime`.
    PhantomClaim,
    /// `Publish` answers success without registering the runtime. Caught by
    /// `local-without-runtime`.
    SkipPublish,
    /// `AwaitDurable` answers at once, before any upload. Caught by
    /// `ack-before-durable` and `read-before-durable`.
    AckBeforeUpload,
    /// A restore reads the prefix below the newest one, missing the last
    /// owner's writes. Caught by `lost-write`.
    StaleRestore,
    /// A read answers without telling the gate what it saw, so it can
    /// reveal writes that are not durable. Caught by `read-before-durable`.
    ReadsBypassGate,
    /// `VerifyOwnership` answers `Ok` without reading the owner record, so a
    /// node that lost the cell still acknowledges into its old epoch.
    /// Caught by `unverified-ack`, and by `late-ack` once a successor has
    /// opened.
    BlindVerify,
    /// The bucket rejects every owner write: nothing is unsafe, but no cell
    /// is ever served. Caught by `liveness`.
    RejectClaims,
    /// A restore loses the first write of its chain: a hole no database
    /// ever held. Caught by `torn-restore`.
    TornRestore,
    /// An owner write keeps the epoch the record already had. Caught by
    /// `epoch-reused`.
    StaleEpoch,
    /// The shell reuses a successful ownership read for later outputs in
    /// that cell epoch, even after a peer took over. Caught by `stale-read`.
    ReuseOwnershipProof,
    /// A WebSocket the core asks to close is reported closed but stays
    /// open. Caught by `evicted-pinned` when a drain then evicts its cell.
    PhantomSocketClose,
    /// The shell never tells the core about a cell's alarm: every report
    /// and every restore says there is none. Caught by `alarm-not-fired`.
    AlarmsUnreported,
    /// A follower confirms as many writes as it was sent, but fsyncs a
    /// different last write. Caught by `unverified-ack` and
    /// `fleet-proof-unbacked`, which compare what the fleet holds write for
    /// write, not only its length.
    FollowerCorrupts,
    /// A handler's error answer goes straight to its client, past the
    /// output gate, as it did before `FailedInTurn`. Caught by
    /// `read-before-durable`.
    ErrorsBypassGate,
    /// A wake entry write answers success but writes nothing. Caught by
    /// `uncovered-alarm` when the cell is then evicted, and by
    /// `crash-uncovered-alarm` when its process dies.
    LostWakeEntry,
    /// An eviction stops the runtime but leaves it in the registry. Caught
    /// by `evicted-but-serving`.
    StaleRegistry,
    /// `RecoverNodeLog` answers at once without recovering anything, so a
    /// takeover restores a bucket that lacks the dead owner's fleet-acked
    /// writes. Caught by `lost-write`.
    SkipLogRecovery,
    /// A follower accepts appends after recovery sealed it. Fresh output
    /// ownership checks can prevent a late ack, but the follower contract
    /// itself must still be checked. Caught by `append-after-seal`.
    FollowerIgnoresSeal,
    /// A peer answers a handoff offer that it accepted the moment the offer
    /// arrives, at the next epoch, without claiming the cell. Caught by
    /// `unclaimed-handoff`.
    AcceptUnclaimed,
    /// A retirement certificate is raised to the alarm the core settled on
    /// without its proof: durable in the bucket, and owned. Its entries
    /// below go while the bucket may still hold an older alarm. Caught by
    /// `alarm-undiscoverable`.
    RetireUnproven,
    /// A restore opens the newest eviction snapshot of any earlier epoch,
    /// even after a takeover, so it misses what other owners wrote since.
    /// Caught by `lost-write`.
    StaleSnapshot,
    /// Epoch GC plans as if the owner's own epoch were the restore chain's
    /// base, without the listing that proves it, so it can delete the base a
    /// restore still needs. Caught by `base-deleted`.
    GcUnlisted,
    /// The collector deletes every wake entry it lists, retired or not.
    /// Caught by `alarm-undiscoverable`.
    CollectUnretired,
    /// A bundle flush counts as durable without the re-read that proves
    /// the session's log was still open when it landed, so a fenced leader
    /// releases writes no recovery drains. Caught by `bundle-credit-unheld`
    /// at the credit. A read released on it later fails
    /// `read-before-durable`, but only on schedules too fragile to pin.
    CreditAfterSeal,
    /// A degraded shipper reopens its log before the bucket holds what it
    /// shipped, so the new epoch's recovery finds no witness to the old
    /// epoch's fleet acks and needs none. Caught by `lost-write`.
    ReopenUntiered,
    /// Recovery declares a bounded loss without waiting for the followers
    /// that might come back, forgiving writes their disks still hold.
    /// Caught by `unjustified-loss`.
    LossWithoutWaiting,
    /// A fleet proof credits the gate as soon as the followers confirm,
    /// without waiting for the lease write that marks the record as maybe
    /// having fleet acks. Caught by `credit-before-activation`.
    CreditBeforeActivation,
    /// Bundle GC deletes every bundle of its session, covered or not.
    /// Caught by `bundle-deleted-uncovered`.
    GcUncovered,
    /// A restore takes the newest epoch that opens at the first position
    /// for the whole chain, and drops the paged epochs that continue it.
    /// Caught by `lost-write`.
    NewestBase,
    /// Epoch GC plans as if the chain's newest epoch were its base, as it
    /// could when no epoch continued a chain, and deletes what a paged
    /// epoch continues. Caught by `unrestorable`.
    GcChainHead,
    /// A donor claims the drain token over another's live claim. Caught by
    /// `donors-overlap`.
    IgnoreDrainToken,
    /// The readiness gate reads another node's released claim as live.
    /// Caught by `ready-stuck`.
    GateReadsReleasedClaim,
    /// The readiness gate stops asking after one unsettled read. Caught by
    /// `ready-stuck`.
    GateStopsAsking,
    /// The shell drops the lease renewal timer the core arms while it holds
    /// no lease, so a process whose first lease write failed never asks
    /// again, and never halts. Caught by `zombie-process`.
    DropLeaseRetry,
    /// The shell stamps an alarm timer's firing a second late on the wall
    /// clock, so the core takes an alarm a second early for due. Caught by
    /// `alarm-not-due`.
    AlarmClockAhead,
    /// The shell drops the core's release of a handler's call to a third
    /// party, so the call waits forever. Caught by `unresolved`.
    LostFetchRelease,
    /// An alarm handler that does not re-arm commits without consuming its
    /// alarm, so the alarm fires again and its call goes out twice. Caught
    /// by `alarm-call-repeated`.
    KeepConsumedAlarm,
    /// The shell repairs a lost owner record past the gap at the first read
    /// that finds it gone and answers the read with it, so the core never
    /// checks the owner's lease, while the owner's ownership read still
    /// vouches for its outputs. Caught by `answer-after-repair`.
    RepairUnderLiveOwner,
    /// The shell condemns heaps but never tells the core, so their cells
    /// stay in them. Caught by `condemned-heap-kept`.
    CondemnedHeapsUnreported,
    /// The core gets no drain grace and a deploy maximum age of zero, so it
    /// cuts the work a drain or a deploy finds running, as celld did.
    /// Caught by `work-cut-early`.
    CutWorkEarly,
    /// A start fails on a database with a bad sector without saying it
    /// failed on storage (`RuntimeFailure::Failed`), as when a rollback's
    /// error hid the I/O error (celld a786d81). The core cleans the cell up instead of discarding
    /// it, and the cleanup's capture, which reads the WAL and not that
    /// page, keeps the database as a local base. Caught by
    /// `kept-unreadable-base`.
    StartFailureUnreported,
    /// A cleanup whose final capture cannot read its database retries
    /// forever instead of reporting `RuntimeStopFailed`, as celld did
    /// before its release named the storage error. The cell never leaves
    /// `Cleaning`. Caught by `liveness`.
    CleanupRetriesUnreadable,
    /// The bucket applies a release of an owner record and the shell
    /// reports it failed (`Failure::Definite`), as production maps every
    /// release error, an applied write with a lost response included. The
    /// core keeps the cell dormant over a record that no longer names it.
    /// Caught by `held-cell-unrecorded`.
    DropReleaseReply,
    /// An owner's write of its own lost record back answers success but
    /// never reaches the bucket, so peers hold the record for a lease and
    /// repair it past the gap. Caught by `lost-record-unrepaired`.
    OwnerRepairUnwritten,
    /// A stopped cell's memory stays in the process's samples, as SQLite's
    /// freed pages on the allocator's free lists did before the trim
    /// (`main.rs`), so a cut yields nothing and the latch holds with idle
    /// cells left. Caught by `walkdown-wedged`.
    RetainedOnClose,
    /// The shell nudges the core to renew its lease after every lease
    /// write that applies, so renewals follow one another as fast as the
    /// bucket answers. Caught by `bucket-ops-over-budget`.
    LeaseNudgeEcho,
    /// The lost-record read and the first-claim re-list find no LTX, as
    /// one LIST that missed every object would (the system DST's
    /// `HideLtx`): a missing record beside LTX reads as never owned, and a
    /// first claim lands at epoch 1 over it. Caught by `epoch-reused` and
    /// `two-writers`.
    HideLtx,
    /// The ingress takes a forward that failed after the peer admitted it
    /// for one that never connected, as a mis-classified error would
    /// (`classify_remote_attempt`), and sends it again. Caught by
    /// `handler-ran-twice`.
    RetryAmbiguousForward,
    /// A handoff's abort of a forwarded request whose handler already runs
    /// answers the ingress `409 stale route`, so it dispatches the request
    /// again. Caught by `handler-ran-twice`.
    AbortBouncesStale,
    /// A streaming handler's chunks after its head take no ticket of their
    /// own: they leave at once, on the head's release, as the bug S15's
    /// comment describes (`types.rs`). Caught by `chunk-before-durable` and
    /// `read-before-durable`, with `Extra::Streams`.
    StreamOneTicket,
    /// A streaming handler takes its next chunk's ticket on the previous
    /// chunk's gate request while that one is still held: two tickets on
    /// one `(request, channel)`. Production keeps the newer output under
    /// that key (`actor.rs`), so the older barrier's release lets the newer
    /// chunk out. With validation on, `State::validate` stops the run
    /// ("two outputs held"); with it off, `read-before-durable` catches it.
    /// With `Extra::Streams`.
    TwoTicketsOneKey,
}

impl Mutation {
    pub const ALL: [Mutation; 52] = [
        Mutation::IgnoreCasGuard,
        Mutation::PhantomClaim,
        Mutation::SkipPublish,
        Mutation::AckBeforeUpload,
        Mutation::StaleRestore,
        Mutation::ReadsBypassGate,
        Mutation::BlindVerify,
        Mutation::RejectClaims,
        Mutation::TornRestore,
        Mutation::StaleEpoch,
        Mutation::ReuseOwnershipProof,
        Mutation::StaleRegistry,
        Mutation::PhantomSocketClose,
        Mutation::LostWakeEntry,
        Mutation::AlarmsUnreported,
        Mutation::SkipLogRecovery,
        Mutation::FollowerIgnoresSeal,
        Mutation::ErrorsBypassGate,
        Mutation::FollowerCorrupts,
        Mutation::AcceptUnclaimed,
        Mutation::RetireUnproven,
        Mutation::StaleSnapshot,
        Mutation::GcUnlisted,
        Mutation::CollectUnretired,
        Mutation::CreditAfterSeal,
        Mutation::ReopenUntiered,
        Mutation::LossWithoutWaiting,
        Mutation::CreditBeforeActivation,
        Mutation::GcUncovered,
        Mutation::NewestBase,
        Mutation::GcChainHead,
        Mutation::IgnoreDrainToken,
        Mutation::GateReadsReleasedClaim,
        Mutation::GateStopsAsking,
        Mutation::DropLeaseRetry,
        Mutation::AlarmClockAhead,
        Mutation::LostFetchRelease,
        Mutation::KeepConsumedAlarm,
        Mutation::RepairUnderLiveOwner,
        Mutation::CondemnedHeapsUnreported,
        Mutation::CutWorkEarly,
        Mutation::StartFailureUnreported,
        Mutation::CleanupRetriesUnreadable,
        Mutation::DropReleaseReply,
        Mutation::OwnerRepairUnwritten,
        Mutation::RetainedOnClose,
        Mutation::LeaseNudgeEcho,
        Mutation::HideLtx,
        Mutation::RetryAmbiguousForward,
        Mutation::AbortBouncesStale,
        Mutation::StreamOneTicket,
        Mutation::TwoTicketsOneKey,
    ];
}
