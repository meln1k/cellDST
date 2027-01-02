//! Bugs the system DST plants in the shell to show its checks catch them
//! (`sim/fleet/options.rs`'s `Mutation`). Outside the system DST's test
//! build [`on`] is a constant `false`, so a planted branch compiles away.

/// A bug a run may plant, one at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Plant {
    /// `OwnLog::write` waits for a later publication than its own.
    OwnLogLaterSeq,
    /// Recovery's member-fate test never reads a lapsed member as long dead.
    MemberNeverLongDead,
    /// A fleet acknowledgement credits once any member confirmed.
    CreditAnyMember,
    /// The fence recheck reads a predecessor session of this node as live.
    OwnPredecessorLive,
    /// Recovery resumes its own claim without a heartbeat, declares loss
    /// without confirming the claim, and keeps the claim after refusing to
    /// seal: the behaviour before the claim fix.
    StaleRecoveryClaim,
    /// `is_io_failure` has no `LostFrames` arm.
    IgnoreLostFrames,
    /// Peer authentication's clock window is 1 s.
    NarrowClockWindow,
    /// The wake collector deletes only an entry of the exact identity its
    /// cell's retirement record names.
    CollectorExactOnly,
    /// Eager wake cleanup retires inclusively, deleting the entry of the
    /// identity its retirement record keeps.
    InclusiveWakeRetire,
}

#[cfg(all(test, celld_internal_tests))]
thread_local! {
    /// A simulation runs its nodes on its own thread, so the plant is the
    /// run's.
    static PLANTED: std::cell::Cell<Option<Plant>> = const { std::cell::Cell::new(None) };
}

/// Whether the run planted `plant`.
#[cfg(all(test, celld_internal_tests))]
pub(crate) fn on(plant: Plant) -> bool {
    PLANTED.get() == Some(plant)
}

/// Whether the run planted `plant`: never, outside the system DST.
#[cfg(not(all(test, celld_internal_tests)))]
#[inline(always)]
pub(crate) const fn on(_: Plant) -> bool {
    false
}

/// Plant `plant`, or nothing, for every node booted on this thread from now.
#[cfg(all(test, celld_internal_tests))]
pub(crate) fn set(plant: Option<Plant>) {
    PLANTED.set(plant);
}
