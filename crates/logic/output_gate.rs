// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The output gate: one choke point every egress passes through.
//!
//! # The rule
//!
//! Nothing that reveals a cell's state may leave this process without proving
//! both durability and ownership for that output sample. A client told about a
//! write that a crash then discards has been told something false, and no later
//! message can retract a side effect that has already left.
//!
//! # The implementation contract
//!
//! [`Channel`] enumerates every route that can reveal a cell's state. The shell
//! holds each effect and sends an [`Event::OutputAt`] with its route and the
//! sample-time monotonic instant. This module applies one durability/ownership
//! rule to every route and returns the same route in an [`Effect::Release`].
//!
//! Each part of that contract has one implementation counterpart:
//!
//! | contract | implementation |
//! | --- | --- |
//! | enumerate every output route | the [`Channel`] enum |
//! | apply one rule to every route | the `channel` argument to [`State::output`] |
//! | release only revealable state | the output's barrier, or the barrier it trails, has settled |
//! | let the held effect leave | [`Effect::Release`] with `Ok` |
//!
//! **The core does not read the channel.** It stores what the shell gave it and
//! hands the same value back. A `match` on [`Channel`] inside this module would
//! split the invariant into one independent rule per channel. Per-channel code
//! belongs in the shell and is limited to how an effect is held and how it is
//! released.
//!
//! # Why one choke point
//!
//! Earlier implementations split this rule between a core reader gate, a shell
//! WebSocket queue, and an in-handler position check. Each mechanism had a
//! different view of the outstanding writes, so one channel could miss a write
//! that another mechanism knew about. One core barrier map gives every channel
//! the same view.
//!
//! # The second way a barrier opens
//!
//! Every channel passes through [`State::output`]. Not every barrier is opened
//! by one: `alarm_finished` opens its own when a firing's consuming commit is
//! unproven, owned by [`GateOwner::Alarm`] rather than by an output. An alarm
//! is not a channel -- it settles by replay into the core, not by
//! release to the shell, so a [`Channel`] variant could not carry it -- but its
//! barrier lives in the same per-cell map, which is what matters here: a
//! read-only output trails the newest barrier on its cell without asking who
//! opened it, so it trails an alarm's unproven write exactly as it trails a
//! request's.
//!
//! An earlier alarm path proved its write inside [`Effect::FireAlarm`] without
//! registering a core barrier. A read-only output could therefore miss that
//! unproven write. The alarm now opens a barrier in the same map, so every
//! reader observes it.
//!
//! # A streamed body is more than one output
//!
//! The model treats a response as atomic, and for a complete response it is:
//! one release covers every byte. A response whose body streams is not atomic.
//! The head is released while nothing is pending, and the producer then keeps
//! running; a chunk it makes later can read a commit another event made after
//! that release. So the shell takes one ticket per chunk on
//! [`Channel::Response`], not one ticket for the response. The producer is a
//! single pump that awaits each chunk's ticket before it asks for the next
//! chunk, which is what keeps a held chunk from overtaking a released one.

use crate::*;

impl State {
    /// **The output gate. Every channel passes through here.**
    ///
    /// The implementation contract is meant to be checked line by line:
    ///
    /// - `channel` names the route. This function stores it but does not branch
    ///   on it, so every channel uses one rule.
    /// - every sample needs an ownership read issued after its proof, unless
    ///   it is read-only or fleet-proven, an earlier read of this residency
    ///   named this node at this epoch, that read is younger than half the
    ///   lease, and the node lease has vouched for it without a gap since
    ///   (`ownership_vouched`). Lease renewals read the record again in the
    ///   background (`refresh_ownership`) to keep that read young. The
    ///   lease alone proves no residency's first output: only a read shows
    ///   the claim or resume it began with is what the record says.
    ///
    /// A write opens its own barrier and waits for a proof that covers its
    /// position. A read-only output that observed a committed write no
    /// verified proof covers yet waits for that proof itself: the handler
    /// that wrote takes its ticket only when it answers, so a reader that
    /// answers before that finds no barrier for what it read. Otherwise a
    /// read-only output joins the newest barrier open on its cell, because a
    /// reader can start after a write commits and before its proof lands.
    /// Comparing the reader's own start and end positions therefore decides
    /// nothing.
    pub(crate) fn output(
        &mut self,
        request: RequestId,
        channel: Channel,
        position: Option<u64>,
        observed: Option<u64>,
        epoch: Option<Epoch>,
        effects: &mut Vec<Effect>,
    ) {
        let held = Held { request, channel };
        // Authority is checked here, not only at request start: a handler can
        // start under a live node lease and reach its output after that lease
        // expired. Releasing then would reveal work a successor owner can
        // already have replaced.
        if !self.node_authoritative() {
            self.probe(Probe::GateRefusedUnauthoritative);
            effects.push(Effect::Release {
                request,
                channel,
                result: Err(RequestError::NodeFenced),
            });
            return;
        }
        // A ticket sampled before its request pinned the cell names the epoch
        // it sampled at. A reset between the sample and the pin discarded that
        // epoch's unproven writes, and the pin then activated the next epoch:
        // a proof there covers nothing the ticket asks about, so the ticket
        // fails rather than acknowledge a discarded write. Both reads and
        // writes require residency; a sampled epoch also prevents proving
        // the old sample against a newly resident epoch.
        if let Some(sampled) = epoch {
            if self
                .resident_cell(request)
                .is_none_or(|(_, current)| current != sampled)
            {
                self.probe(Probe::GateRefusedEpochMoved);
                effects.push(Effect::Release {
                    request,
                    channel,
                    result: Err(RequestError::DurabilityUnproven),
                });
                return;
            }
        }
        match (position, observed) {
            (Some(position), _) => self.open_write_barrier(held, position, effects),
            (None, Some(observed)) => match self.resident_cell(request) {
                Some((cell, epoch)) if self.proven_covers(&cell, epoch, observed) => {
                    self.probe(Probe::GateReadUsesProven);
                    self.trail_open_barrier(held, effects)
                }
                Some((cell, epoch)) => self.hold_observed(held, cell, epoch, observed, effects),
                // The ticket names a commit no proof covers, on a cell that is
                // no longer resident to prove it. Fail closed, as a write in
                // that state does, rather than release what a read-only
                // ticket on a cell with nothing to prove would release.
                None => effects.push(Effect::Release {
                    request,
                    channel,
                    result: Err(RequestError::DurabilityUnproven),
                }),
            },
            (None, None) => self.trail_open_barrier(held, effects),
        }
    }

    /// Whether a verified proof of this residency, at `epoch`, already covers
    /// `observed`.
    fn proven_covers(&self, cell: &CellId, epoch: Epoch, observed: u64) -> bool {
        self.cells
            .get(cell)
            .and_then(|record| record.proven_position)
            .is_some_and(|(proven_at, proven)| proven_at == epoch && proven >= observed)
    }

    /// Hold a read-only output that observed a committed write no verified
    /// proof covers yet. It joins a barrier on its cell whose position covers
    /// what it observed, and opens one at that position otherwise: the proof
    /// is then the reader's own, and the writer's later ticket opens a barrier
    /// a proof already satisfies.
    fn hold_observed(
        &mut self,
        held: Held,
        cell: CellId,
        epoch: Epoch,
        observed: u64,
        effects: &mut Vec<Effect>,
    ) {
        self.probe(Probe::GateReadHeldOnObserved);
        if let Some((_, barrier)) = self.barriers.iter_mut().rev().find(|(_, barrier)| {
            barrier.cell == cell
                && barrier.epoch == epoch
                && matches!(barrier.phase,
                    GatePhase::AwaitingDurability { position } if position >= observed)
        }) {
            barrier.followers.push(held);
            return;
        }
        self.open_write_barrier(held, observed, effects);
    }

    /// Record a verified proof, so a later read-only output that observed no
    /// more than `position` at this epoch needs only a fresh ownership proof.
    fn note_proven(&mut self, cell: &CellId, epoch: Epoch, position: u64) {
        let Some(record) = self.cells.get_mut(cell) else {
            return;
        };
        record.proven_position = Some(match record.proven_position {
            Some((proven_at, proven)) if proven_at == epoch => (epoch, proven.max(position)),
            _ => (epoch, position),
        });
    }

    /// Open the output gate for a local write: hold its output until the
    /// cell's committed `position` is proven replicated. The request must still
    /// be a live local activity on its cell, resident at the epoch that
    /// committed the write; otherwise durability cannot be proven for it and
    /// the output fails rather than falsely acknowledging the write.
    fn open_write_barrier(&mut self, held: Held, position: u64, effects: &mut Vec<Effect>) {
        let request = held.request;
        let Some((cell, epoch)) = self.resident_cell(request) else {
            effects.push(Effect::Release {
                request,
                channel: held.channel,
                result: Err(RequestError::DurabilityUnproven),
            });
            return;
        };
        let phase = GatePhase::AwaitingDurability { position };
        self.open_gate(GateOwner::Output(held), cell, epoch, phase, effects);
    }

    /// Open a gate in its first phase: register its barrier, start the proof
    /// that phase waits on, and arm the one deadline that bounds the gate
    /// through every later phase. A gate opens only here.
    pub(crate) fn open_gate(
        &mut self,
        owner: GateOwner,
        cell: CellId,
        epoch: Epoch,
        phase: GatePhase,
        effects: &mut Vec<Effect>,
    ) {
        let op = self.op();
        self.barriers.insert(
            op,
            Barrier {
                owner,
                cell: cell.clone(),
                epoch,
                phase,
                opened: self.lease_stamp(),
                followers: Vec::new(),
            },
        );
        effects.push(match phase {
            GatePhase::AwaitingDurability { position } => Effect::AwaitDurable {
                op,
                cell,
                epoch,
                position,
            },
            GatePhase::VerifyingWrite { .. } | GatePhase::VerifyingSample => {
                Effect::VerifyOwnership { op, cell, epoch }
            }
        });
        // A held output must not hang its client forever on a swallowed
        // proof or ownership read.
        if let Some(deadline_ms) = self.config.operation_deadline_ms {
            effects.push(Effect::ScheduleTimer {
                timer: Timer::OperationDeadline { op },
                at_mono_ms: self.now_mono_ms.saturating_add(deadline_ms),
            });
        }
    }

    /// The cell a live local request runs against, and the epoch it is
    /// resident at. `None` when the request is not active or its cell is not
    /// resident.
    fn resident_cell(&self, request: RequestId) -> Option<(CellId, Epoch)> {
        self.active_requests.get(&request).and_then(|id| {
            match self.cells.get(id).map(|cell| &cell.phase) {
                Some(Phase::Resident { epoch }) => Some((id.clone(), *epoch)),
                _ => None,
            }
        })
    }

    /// Join a pending durability proof, whose subsequent ownership GET will
    /// cover this sample too. An already-issued GET cannot cover a later
    /// sample: even a delayed successful response predates that sample.
    /// Without a joinable barrier, release on an ownership read the lease
    /// still vouches for, or open an ownership-only gate for this output.
    ///
    /// The reuse trades the fresh read's independence from clocks for its
    /// object-store round trip, for as long as the residency lasts: a peer
    /// whose clock runs ahead of this node's by more than the lease's
    /// margin, or a VM suspend the monotonic clock does not count, can let
    /// a read reveal a superseded epoch's state.
    /// `durable_reached` makes the same trade for fleet-proven writes.
    fn trail_open_barrier(&mut self, held: Held, effects: &mut Vec<Effect>) {
        let Some((cell, epoch)) = self.resident_cell(held.request) else {
            effects.push(Effect::Release {
                request: held.request,
                channel: held.channel,
                result: Err(RequestError::DurabilityUnproven),
            });
            return;
        };
        if let Some((_, barrier)) = self.barriers.iter_mut().rev().find(|(_, barrier)| {
            barrier.cell == cell
                && barrier.epoch == epoch
                && matches!(barrier.phase, GatePhase::AwaitingDurability { .. })
        }) {
            barrier.followers.push(held);
        } else if self.ownership_vouched(&cell, epoch) {
            self.probe(Probe::GateReadUsesLeasedOwnership);
            effects.push(Effect::Release {
                request: held.request,
                channel: held.channel,
                result: Ok(OwnershipBasis::Lease),
            });
        } else {
            self.probe(Probe::GateReadNoBarrier);
            let phase = GatePhase::VerifyingSample;
            self.open_gate(GateOwner::Output(held), cell, epoch, phase, effects);
        }
    }

    /// Whether an earlier ownership read of this residency, at `epoch`, still
    /// covers a sample taken now, read-only or fleet-proven: the node lease
    /// vouches, and so does the read's stamp (`LeaseStamp::vouches`).
    fn ownership_vouched(&self, cell: &CellId, epoch: Epoch) -> bool {
        let Some(max_age_ms) = self.ownership_proof_max_age_ms() else {
            return false;
        };
        self.lease_vouches_for_ownership()
            && (self.cells.get(cell)).is_some_and(|record| {
                matches!(record.phase, Phase::Resident { epoch: resident } if resident == epoch)
                    && (record.ownership_proof).is_some_and(|proof| {
                        let (now_ms, now_mono_ms) = (self.now_ms, self.now_mono_ms);
                        proof.vouches(self.lease_continuity, now_ms, now_mono_ms, max_age_ms)
                    })
            })
    }

    /// The stamp an ownership read issued now is dated by.
    fn lease_stamp(&self) -> LeaseStamp {
        LeaseStamp {
            continuity: self.lease_continuity,
            issued_ms: self.now_ms,
            issued_mono_ms: self.now_mono_ms,
        }
    }

    /// How long an ownership read vouches for later outputs, on the lease
    /// this node holds (`NodeLeaseSpec::ownership_proof_max_age_ms`).
    fn ownership_proof_max_age_ms(&self) -> Option<u64> {
        (self.active_lease()).map(|held| held.spec.ownership_proof_max_age_ms())
    }

    /// Read the record of every resident cell with an ownership proof again,
    /// off the request path, on each renewal of the node lease, a third of
    /// the lease apart, so a cell in use keeps a read its outputs can
    /// release on, and a node serving a cell whose record was lost finds it
    /// gone (`lost_record.rs`). A residency with no read yet is left to its
    /// first output, which must read: the lease alone proves no residency's
    /// first output. A cell whose read is in flight is not read again, nor
    /// one whose read is younger than a twelfth of a lease, as after a
    /// renewal the log tier moved forward. Such a read reaches the next
    /// renewal younger than five twelfths of a lease, which leaves that
    /// renewal's own read a twelfth to answer before the proof lapses;
    /// skipping any older one leaves it too little, and its outputs read
    /// the record themselves.
    pub(crate) fn refresh_ownership(&mut self, effects: &mut Vec<Effect>) {
        let Some(spec) = (self.active_lease()).map(|held| held.spec.clone()) else {
            return;
        };
        if !self.lease_vouches_for_ownership() {
            return;
        }
        let max_age_ms = spec.ownership_proof_max_age_ms();
        let young_ms = max_age_ms.saturating_sub(spec.renew_cadence_ms()) / 2;
        // A read older than a proof's age could prove nothing when it
        // answers: forget it, and read again.
        let now_mono_ms = self.now_mono_ms;
        (self.ownership_refreshes)
            .retain(|_, read| now_mono_ms.saturating_sub(read.stamp.issued_mono_ms) < max_age_ms);
        let in_flight: BTreeSet<&CellId> = (self.ownership_refreshes.values())
            .map(|read| &read.cell)
            .collect();
        let due: Vec<(CellId, Epoch)> = (self.cells.iter())
            .filter_map(
                |(id, cell)| match (cell.phase.clone(), cell.ownership_proof) {
                    (Phase::Resident { epoch }, Some(proof))
                        if !in_flight.contains(id)
                            && now_mono_ms.saturating_sub(proof.issued_mono_ms) >= young_ms =>
                    {
                        Some((id.clone(), epoch))
                    }
                    _ => None,
                },
            )
            .collect();
        for (cell, epoch) in due {
            self.probe(Probe::OwnershipRefreshIssued);
            let op = self.op();
            let read = OwnershipRead {
                cell: cell.clone(),
                epoch,
                stamp: self.lease_stamp(),
            };
            self.ownership_refreshes.insert(op, read);
            effects.push(Effect::VerifyOwnership { op, cell, epoch });
        }
    }

    /// An ownership read of a resident cell answered, a gate's or a
    /// background one. While the cell is still resident at the read's
    /// epoch, an answer naming this node, under the lease continuity it was
    /// issued under, becomes the cell's proof unless a later read's already
    /// is; any other drops the proof, so the next output reads the record
    /// itself. A record found missing is this node's to restore
    /// (`own_record_lost`). Returns whether the read proved ownership.
    fn ownership_read_answered(
        &mut self,
        read: &OwnershipRead,
        result: Result<(), Unverified>,
        effects: &mut Vec<Effect>,
    ) -> bool {
        let continuity = self.lease_continuity;
        let Some(cell) = self.cells.get_mut(&read.cell) else {
            return false;
        };
        if cell.phase != (Phase::Resident { epoch: read.epoch }) {
            return false;
        }
        if result.is_ok() && read.stamp.continuity == continuity {
            if (cell.ownership_proof)
                .is_none_or(|proof| proof.issued_mono_ms <= read.stamp.issued_mono_ms)
            {
                cell.ownership_proof = Some(read.stamp);
            }
            return true;
        }
        cell.ownership_proof = None;
        if result == Err(Unverified::Lost) {
            self.own_record_lost(&read.cell, read.epoch, effects);
        }
        false
    }

    /// A background ownership read answered (`ownership_read_answered`).
    /// One acted on after this node's lease lapsed proves nothing. One that
    /// found the record naming another node or epoch resets the cell, as a
    /// refused output's read does: the node stops serving a cell it knows
    /// it lost, and never restores that epoch if the record is lost later
    /// (swarm 1544).
    fn ownership_refreshed(
        &mut self,
        read: OwnershipRead,
        result: Result<(), Unverified>,
        effects: &mut Vec<Effect>,
    ) {
        let resident = (self.cells.get(&read.cell))
            .is_some_and(|cell| cell.phase == Phase::Resident { epoch: read.epoch });
        let result = match self.node_authoritative() {
            true => result,
            false => Err(Unverified::Refused(Failure::Definite)),
        };
        let proved = self.ownership_read_answered(&read, result, effects);
        if !resident {
            return;
        }
        if result == Err(Unverified::Superseded) {
            self.probe(Probe::OwnershipRefreshSuperseded);
            self.reset_cell(&read.cell, read.epoch, effects);
            return;
        }
        self.probe(match proved {
            true => Probe::OwnershipRefreshed,
            false => Probe::OwnershipRefreshRefused,
        });
    }

    /// A gated write's durability proof completed. Acknowledge the write only
    /// when the replica proved a position that *covers* it — a shorter proof
    /// (a lagging or lying replicator) fails it rather than acknowledging a
    /// write the node cannot actually restore. Any error fails it. A completion
    /// for a gate already drained (fence or deadline) is ignored — the
    /// versioned-op discipline used throughout the core.
    pub(crate) fn durable_reached(
        &mut self,
        op: OpId,
        result: Result<u64, Failure>,
        source: ProofSource,
        effects: &mut Vec<Effect>,
    ) {
        let Some(gate) = self.barriers.get_mut(&op) else {
            return;
        };
        let GatePhase::AwaitingDurability { position } = gate.phase else {
            return;
        };
        let proven = matches!(result, Ok(durable) if durable >= position);
        // Durability alone does not establish current cell ownership. Even a
        // fleet proof can precede this sample's takeover, so a write needs an
        // exact owner read before its release -- or, for a fleet proof, an
        // earlier read of this residency the node lease still vouches for.
        // A bucket proof always reads: it is already a store round trip.
        if proven {
            gate.phase = GatePhase::VerifyingWrite { position };
            let (cell, epoch) = (gate.cell.clone(), gate.epoch);
            if source == ProofSource::Fleet {
                self.probe(Probe::GateProvenByFleet);
            }
            if source == ProofSource::Fleet && self.ownership_vouched(&cell, epoch) {
                self.probe(Probe::GateWriteUsesLeasedOwnership);
                self.settle_gate(op, Some(OwnershipBasis::Lease), effects);
                return;
            }
            effects.push(Effect::VerifyOwnership { op, cell, epoch });
            return;
        }
        // A proof shorter than the position leaves the write unproven. The
        // replicator answers with the position it was asked for, but the
        // event carries the position it proved, and that is what counts.
        if result.is_err() {
            self.probe(Probe::GateProofFailed);
        }
        self.settle_gate(op, None, effects);
    }

    /// Ownership verification for this gate's samples. A record that no longer
    /// names this node at this epoch fails them exactly like an unproven
    /// durability result: refuse and reset, never acknowledge into an
    /// orphaned lineage.
    pub(crate) fn ownership_verified(
        &mut self,
        op: OpId,
        result: Result<(), Unverified>,
        effects: &mut Vec<Effect>,
    ) {
        if let Some(read) = self.ownership_refreshes.remove(&op) {
            self.ownership_refreshed(read, result, effects);
            return;
        }
        if !self.barriers.get(&op).is_some_and(|gate| {
            matches!(
                gate.phase,
                GatePhase::VerifyingWrite { .. } | GatePhase::VerifyingSample
            )
        }) {
            return;
        }
        // The read proved ownership when the store answered, not now. If this
        // process stalled after that answer until its node lease lapsed, a
        // successor may have taken the cell over meanwhile -- and, with every
        // follower gone, declared this fleet-proven write lost before it was
        // ever acknowledged. The event's instant has already advanced the
        // clock, so the lease is judged where the answer is acted on, and a
        // lapsed one fences the node as its fence timer would: the fence
        // refuses this gate and every other one.
        if !self.node_authoritative() {
            self.probe(Probe::GateOwnershipAfterLease);
            self.fence_node(HaltReason::NodeLeaseExpired, effects);
            return;
        }
        self.probe(match result {
            Ok(()) => Probe::GateOwnershipConfirmed,
            Err(_) => Probe::GateOwnershipRefused,
        });
        // A read that found the record lost refuses the output all the
        // same: nothing showed the record naming this node when it left.
        let gate = &self.barriers[&op];
        let read = OwnershipRead {
            cell: gate.cell.clone(),
            epoch: gate.epoch,
            stamp: gate.opened,
        };
        self.ownership_read_answered(&read, result, effects);
        let basis = result.is_ok().then_some(OwnershipBasis::Read);
        self.settle_gate(op, basis, effects);
    }

    /// Release one withheld output, unpinning it first so the cleanup that
    /// ends -- shedding, eviction -- is queued ahead of the release.
    pub(crate) fn release_held(
        &mut self,
        held: Held,
        result: Result<OwnershipBasis, RequestError>,
        effects: &mut Vec<Effect>,
    ) {
        if self.gate_pinned.remove(&held.request) {
            self.activity_finished(held.request, effects);
        }
        effects.push(Effect::Release {
            request: held.request,
            channel: held.channel,
            result,
        });
    }

    /// Settle gate `op`: proven on `basis`, or, with none, unproven.
    pub(crate) fn settle_gate(
        &mut self,
        op: OpId,
        basis: Option<OwnershipBasis>,
        effects: &mut Vec<Effect>,
    ) {
        let Some(gate) = self.barriers.remove(&op) else {
            return;
        };
        let proven = basis.is_some();
        let result = if let Some(basis) = basis {
            if let GatePhase::VerifyingWrite { position } = gate.phase {
                self.note_proven(&gate.cell, gate.epoch, position);
            }
            Ok(basis)
        } else {
            Err(RequestError::DurabilityUnproven)
        };
        match gate.owner {
            // Unpin before releasing: the cleanup this ends -- shedding,
            // eviction -- is queued ahead of the response, so a caller that
            // sees its write acknowledged sees the residency it released too.
            // `activity_finished` re-checks the barrier map, so a request
            // holding a second gated write simply re-pins itself here.
            GateOwner::Output(held) => self.release_held(held, result, effects),
            // The alarm settles only now. A proven commit replays the
            // observation the handler made, which routes through
            // `alarm_observed` and orders the consume-side wake-entry delete
            // -- after the proof, by construction. An unproven one takes the
            // re-arm branch a failed handler takes, so the entry stays
            // discoverable and at-least-once holds. The replay carries no
            // position, so it settles rather than opening a second barrier.
            GateOwner::Alarm {
                alarm,
                snapshot,
                covered,
            } => {
                let outcome = if proven {
                    Ok((snapshot, covered, None))
                } else {
                    Err(Failure::Ambiguous)
                };
                let (now_ms, now_mono_ms) = (self.now_ms, self.now_mono_ms);
                self.alarm_finished(
                    alarm,
                    (gate.cell.clone(), gate.epoch),
                    now_ms,
                    now_mono_ms,
                    outcome,
                    effects,
                );
            }
        }
        // A follower is always an output: an alarm opens a barrier, it never
        // trails one.
        for held in gate.followers {
            self.release_held(held, result, effects);
        }
        if !proven {
            let (id, epoch) = (gate.cell.clone(), gate.epoch);
            self.reset_cell(&id, epoch, effects);
        }
    }
}
