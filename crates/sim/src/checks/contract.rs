//! The contract a core keeps with any shell.
//!
//! The properties here judge one process's core alone, at every step it
//! takes: the event its shell sent it, the effects it returned, and the
//! bookkeeping the step left (`celld_logic::Ledger`, whose own properties
//! are in `ledger.rs`). Of the fleet they read only the claims the bucket
//! applied and which process restored each cell epoch. Every one is
//! watched.
//!
//! No `Mutation` plants a bug in a core, so the tests below feed each
//! property the broken step it is for.

use std::collections::{BTreeMap, BTreeSet};

use celld_logic::{
    CasGuard, Effect, Epoch, Event, EvictionAdmission, Ledger, OpId, Phase, RequestError,
    RequestId, Route, StopCause,
};

mod books;

use super::{ledger, Checker, Hits, Installed, Watched};
use books::{Evictions, Ops, Outputs, Requests, Runtimes};

impl Checker {
    /// The core of process `who` is about to take `event`. What the event
    /// itself proves, `core_answered` needs for the same step.
    /// `indexed` tells whether the core indexes an operation as an
    /// in-flight cell operation before the step (`State::cell_op_indexed`).
    pub fn core_asked(
        &mut self,
        who: &str,
        event: &Event,
        indexed: impl Fn(OpId) -> bool,
    ) -> Asked {
        // Not `entry`, which would allocate a key at every event.
        if !self.cores.contains_key(who) {
            self.cores.insert(who.to_string(), Core::default());
        }
        let mut asked = self.cores.get_mut(who).expect("inserted").asked(event);
        if let Event::OwnerReleased { op, .. }
        | Event::OwnerCasCompleted { op, .. }
        | Event::OwnerRepaired { op, .. } = event
        {
            asked.completed = indexed(*op).then_some(*op);
        }
        asked
    }

    /// The core of process `who` took the event `core_asked` was told of,
    /// which reported `asked`: it returned `effects`, and now keeps
    /// `ledger`.
    pub fn core_answered(
        &mut self,
        t: u64,
        who: &str,
        asked: Asked,
        effects: &[Effect],
        ledger: &Ledger<'_>,
    ) {
        let core = self.cores.get_mut(who).expect("asked");
        let mut fleet = Fleet {
            claims: &self.claims,
            installed: &self.installed,
            restorers: &mut self.restorers,
        };
        let mut hits = self.reports.at(t);
        for effect in effects {
            core.answered(who, &mut fleet, ledger, asked, effect, &mut hits);
        }
        if effects.iter().any(|e| matches!(e, Effect::Halt { .. })) {
            core.halted(who, &mut hits);
        }
        if let Some(op) = asked.completed.filter(|_| !ledger.fenced) {
            reply_consumed(who, ledger, op, &mut hits);
        }
        ledger::judge(who, ledger, &core.requests.offers, &mut hits);
    }
}

impl Checker {
    /// Watched, once the fleet is quiet: the bookkeeping of `who`'s core
    /// holds only live work (`ledger::live_work`).
    pub fn core_quiet(&mut self, t: u64, who: &str, ledger: &Ledger<'_>) {
        let Some(core) = self.cores.get(who) else {
            return;
        };
        let mut hits = self.reports.at(t);
        ledger::live_work(who, ledger, &core.runtime_ops, &mut hits);
    }
}

/// What the event a core takes proves, for the effects of the same step.
#[derive(Clone, Copy, Default)]
pub struct Asked {
    /// It is a durability proof, or an ownership read, of the output gate.
    proving: bool,
    /// It reports this eviction proof successful.
    proved: Option<OpId>,
    /// It completes this release, claim or repair, which the core indexed
    /// as an in-flight cell operation before the step.
    completed: Option<OpId>,
}

/// One process's core as its shell has seen it: what it was asked and what
/// it answered, kept with the properties that read it.
#[derive(Default)]
pub(super) struct Core {
    requests: Requests,
    outputs: Outputs,
    runtimes: Runtimes,
    evictions: Evictions,
    ops: Ops,
    /// The newest epoch through which the core discarded each cell's live
    /// databases (`Effect::DiscardLocal`).
    discarded: BTreeMap<String, Epoch>,
    /// The starts and publishes the shell has yet to report.
    runtime_ops: BTreeSet<OpId>,
}

impl Core {
    /// Record what `event` asks of the core, and what it reports.
    fn asked(&mut self, event: &Event) -> Asked {
        let mut asked = Asked::default();
        match event {
            Event::Request { request, cell }
            | Event::RequestAt { request, cell, .. }
            | Event::CapacityRequestAt { request, cell, .. }
            | Event::WebSocketRequestAt { request, cell, .. }
            | Event::GateRequestAt { request, cell, .. } => {
                self.requests.sent(*request, Some(cell));
            }
            Event::HandoffRequestAt { request, cell, .. } => {
                self.requests.sent(*request, Some(cell));
                self.requests.offers.insert(*request);
            }
            Event::WorkerRequest { request } => self.requests.sent(*request, None),
            Event::Cancel { request } => self.requests.cancelled(*request),
            Event::Output {
                request, channel, ..
            }
            | Event::OutputAt {
                request, channel, ..
            } => {
                self.outputs.held.insert((*request, channel.as_str()));
            }
            Event::DurableReached { .. } | Event::OwnershipVerified { .. } => {
                asked.proving = true;
            }
            Event::DurabilityChecked { op, result } => {
                asked.proved = result.is_ok().then_some(*op);
            }
            Event::RuntimeStarted { op, result, .. } => {
                self.runtimes.started(*op, result.is_ok());
                self.runtime_ops.remove(op);
            }
            Event::Published { op, .. } => {
                self.runtime_ops.remove(op);
            }
            Event::AlarmFinished { op, cell, .. } => self.runtimes.handler_ended(cell, *op),
            // Nothing these ask or report is part of the contract. Listed
            // by name, so a new event is classified here before it compiles.
            Event::StartNodeLease { .. }
            | Event::SelfNodeLeaseRead { .. }
            | Event::NodeLeaseCasCompleted { .. }
            | Event::LocalCellsRead { .. }
            | Event::TimerFired { .. }
            | Event::BeginPreserve
            | Event::ActivityFinished { .. }
            | Event::WebSocketOpened { .. }
            | Event::WebSocketClosed { .. }
            | Event::AlarmObserved { .. }
            | Event::WakeHint { .. }
            | Event::WakeHintAt { .. }
            | Event::OwnerRead { .. }
            | Event::OwnerLost { .. }
            | Event::OwnerRepaired { .. }
            | Event::NodeLogRecovered { .. }
            | Event::NudgeNodeLease { .. }
            | Event::NodeLeaseRead { .. }
            | Event::CapacityPeersRead { .. }
            | Event::OwnerCasCompleted { .. }
            | Event::OwnerReleased { .. }
            | Event::SuccessorAdopted { .. }
            | Event::RestoreCompleted { .. }
            | Event::GenerationChanged { .. }
            | Event::RuntimeStopped { .. }
            | Event::RuntimeStopFailed { .. }
            | Event::RuntimeStopCancelled { .. }
            | Event::Evict { .. }
            | Event::EvictRequested { .. }
            | Event::LoadSampled { .. }
            | Event::HeapsCondemned { .. }
            | Event::InvalidateRemote { .. }
            | Event::StorageFailed { .. }
            | Event::NodeFenced
            | Event::ReleaseAll { .. }
            | Event::Rebalance { .. } => {}
        }
        asked
    }

    /// Judge one effect against what the core was asked before it, and
    /// against the ledger its step left.
    fn answered(
        &mut self,
        who: &str,
        fleet: &mut Fleet<'_>,
        ledger: &Ledger<'_>,
        asked: Asked,
        effect: &Effect,
        hits: &mut Hits<'_>,
    ) {
        if let Some(op) = issued_op(effect) {
            self.ops.issued(who, op, effect, hits);
        }
        match effect {
            Effect::Complete { request, result } => {
                let cell = self.requests.routed(who, *request, hits);
                match (result, cell) {
                    (Ok(Route::Local), Some(cell)) => {
                        let what = || format!("a local route for {cell}");
                        granted(who, ledger, Watched::LocalRouteUnauthoritative, what, hits);
                        self.outputs.ran(*request, cell);
                    }
                    (Ok(Route::Remote { node, epoch, .. }), Some(cell)) => {
                        fleet.routed(who, *request, cell, node, *epoch, hits);
                    }
                    // **A refused route names no failed proof**: an unrouted
                    // request has run nothing, so nothing of it awaits a
                    // durability proof. A reset that fails the requests
                    // queued behind its stop this way refuses work the
                    // restored cell could serve (#179).
                    (Err(RequestError::DurabilityUnproven), _) => {
                        hits.hit(Watched::RouteUnproven, format!("{who} {request}"), || {
                            format!("{who} refused request {request}'s route as unproven")
                        });
                    }
                    (Ok(Route::Local | Route::Remote { .. }), None) | (Err(_), _) => {}
                }
            }
            Effect::CompleteWorker { request, route } => {
                self.requests.routed(who, *request, hits);
                if let Some(route) = route {
                    let what = || format!("a Worker route on {}", route.cell);
                    granted(who, ledger, Watched::WorkerRouteUnauthoritative, what, hits);
                    self.outputs.ran(*request, &route.cell);
                }
            }
            Effect::Release {
                request,
                channel,
                result,
            } => {
                let channel = channel.as_str();
                self.outputs.released(who, *request, channel, hits);
                if result.is_ok() {
                    // A proof carries its own authority: the fleet
                    // arbitrated it, or an ownership read confirmed the
                    // record after the bucket held the write, so a
                    // successor restores what the output reveals.
                    if !asked.proving {
                        let what = || format!("request {request}'s {channel} output");
                        granted(who, ledger, Watched::OutputUnauthoritative, what, hits);
                    }
                    self.outputs.acknowledged(who, *request, channel, hits);
                }
            }
            Effect::StartRuntime { op, cell, epoch } => {
                self.runtimes.start(who, *op, cell, *epoch, hits);
                self.runtime_ops.insert(*op);
            }
            Effect::Publish { op, .. } => {
                self.runtime_ops.insert(*op);
            }
            Effect::StopRuntime {
                cell, epoch, cause, ..
            } => {
                self.outputs.stopped(cell);
                self.runtimes.stopped(cell);
                if matches!(cause, StopCause::Evict { .. }) {
                    self.evictions
                        .stopped(who, asked.proved, cell, *epoch, hits);
                }
            }
            Effect::FireAlarm { op, cell, .. } => {
                let what = || format!("{cell}'s alarm");
                granted(who, ledger, Watched::AlarmUnauthoritative, what, hits);
                self.runtimes.fired(who, *op, cell, hits);
            }
            Effect::CancelCellActivity { cell, alarm, .. } => {
                if let Some(op) = alarm {
                    self.runtimes.handler_ended(cell, *op);
                }
            }
            Effect::Restore { cell, spec, .. } => {
                // A resume reuses the database at the epoch below its claim:
                // one the core discarded is gone, or goes while it opens.
                let below = spec.epoch.checked_sub(1);
                if spec.resume_local && below.is_some_and(|e| self.discarded.get(cell) >= Some(&e))
                {
                    hits.hit(Watched::ResumeDiscarded, format!("{who} {cell}"), || {
                        format!(
                            "{who} resumes {cell} at epoch {} over the database it discarded",
                            spec.epoch
                        )
                    });
                }
                fleet.restored(who, cell, spec.epoch, hits)
            }
            Effect::DiscardLocal { cell, epoch } => {
                let through = self.discarded.entry(cell.clone()).or_default();
                *through = (*through).max(*epoch);
            }
            Effect::EnsureDurable {
                op, cell, epoch, ..
            } => {
                self.evictions.proofs.insert(*op, (cell.clone(), *epoch));
            }
            Effect::EvictionAdmission { request, result } => {
                if matches!(result, Ok(EvictionAdmission::Pending)) {
                    self.evictions.admitted.insert(*request);
                }
            }
            Effect::EvictionFinished { request, .. } => {
                self.evictions.finished(who, *request, hits);
            }
            Effect::AwaitDurable { op, .. } => {
                self.ops.gates.insert(*op);
            }
            Effect::VerifyOwnership { op, .. } => self.ops.verified(who, *op, hits),
            Effect::AbandonEvictionStop { op, .. } => self.ops.abandoned(who, *op, hits),
            Effect::ReconcileWakeEntry { cell, .. } => reconciled(who, ledger, cell, hits),
            Effect::ReleaseOwner { cell, epoch, .. } => {
                released_during_repair(who, ledger, cell, *epoch, hits);
            }
            Effect::CasOwner {
                cell,
                guard,
                takeover,
                ..
            } => {
                // A claim of its own record is no new ownership.
                if *takeover || *guard == CasGuard::Absent {
                    claimed(who, ledger, cell, hits);
                }
            }
            // A halt is judged once every effect of its step is taken
            // (`Core::halted`). The rest promise a shell nothing that is
            // judged here. Listed by name, so a new effect is classified
            // here before it compiles.
            Effect::Halt { .. }
            | Effect::ScheduleTimer { .. }
            | Effect::ReadSelfNodeLease { .. }
            | Effect::CasNodeLease { .. }
            | Effect::ReadLocalCells
            | Effect::ReadOwner { .. }
            | Effect::RepairOwner { .. }
            | Effect::ReadNodeLease { .. }
            | Effect::RecoverNodeLog { .. }
            | Effect::ReadCapacityPeers { .. }
            | Effect::AdoptReleased { .. }
            | Effect::CloseWebSocket { .. } => {}
        }
    }

    /// **A fence is atomic.** The step that halts the node has failed
    /// every request it had not routed and every output it held: a late
    /// proof must find nothing left to acknowledge (`fence`).
    fn halted(&self, who: &str, hits: &mut Hits<'_>) {
        if let Some(request) = self.requests.open.first() {
            hits.hit(Watched::FenceIncomplete, who.to_string(), || {
                format!("{who} halted with request {request} unanswered")
            });
        }
        if let Some((request, channel)) = self.outputs.held.first() {
            hits.hit(Watched::FenceIncomplete, who.to_string(), || {
                format!("{who} halted holding request {request}'s {channel} output")
            });
        }
    }
}

/// The operation id an effect issues, if it issues one.
fn issued_op(effect: &Effect) -> Option<OpId> {
    match effect {
        Effect::ReadSelfNodeLease { op }
        | Effect::CasNodeLease { op, .. }
        | Effect::ReadOwner { op, .. }
        | Effect::RepairOwner { op, .. }
        | Effect::ReadNodeLease { op, .. }
        | Effect::RecoverNodeLog { op, .. }
        | Effect::ReadCapacityPeers { op, .. }
        | Effect::CasOwner { op, .. }
        | Effect::ReleaseOwner { op, .. }
        | Effect::AdoptReleased { op, .. }
        | Effect::Restore { op, .. }
        | Effect::StartRuntime { op, .. }
        | Effect::Publish { op, .. }
        | Effect::EnsureDurable { op, .. }
        | Effect::AwaitDurable { op, .. }
        | Effect::StopRuntime { op, .. }
        | Effect::FireAlarm { op, .. } => Some(*op),
        // These name an operation already issued, though an ownership read
        // may also open a gate (`Ops::verified`).
        Effect::VerifyOwnership { .. } | Effect::AbandonEvictionStop { .. } => None,
        // These carry none.
        Effect::EvictionAdmission { .. }
        | Effect::EvictionFinished { .. }
        | Effect::ScheduleTimer { .. }
        | Effect::ReadLocalCells
        | Effect::DiscardLocal { .. }
        | Effect::ReconcileWakeEntry { .. }
        | Effect::CancelCellActivity { .. }
        | Effect::Complete { .. }
        | Effect::Release { .. }
        | Effect::CompleteWorker { .. }
        | Effect::CloseWebSocket { .. }
        | Effect::Halt { .. } => None,
    }
}

/// **Every grant asks for authority.** Authority is the lease's validity
/// when asked, not a timer that has yet to fire: whatever the core lets
/// run or leave on this node's lease, it grants only while
/// `State::node_authoritative` holds. Each kind of grant is a path of its
/// own through the core, and has a kind of its own.
fn granted(
    who: &str,
    ledger: &Ledger<'_>,
    kind: Watched,
    what: impl FnOnce() -> String,
    hits: &mut Hits<'_>,
) {
    if !ledger.authoritative {
        hits.hit(kind, who.to_string(), || {
            format!("{who} granted {} while it held no live node lease", what())
        });
    }
}

/// **A draining core claims nothing new.** Every path to a claim refuses
/// another node's cell or an unowned one once the drain has begun
/// (`refuse_new_ownership_during_drain`).
fn claimed(who: &str, ledger: &Ledger<'_>, cell: &str, hits: &mut Hits<'_>) {
    if ledger.draining {
        hits.hit(Watched::ClaimWhileDraining, format!("{who} {cell}"), || {
            format!("{who} claimed {cell} from another owner or none while draining")
        });
    }
}

/// **Only a cell with a runtime here settles its wake entry.** A report
/// for a cell that has left describes nothing, and applying it would
/// delete the entry its successor needs (`alarm_observed`).
fn reconciled(who: &str, ledger: &Ledger<'_>, cell: &str, hits: &mut Hits<'_>) {
    let phase = ledger::phase(ledger, cell);
    let held = matches!(
        phase,
        Some(
            Phase::Starting { .. }
                | Phase::Publishing { .. }
                | Phase::Resident { .. }
                | Phase::EnsuringDurability { .. }
                | Phase::Cleaning { .. }
        )
    );
    if !held {
        hits.hit(
            Watched::WakeReconciledUnowned,
            format!("{who} {cell}"),
            || format!("{who} reconciled {cell}'s wake entry while holding it in {phase:?}"),
        );
    }
}

/// **A cell op's reply is consumed.** The step that delivers the
/// completion of a release, a claim or a repair the core indexed as in
/// flight consumes the index entry with it. One still indexed after its own
/// completion had its slot overwritten while it was in flight
/// (`take_cell_op`), and stays indexed for good. Meaningful unvalidated:
/// with validation on, `State::validate` stops the run at the overwrite.
fn reply_consumed(who: &str, ledger: &Ledger<'_>, op: OpId, hits: &mut Hits<'_>) {
    if let Some(cell) = ledger.cell_ops.get(&op) {
        hits.hit(Watched::CellOpReplyDropped, format!("{who} {op}"), || {
            format!("{who} took the completion of operation {op} on {cell} and left it indexed")
        });
    }
}

/// **No release before the owner's own repair lands.** While this node's
/// write of its own lost record back is in flight (`Cell::restoring`), no
/// release of the record starts: a release landing first finds no record
/// and misses, and the repair then names this node after it gave the cell
/// up (`may_release`). A release after the repair definitely failed clears
/// the repair in the same step, so the books after it show none.
fn released_during_repair(
    who: &str,
    ledger: &Ledger<'_>,
    cell: &str,
    epoch: Epoch,
    hits: &mut Hits<'_>,
) {
    let repair = ledger.cell(cell).and_then(|c| c.repair_op);
    if let Some(repair) = repair {
        hits.hit(
            Watched::ReleaseDuringOwnRepair,
            format!("{who} {cell}"),
            || {
                format!(
                "{who} releases {cell} epoch {epoch} while its own repair (operation {repair}) \
                 of the lost record is in flight"
            )
            },
        );
    }
}

/// What a step is judged against of the fleet.
struct Fleet<'a> {
    /// Every ownership claim the bucket applied: (cell, epoch, node).
    claims: &'a BTreeSet<(String, Epoch, String)>,
    /// What installed each cell epoch (`Checker::installed`).
    installed: &'a BTreeMap<(String, Epoch), Installed>,
    /// The process that first restored each cell epoch.
    restorers: &'a mut BTreeMap<(String, Epoch), String>,
}

impl Fleet<'_> {
    /// **A route names an owner.** A remote route at an epoch names the
    /// node whose claim installed it: the record's owner, or the peer that
    /// adopted the cell, or the node a repaired record names. Epoch zero is
    /// a placement attempt, not an owner.
    fn routed(
        &self,
        who: &str,
        request: RequestId,
        cell: &str,
        node: &str,
        epoch: Epoch,
        hits: &mut Hits<'_>,
    ) {
        let repaired = || {
            (self.installed.get(&(cell.to_string(), epoch)))
                .is_some_and(|installed| installed.repaired_for(node))
        };
        let claimed =
            || (self.claims).contains(&(cell.to_string(), epoch, node.to_string())) || repaired();
        if epoch > 0 && !claimed() {
            hits.hit(
                Watched::RouteUnclaimed,
                format!("{who} {cell} {epoch}"),
                || {
                    format!(
                        "{who} routed request {request} for {cell} to {node} at epoch {epoch}, \
                     which no claim of {node} installed"
                    )
                },
            );
        }
    }

    /// **An epoch is restored once.** Every activation claims a fresh
    /// epoch first, and a failed restore parks the cell until the next
    /// claim, so no cell epoch is restored a second time, by its process
    /// or any other.
    fn restored(&mut self, who: &str, cell: &str, epoch: Epoch, hits: &mut Hits<'_>) {
        let key = (cell.to_string(), epoch);
        match self.restorers.get(&key) {
            Some(first) => {
                hits.hit(
                    Watched::EpochRestoredTwice,
                    format!("{cell} {epoch}"),
                    || {
                        format!(
                            "{who} restores {cell} epoch {epoch}, which {first} already restored"
                        )
                    },
                );
            }
            None => {
                self.restorers.insert(key, who.to_string());
            }
        }
    }
}

#[cfg(test)]
mod tests;
