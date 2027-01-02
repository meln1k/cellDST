//! The books the contract keeps of one core: its requests, outputs,
//! runtimes, evictions and operation ids, each with the properties that
//! read it.

use std::collections::{BTreeMap, BTreeSet};

use celld_logic::{Effect, Epoch, OpId, RequestId};

use super::super::{Hits, Watched};

/// The requests a shell sent its core.
#[derive(Default)]
pub(super) struct Requests {
    /// The cell of every request sent: none for a Worker request.
    pub(super) cells: BTreeMap<RequestId, Option<String>>,
    /// The requests neither routed nor cancelled yet, and those routed.
    pub(super) open: BTreeSet<RequestId>,
    pub(super) answered: BTreeSet<RequestId>,
    /// The handoff offers the shell has yet to cancel. It cancels every
    /// offer once the offer is decided, routed or not (`accept_handoff`),
    /// and the cancellation drops what the core still remembers of it.
    pub(super) offers: BTreeSet<RequestId>,
}

impl Requests {
    pub(super) fn sent(&mut self, request: RequestId, cell: Option<&String>) {
        self.cells.insert(request, cell.cloned());
        self.open.insert(request);
    }

    pub(super) fn cancelled(&mut self, request: RequestId) {
        self.open.remove(&request);
        self.offers.remove(&request);
    }

    /// **A request is routed once**, and only a request the shell sent:
    /// the shell hands the route to exactly one caller. Returns the
    /// request's cell.
    pub(super) fn routed(
        &mut self,
        who: &str,
        request: RequestId,
        hits: &mut Hits<'_>,
    ) -> Option<&str> {
        self.open.remove(&request);
        let Some(cell) = self.cells.get(&request) else {
            hits.hit(Watched::AnswerUnasked, format!("{who} {request}"), || {
                format!("{who} routed request {request}, which no shell sent it")
            });
            return None;
        };
        if !self.answered.insert(request) {
            hits.hit(Watched::AnsweredTwice, format!("{who} {request}"), || {
                format!("{who} routed request {request} a second time")
            });
        }
        cell.as_deref()
    }
}

/// The outputs a shell holds for its core, and the runtime each request
/// ran on.
#[derive(Default)]
pub(super) struct Outputs {
    /// The outputs held: (request, channel).
    pub(super) held: BTreeSet<(RequestId, &'static str)>,
    /// Each locally routed request's cell, and how often that cell's
    /// runtime had stopped here when the request was routed.
    pub(super) runs: BTreeMap<RequestId, (String, u64)>,
    pub(super) stops: BTreeMap<String, u64>,
}

impl Outputs {
    /// The core routed `request` to `cell`'s runtime here.
    pub(super) fn ran(&mut self, request: RequestId, cell: &str) {
        let stops = self.stops.get(cell).copied().unwrap_or(0);
        self.runs.insert(request, (cell.to_string(), stops));
    }

    pub(super) fn stopped(&mut self, cell: &str) {
        *self.stops.entry(cell.to_string()).or_default() += 1;
    }

    /// **A release answers a held output**, once (`Effect::Release`).
    pub(super) fn released(
        &mut self,
        who: &str,
        request: RequestId,
        channel: &'static str,
        hits: &mut Hits<'_>,
    ) {
        if !self.held.remove(&(request, channel)) {
            hits.hit(Watched::ReleaseUnheld, format!("{who} {request}"), || {
                format!("{who} released request {request}'s {channel} output, which no shell held")
            });
        }
    }

    /// **Nothing is acknowledged past its runtime.** A stop of any kind
    /// fails or cancels what the runtime had in flight, so an output is
    /// released as proven only while the runtime that produced it still
    /// runs here.
    pub(super) fn acknowledged(
        &self,
        who: &str,
        request: RequestId,
        channel: &str,
        hits: &mut Hits<'_>,
    ) {
        let stopped = (self.runs.get(&request))
            .map(|(cell, stops)| (cell, self.stops.get(cell).copied().unwrap_or(0) - stops));
        let fault = match stopped {
            Some((_, 0)) => return,
            Some((cell, stops)) => {
                format!(" after {cell}'s runtime had stopped {stops} time(s) under it")
            }
            None => ", though it never routed the request locally".to_string(),
        };
        hits.hit(Watched::AckAfterStop, format!("{who} {request}"), || {
            format!("{who} released request {request}'s {channel} output as proven{fault}")
        });
    }
}

/// The runtime each cell has on a process, and the alarm handler it runs.
#[derive(Default)]
pub(super) struct Runtimes {
    /// The start of the runtime each cell has here.
    pub(super) running: BTreeMap<String, OpId>,
    /// The starts the shell has yet to report, with their cells.
    pub(super) starting: BTreeMap<OpId, String>,
    /// The alarm handler each cell runs here: fired, and neither finished
    /// nor cancelled, with its runtime still up.
    pub(super) firing: BTreeMap<String, OpId>,
}

impl Runtimes {
    /// **One runtime per cell.** The core starts a cell's runtime only
    /// once the last one it started here has stopped or failed to start
    /// (`runtime_start_timed_out`).
    pub(super) fn start(
        &mut self,
        who: &str,
        op: OpId,
        cell: &str,
        epoch: Epoch,
        hits: &mut Hits<'_>,
    ) {
        self.starting.insert(op, cell.to_string());
        if let Some(first) = self.running.insert(cell.to_string(), op) {
            hits.hit(Watched::RuntimeDuplicated, format!("{who} {cell}"), || {
                format!(
                    "{who} started {cell} at epoch {epoch} (operation {op}) over the runtime \
                     operation {first} started"
                )
            });
        }
    }

    /// The shell reported start `op`. One that failed left no runtime.
    pub(super) fn started(&mut self, op: OpId, ok: bool) {
        if let Some(cell) = self.starting.remove(&op) {
            if !ok && self.running.get(&cell) == Some(&op) {
                self.running.remove(&cell);
            }
        }
    }

    pub(super) fn stopped(&mut self, cell: &str) {
        self.running.remove(cell);
        self.firing.remove(cell);
    }

    /// **One alarm handler per cell.** The core fires a cell's alarm only
    /// once the handler it last fired there has finished, was cancelled,
    /// or went with its runtime (`AlarmState::Firing`).
    pub(super) fn fired(&mut self, who: &str, op: OpId, cell: &str, hits: &mut Hits<'_>) {
        if let Some(first) = self.firing.insert(cell.to_string(), op) {
            hits.hit(Watched::AlarmOverlap, format!("{who} {cell}"), || {
                format!(
                    "{who} fired {cell}'s alarm (operation {op}) while the handler operation \
                     {first} fired still ran"
                )
            });
        }
    }

    /// The handler `op` fired on `cell` finished or was cancelled.
    pub(super) fn handler_ended(&mut self, cell: &str, op: OpId) {
        if self.firing.get(cell) == Some(&op) {
            self.firing.remove(cell);
        }
    }
}

/// The evictions a core runs: the proofs it asked for, and the operators
/// it owes an answer.
#[derive(Default)]
pub(super) struct Evictions {
    /// The cell epoch each eviction proof was asked for.
    pub(super) proofs: BTreeMap<OpId, (String, Epoch)>,
    /// The operator evictions the core admitted and has not finished.
    pub(super) admitted: BTreeSet<RequestId>,
}

impl Evictions {
    /// **An eviction stops only a proven cell.** The stop of a voluntary
    /// eviction comes from the step that took its successful durability
    /// proof, of this cell epoch (`Effect::EnsureDurable`): nothing can
    /// commit between. `proved` is the eviction proof that step reported.
    pub(super) fn stopped(
        &self,
        who: &str,
        proved: Option<OpId>,
        cell: &str,
        epoch: Epoch,
        hits: &mut Hits<'_>,
    ) {
        let proven = (proved.and_then(|op| self.proofs.get(&op)))
            .is_some_and(|(proved, at)| proved == cell && *at == epoch);
        if !proven {
            hits.hit(
                Watched::EvictedUnproven,
                format!("{who} {cell} {epoch}"),
                || {
                    format!(
                        "{who} stopped {cell} epoch {epoch} for an eviction outside the step that \
                     proved it durable"
                    )
                },
            );
        }
    }

    /// **An eviction's caller hears once**, and only one the core admitted
    /// as pending (`eviction_notifications`).
    pub(super) fn finished(&mut self, who: &str, request: RequestId, hits: &mut Hits<'_>) {
        if !self.admitted.remove(&request) {
            hits.hit(
                Watched::EvictionUnadmitted,
                format!("{who} {request}"),
                || {
                    format!(
                        "{who} finished eviction request {request}, which it had not admitted as \
                     pending"
                    )
                },
            );
        }
    }
}

/// The operation ids a core has issued.
///
/// **Every effect is versioned.** An operation id names one effect: a
/// completion finds its operation by it, and a stale one finds nothing
/// (`Effect`). So no effect carries an id a second time, and the two
/// effects that name an operation name one already issued, except an
/// ownership read that opens its own gate.
#[derive(Default)]
pub(super) struct Ops {
    pub(super) ids: BTreeSet<OpId>,
    /// Those of the output gate's barriers (`Effect::AwaitDurable`, or an
    /// `Effect::VerifyOwnership` that opens one).
    pub(super) gates: BTreeSet<OpId>,
}

impl Ops {
    pub(super) fn issued(&mut self, who: &str, op: OpId, effect: &Effect, hits: &mut Hits<'_>) {
        if !self.ids.insert(op) {
            hits.hit(Watched::StaleOp, format!("{who} {op}"), || {
                format!("{who} issued operation {op} a second time: {effect:?}")
            });
        }
    }

    /// An ownership read either follows a gate's durability proof, under
    /// the gate's id, or opens an ownership-only gate under a new one.
    pub(super) fn verified(&mut self, who: &str, op: OpId, hits: &mut Hits<'_>) {
        if self.gates.contains(&op) {
            return;
        }
        if self.ids.insert(op) {
            self.gates.insert(op);
            return;
        }
        hits.hit(Watched::StaleOp, format!("{who} {op}"), || {
            format!("{who} verifies ownership under operation {op}, which is no gate")
        });
    }

    pub(super) fn abandoned(&self, who: &str, op: OpId, hits: &mut Hits<'_>) {
        if !self.ids.contains(&op) {
            hits.hit(Watched::StaleOp, format!("{who} {op}"), || {
                format!("{who} abandons stop {op}, which it never issued")
            });
        }
    }
}
