//! The output gate, from the shell's side. Whatever leaves a cell can reveal
//! what its handler saw, so it waits at the gate until every write it could
//! reveal is durable: a response (`OutputAt` on `Channel::Response`), and a
//! handler's call to a third party (a `fetch()`), which the shell first
//! routes as a gate request (`GateRequestAt`) and then holds as an output
//! on `Channel::Fetch`.
//!
//! When the gate lets one go, the oracle judges what it revealed.

use celld_logic::{Channel, Epoch, Event, OwnershipBasis, RequestError, RequestId, Route};

use super::{Pending, Time, Work, World};
use crate::checks::Reveal;
use crate::{Mutation, WriteId};

/// What a handler's output asks the gate for, sampled as it leaves.
pub(super) struct Egress {
    /// For a handler that wrote: everything committed when it answered,
    /// its own write and any other handler's before it.
    pub(super) position: Option<u64>,
    /// For a read: what it saw above the epoch's opening content, so the
    /// gate holds it behind writes that are not proven yet.
    pub(super) observed: Option<u64>,
    /// The cell's database at that moment: everything the output reveals.
    pub(super) seen: Vec<WriteId>,
}

/// A handler's call to a third party, held at the gate: what it can
/// reveal, sampled when the handler raised it.
pub(super) struct Gate {
    pub(super) reveal: Reveal,
    position: Option<u64>,
    observed: Option<u64>,
    /// When the handler made the call.
    pub(super) opened: Time,
    pub(super) output: GateOutput,
}

/// What a gate request holds.
#[derive(Clone, Copy)]
pub(super) enum GateOutput {
    /// A handler's call to a third party, on `Channel::Fetch`. An alarm
    /// handler's names the write that set the alarm it `consumed`, which
    /// names the installation across epochs.
    Call { consumed: Option<WriteId> },
    /// One of a streaming handler's outputs after its answer, by the
    /// handler's request: a chunk on `Channel::Response`, or its
    /// `storage.sync()` on `Channel::Sync`.
    Stream {
        handler: RequestId,
        channel: Channel,
    },
}

impl Gate {
    /// An output sampled as `egress` at `opened`.
    pub(super) fn new(reveal: Reveal, egress: &Egress, opened: Time, output: GateOutput) -> Self {
        Self {
            reveal,
            position: egress.position,
            observed: egress.observed,
            opened,
            output,
        }
    }

    /// The `OutputAt` that holds it on its gate request.
    pub(super) fn output(&self, request: RequestId) -> Event {
        let channel = match self.output {
            GateOutput::Call { .. } => Channel::Fetch,
            GateOutput::Stream { channel, .. } => channel,
        };
        Event::OutputAt {
            request,
            channel,
            position: self.position,
            observed: self.observed,
            epoch: Some(self.reveal.epoch),
            now_mono_ms: 0,
        }
    }
}

impl World {
    /// Sample an output leaving `cell` at `epoch`, as production does at
    /// egress. `None` when the runtime was stopped and the database closed.
    pub(super) fn egress(
        &self,
        node: usize,
        cell: &str,
        epoch: Epoch,
        wrote: bool,
    ) -> Option<Egress> {
        let (opened, saw) = self.positions(node, cell, epoch)?;
        let (position, observed) = match wrote {
            true => (Some(saw), None),
            false => (None, (saw > opened).then_some(saw)),
        };
        let observed = observed.filter(|_| self.config.mutation != Some(Mutation::ReadsBypassGate));
        let seen = self.seen(node, cell, epoch)?.to_vec();
        Some(Egress {
            position,
            observed,
            seen,
        })
    }

    /// The handler calls out to a third party: route a gate request for
    /// the cell, and hold the call until the core releases it.
    pub(super) fn handler_effect(&mut self, node: usize, request: RequestId) {
        let Some(req) = self.machines[node].proc().client(request) else {
            return;
        };
        let (cell, epoch) = (req.cell.clone(), req.epoch.unwrap());
        let (committed, sent_at) = (req.committed, req.sent_at);
        self.raise_call(node, cell, epoch, committed, sent_at, None);
    }

    /// A handler of `cell` at `epoch` calls out to a third party, after
    /// committing `committed`, if anything. An alarm handler's call names
    /// the write that set the alarm it `consumed`.
    pub(super) fn raise_call(
        &mut self,
        node: usize,
        cell: String,
        epoch: Epoch,
        committed: Option<(WriteId, u64)>,
        sent_at: Time,
        consumed: Option<WriteId>,
    ) {
        let Some(egress) = self.egress(node, &cell, epoch, committed.is_some()) else {
            return;
        };
        let reveal = Reveal {
            cell: cell.clone(),
            epoch,
            committed,
            seen: egress.seen.clone(),
            sent_at,
            leased: false,
        };
        let held = Gate::new(reveal, &egress, self.t, GateOutput::Call { consumed });
        let gate = self.pend(node, Pending::Gate(held));
        let event = Event::GateRequestAt {
            request: gate,
            cell,
            now_mono_ms: 0,
        };
        self.drive(node, event);
    }

    /// The core routed a gate request. Routed here, the held call becomes
    /// an output; routed anywhere else, the cell left mid-call and the call
    /// fails closed.
    pub(super) fn gate_routed(
        &mut self,
        node: usize,
        request: RequestId,
        result: &Result<Route, RequestError>,
    ) {
        let p = self.machines[node].proc_mut();
        let gate = p.gate(request).expect("a gate request");
        let delay = self.net_rng.range(0, 2);
        let output = gate.output;
        match result {
            Ok(Route::Local) => {
                let event = gate.output(request);
                self.deliver(node, delay, event);
                self.gate_held_for_stream(node, output, delay);
            }
            Ok(Route::Remote { .. }) => {
                p.pending.remove(&request);
                self.deliver(node, delay, Event::ActivityFinished { request });
                self.gate_settled_for_stream(node, output, request, false);
            }
            Err(_) => {
                p.pending.remove(&request);
                self.gate_settled_for_stream(node, output, request, false);
            }
        }
    }

    /// The gate let a handler's call leave, or refused it. One that left
    /// revealed what its handler had seen, so the oracle judges it as it
    /// judges a response. Either way the gate's pin on the cell ends.
    pub(super) fn gate_released(
        &mut self,
        node: usize,
        request: RequestId,
        result: Result<OwnershipBasis, RequestError>,
    ) {
        let Some(mut gate) = self.machines[node].proc_mut().take_gate(request) else {
            return;
        };
        gate.reveal.leased = result == Ok(OwnershipBasis::Lease);
        let consumed = match gate.output {
            GateOutput::Call { consumed } => {
                self.stats.effects += u64::from(result.is_ok());
                consumed
            }
            GateOutput::Stream { .. } => None,
        };
        if result.is_ok() {
            let who = self.who(node);
            self.checker
                .response_released(self.t, &self.store, &who, &gate.reveal);
            if let (Some(set_by), Some((write, _))) = (consumed, gate.reveal.committed) {
                let cell = &gate.reveal.cell;
                (self.checker).alarm_call_released(self.t, &who, cell, set_by, write);
            }
        }
        let delay = self.net_rng.range(0, 2);
        let cell = gate.reveal.cell;
        self.work(node, delay, Work::ActivityDone { request, cell });
        self.gate_settled_for_stream(node, gate.output, request, result.is_ok());
    }
}
