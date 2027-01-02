//! Streaming handlers (`chunk-before-durable`).

use celld_logic::{Channel, Epoch, Event, RequestId};

use super::super::clients::ClientWork;
use super::super::gates::{Gate, GateOutput};
use super::super::{Pending, Time, Work, World};
use crate::checks::Reveal;
use crate::Mutation;

/// A streaming handler whose answer has gone to the gate: after the answer
/// leaves, it writes and sends more outputs, each a gate request of its
/// own, as production's `op_stream_write` does (`js.rs`), or calls
/// `storage.sync()` once. Its activity lasts until its last output.
pub(in crate::world) struct Stream {
    cell: String,
    epoch: Epoch,
    sent_at: Time,
    /// The cell's committed position when the handler started: a chunk's
    /// ticket carries `position` once any writer moved it past this, and
    /// `observed` otherwise (`egress_gate_request`).
    start: u64,
    /// Outputs still to send.
    left: u32,
    /// A `storage.sync()` on `Channel::Sync`, from a handler that writes
    /// nothing more, instead of chunks.
    sync: bool,
    /// Outputs released on its response channel so far, the answer
    /// included, whether it wrote after the answer, and whether it was
    /// counted (`Stats::streams_written`).
    released: u32,
    wrote: bool,
    counted: bool,
    /// The gate request of the chunk the gate still holds.
    held: Option<RequestId>,
}

impl World {
    /// A handler of a client's request just started: it streams with
    /// `ExtraPlan::streams`.
    pub(in crate::world) fn draw_stream(&mut self, node: usize, request: RequestId) {
        let Some(streams) = self.config.extras.streams else {
            return;
        };
        if !self.extra_rngs.stream.chance(streams.probability) {
            return;
        }
        let r = &mut self.extra_rngs.stream;
        let sync = r.chance(0.2);
        let left = if sync { 1 } else { r.range(1, 3) as u32 };
        let p = self.machines[node].proc();
        let req = p.client(request).expect("a handler runs");
        let (cell, epoch, sent_at) = (req.cell.clone(), req.epoch.unwrap(), req.sent_at);
        let start = self.positions(node, &cell, epoch).map_or(0, |(_, now)| now);
        let stream = Stream {
            cell,
            epoch,
            sent_at,
            start,
            left,
            sync,
            released: 0,
            wrote: false,
            counted: false,
            held: None,
        };
        self.machines[node]
            .proc_mut()
            .streams
            .insert(request, stream);
    }

    /// The gate released a streaming handler's answer, or refused it.
    pub(in crate::world) fn stream_head_settled(
        &mut self,
        node: usize,
        request: RequestId,
        ok: bool,
    ) {
        let Some(stream) = self.machines[node].proc_mut().streams.get_mut(&request) else {
            return;
        };
        if !ok {
            return self.end_stream(node, request);
        }
        stream.released = 1;
        let delay = self.extra_rngs.stream.range(0, 10);
        let work = Work::Client(ClientWork::Stream { handler: request });
        self.work(node, delay, work);
    }

    /// The streaming handler writes, maybe, and sends its next output.
    pub(in crate::world) fn stream_step(&mut self, node: usize, handler: RequestId) {
        let Some(stream) = self.machines[node].proc().streams.get(&handler) else {
            return;
        };
        let (cell, epoch, sync) = (stream.cell.clone(), stream.epoch, stream.sync);
        let (start, sent_at) = (stream.start, stream.sent_at);
        // Its first chunk follows a write; later ones do in half.
        let first = stream.released <= 1 && !stream.wrote;
        let write = !sync && (first || self.extra_rngs.stream.chance(0.5));
        if write {
            if self.commit_write(node, &cell, epoch).is_none() {
                return self.end_stream(node, handler);
            }
            let stream = self.machines[node].proc_mut().streams.get_mut(&handler);
            stream.expect("streaming").wrote = true;
        }
        let Some((_, now)) = self.positions(node, &cell, epoch) else {
            return self.end_stream(node, handler);
        };
        // `sync()` always tickets the committed position.
        let wrote = sync || now > start;
        let Some(egress) = self.egress(node, &cell, epoch, wrote) else {
            return self.end_stream(node, handler);
        };
        let reveal = Reveal {
            cell: cell.clone(),
            epoch,
            committed: None,
            seen: egress.seen.clone(),
            sent_at,
            leased: false,
        };
        let mutation = self.config.mutation;
        if mutation == Some(Mutation::StreamOneTicket) && !sync {
            return self.send_unticketed(node, handler, reveal);
        }
        let channel = if sync {
            Channel::Sync
        } else {
            Channel::Response
        };
        let output = GateOutput::Stream { handler, channel };
        let gate = Gate::new(reveal, &egress, self.t, output);
        if mutation == Some(Mutation::TwoTicketsOneKey) {
            return self.ticket_on_held(node, handler, cell, gate);
        }
        let request = self.pend(node, Pending::Gate(gate));
        let stream = self.machines[node].proc_mut().streams.get_mut(&handler);
        stream.expect("streaming").held = Some(request);
        let event = Event::GateRequestAt {
            request,
            cell,
            now_mono_ms: 0,
        };
        self.drive(node, event);
    }

    /// The planted `StreamOneTicket`: a chunk after the head leaves at once,
    /// ticketless, and the next one follows it.
    fn send_unticketed(&mut self, node: usize, handler: RequestId, reveal: Reveal) {
        let (t, who) = (self.t, self.who(node));
        self.checker
            .chunk_unticketed(t, &who, &reveal.cell, handler);
        (self.checker).response_released(t, &self.store, &who, &reveal);
        self.stats.chunks += 1;
        let stream = self.machines[node].proc_mut().streams.get_mut(&handler);
        let stream = stream.expect("streaming");
        stream.left -= 1;
        if stream.left == 0 {
            return self.end_stream(node, handler);
        }
        self.stream_step(node, handler);
    }

    /// The planted `TwoTicketsOneKey`: an output counts as sent once it has
    /// its ticket, and the next takes its ticket on the previous output's
    /// gate request while the gate still holds it. The shell keeps the
    /// newer output under the key.
    fn ticket_on_held(&mut self, node: usize, handler: RequestId, cell: String, gate: Gate) {
        let p = self.machines[node].proc_mut();
        let held = (p.streams[&handler].held).filter(|held| p.gate(*held).is_some());
        if let Some(held) = held {
            let event = gate.output(held);
            p.pending.insert(held, Pending::Gate(gate));
            p.streams.get_mut(&handler).expect("streaming").left -= 1;
            self.drive(node, event);
            self.chunk_held(node, handler, 0);
            return;
        }
        let request = self.pend(node, Pending::Gate(gate));
        let stream = self.machines[node].proc_mut().streams.get_mut(&handler);
        let stream = stream.expect("streaming");
        stream.held = Some(request);
        stream.left -= 1;
        let event = Event::GateRequestAt {
            request,
            cell,
            now_mono_ms: 0,
        };
        self.drive(node, event);
    }

    /// A gate request's output reaches the gate `delay` from now.
    pub(in crate::world) fn gate_held_for_stream(
        &mut self,
        node: usize,
        output: GateOutput,
        delay: u64,
    ) {
        if let GateOutput::Stream { handler, .. } = output {
            self.chunk_held(node, handler, delay);
        }
    }

    /// A chunk's output reaches the gate `delay` from now. With the planted
    /// `TwoTicketsOneKey`, the next chunk does not wait for its release.
    fn chunk_held(&mut self, node: usize, handler: RequestId, delay: u64) {
        if self.config.mutation != Some(Mutation::TwoTicketsOneKey) {
            return;
        }
        let Some(p) = self.machines[node].proc.as_ref() else {
            return;
        };
        if p.streams
            .get(&handler)
            .is_some_and(|stream| stream.left > 0)
        {
            let next = delay + 1 + self.extra_rngs.stream.range(0, 3);
            let work = Work::Client(ClientWork::Stream { handler });
            self.work(node, next, work);
        }
    }

    /// The gate released a gate request's output (`ok`), refused it, or the
    /// request routed elsewhere, as when the cell left.
    pub(in crate::world) fn gate_settled_for_stream(
        &mut self,
        node: usize,
        output: GateOutput,
        request: RequestId,
        ok: bool,
    ) {
        if let GateOutput::Stream { handler, channel } = output {
            self.chunk_settled(node, handler, request, channel, ok);
        }
    }

    /// The gate released one of a streaming handler's outputs, or refused
    /// it. The next one is taken only now: one ticket on a channel at a
    /// time, as production's body pump awaits each chunk.
    fn chunk_settled(
        &mut self,
        node: usize,
        handler: RequestId,
        request: RequestId,
        channel: Channel,
        ok: bool,
    ) {
        let Some(stream) = self.machines[node].proc_mut().streams.get_mut(&handler) else {
            return;
        };
        if stream.held == Some(request) {
            stream.held = None;
        }
        if !ok {
            return self.end_stream(node, handler);
        }
        stream.released += 1;
        let counted = channel == Channel::Response && stream.wrote && !stream.counted;
        stream.counted |= counted;
        match channel {
            Channel::Sync => self.stats.syncs += 1,
            _ => self.stats.chunks += 1,
        }
        self.stats.streams_written += u64::from(counted);
        let stream = self.machines[node].proc_mut().streams.get_mut(&handler);
        let stream = stream.expect("streaming");
        if self.config.mutation == Some(Mutation::TwoTicketsOneKey) {
            if stream.left == 0 && stream.held.is_none() {
                self.end_stream(node, handler);
            }
            return;
        }
        stream.left -= 1;
        if stream.left == 0 {
            return self.end_stream(node, handler);
        }
        let delay = self.extra_rngs.stream.range(0, 10);
        let work = Work::Client(ClientWork::Stream { handler });
        self.work(node, delay, work);
    }

    /// Whether the handler of `request` streams: its activity lasts until
    /// its last output, not its answer.
    pub(in crate::world) fn stream_owns_activity(&self, node: usize, request: RequestId) -> bool {
        (self.machines[node].proc.as_ref()).is_some_and(|p| p.streams.contains_key(&request))
    }

    /// The handler of `request` threw: it streams nothing more, and the
    /// caller ends its activity.
    pub(in crate::world) fn drop_stream(&mut self, node: usize, request: RequestId) {
        self.machines[node].proc_mut().streams.remove(&request);
    }

    /// A handoff aborts the handler of `request`: whether it streams. A
    /// streaming handler's activity ends with its abort.
    pub(in crate::world) fn stream_aborted(&mut self, node: usize, request: RequestId) -> bool {
        let Some(stream) = self.machines[node].proc_mut().streams.remove(&request) else {
            return false;
        };
        let delay = self.net_rng.range(0, 3);
        let cell = stream.cell;
        self.work(node, delay, Work::ActivityDone { request, cell });
        true
    }

    /// The streaming handler is done: its activity ends.
    fn end_stream(&mut self, node: usize, handler: RequestId) {
        if let Some(stream) = self.machines[node].proc_mut().streams.remove(&handler) {
            let delay = self.extra_rngs.stream.range(0, 3);
            let cell = stream.cell;
            self.work(
                node,
                delay,
                Work::ActivityDone {
                    request: handler,
                    cell,
                },
            );
        }
    }
}
