//! What a run adds when an extra names it (`Extra`, `--extras`): streaming
//! handlers, a node that leaves for good and one that joins, a crash in
//! the calm window, a low monotonic origin, memory that leaves its samples
//! late, a long tail of cells, and the judges these make meaningful. A run
//! without an extra draws nothing here: every choice comes from a stream
//! seeded apart from the run's (`Rngs`), and every item is scheduled only
//! when its extra is on.

use std::collections::BTreeSet;

use celld_logic::{Channel, Epoch, Event, RequestError, RequestId};

use super::clients::{ClientWork, CLIENTS_STOP_BEFORE_END_MS};
use super::gates::Gate;
use super::shutdown::{Mode, ShutdownWork};
use super::{
    mono_ms, Item, Machine, Pending, Time, Work, World, LOAD_SAMPLE_MS, OPERATION_DEADLINE_MS,
};
use crate::checks::{Reveal, Watched};
use crate::{departure_bound_ms, Extra, Mutation, Rng};

/// How long a request that reached a process counts toward the idle
/// entries it may keep (`judge_idle_entries`).
const IDLE_WINDOW_MS: u64 = 10_000;

/// The streams the extras draw from while the run goes on, one per extra,
/// each seeded from the run's seed and its extra's salt.
pub(super) struct Rngs {
    stream: Rng,
    scale_in: Rng,
    scale_out: Rng,
    calm: Rng,
    origin: Rng,
    memory: Rng,
    tail: Rng,
}

impl Rngs {
    pub(super) fn new(seed: u64) -> Self {
        Self {
            stream: Extra::Streams.stream(seed),
            scale_in: Extra::ScaleIn.stream(seed),
            scale_out: Extra::ScaleOut.stream(seed),
            calm: Extra::CalmCrash.stream(seed),
            origin: Extra::LowMono.stream(seed),
            memory: Extra::LaggedMemory.stream(seed),
            tail: Extra::ManyCells.stream(seed),
        }
    }
}

/// A streaming handler whose answer has gone to the gate: after the answer
/// leaves, it writes and sends more outputs, each a gate request of its
/// own, as production's `op_stream_write` does (`js.rs`), or calls
/// `storage.sync()` once. Its activity lasts until its last output.
pub(super) struct Stream {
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

impl Stream {
    pub(super) fn cell(&self) -> &str {
        &self.cell
    }
}

/// A node that left for good, while its departure is judged.
pub(super) struct Departure {
    node: usize,
    at: Time,
    /// When the fleet takes its member fate as decided.
    gone: Time,
    /// Cells a request reached a live, authoritative ingress for after
    /// that.
    requested: BTreeSet<String>,
}

impl World {
    pub(super) fn start_extras(&mut self) {
        if self.config.extras.scale_in.is_some() {
            self.after(self.config.chaos_ms, Item::Depart);
        }
        if let Some(join) = self.config.extras.scale_out {
            self.after(join.at_ms, Item::Join);
        }
        if self.config.extras.calm_crash.is_some() {
            self.after(self.config.chaos_ms, Item::CalmCrash);
        }
    }

    /// Whether the fleet settled `after` ago; if not, `item` comes again
    /// then.
    fn calm_for(&mut self, after: u64, item: Item) -> bool {
        let due = self.settled_from() + after;
        if self.t < due {
            self.after(due - self.t, item);
            return false;
        }
        true
    }

    // -----------------------------------------------------------------------
    // Streaming handlers (`chunk-before-durable`)

    /// A handler of a client's request just started: it streams with
    /// `ExtraPlan::streams`.
    pub(super) fn draw_stream(&mut self, node: usize, request: RequestId) {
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
    pub(super) fn stream_head_settled(&mut self, node: usize, request: RequestId, ok: bool) {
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
    pub(super) fn stream_step(&mut self, node: usize, handler: RequestId) {
        let mutation = self.config.mutation;
        loop {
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
            let t = self.t;
            if mutation == Some(Mutation::StreamOneTicket) && !sync {
                // The planted bug: the chunk leaves at once, ticketless.
                let who = self.who(node);
                self.checker.chunk_unticketed(t, &who, &cell, handler);
                (self.checker).response_released(t, &self.store, &who, &reveal);
                self.stats.chunks += 1;
                let stream = self.machines[node].proc_mut().streams.get_mut(&handler);
                let stream = stream.expect("streaming");
                stream.left -= 1;
                if stream.left == 0 {
                    return self.end_stream(node, handler);
                }
                continue;
            }
            let channel = if sync {
                Channel::Sync
            } else {
                Channel::Response
            };
            let gate = Gate::chunk(reveal, &egress, t, channel, handler);
            let two = mutation == Some(Mutation::TwoTicketsOneKey);
            let p = self.machines[node].proc_mut();
            let held = (p.streams[&handler].held).filter(|held| p.gate(*held).is_some());
            if let Some(held) = held.filter(|_| two) {
                // The planted bug: the next ticket on the held chunk's
                // request. The shell keeps the newer output under the key.
                let event = gate.output(held);
                p.pending.insert(held, Pending::Gate(gate));
                p.streams.get_mut(&handler).expect("streaming").left -= 1;
                self.drive(node, event);
                self.chunk_held(node, handler, held, 0);
                return;
            }
            let request = self.pend(node, Pending::Gate(gate));
            let stream = self.machines[node].proc_mut().streams.get_mut(&handler);
            let stream = stream.expect("streaming");
            stream.held = Some(request);
            if two {
                stream.left -= 1;
            }
            let event = Event::GateRequestAt {
                request,
                cell,
                now_mono_ms: 0,
            };
            return self.drive(node, event);
        }
    }

    /// A chunk's output reaches the gate `delay` from now. With the planted
    /// `TwoTicketsOneKey`, the next chunk does not wait for its release.
    pub(super) fn chunk_held(&mut self, node: usize, handler: RequestId, _: RequestId, delay: u64) {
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

    /// The gate released one of a streaming handler's outputs, or refused
    /// it. The next one is taken only now: one ticket on a channel at a
    /// time, as production's body pump awaits each chunk.
    pub(super) fn chunk_settled(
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

    /// A chunk's gate request did not route here: the cell left, and the
    /// stream ends.
    pub(super) fn stream_ended(&mut self, node: usize, handler: Option<RequestId>) {
        if let Some(handler) = handler {
            self.end_stream(node, handler);
        }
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

    // -----------------------------------------------------------------------
    // Nodes that leave for good, and nodes that join (`departed-member-held`)

    /// A node leaves for good once the fleet has settled: its process
    /// crashes, or drains and exits, and no supervisor starts it again.
    pub(super) fn depart(&mut self) {
        let after = self.config.extras.scale_in.expect("scale-in").after_ms;
        if !self.calm_for(after, Item::Depart) {
            return;
        }
        if self.t >= self.config.run_ms() {
            // The fleet settled too late for it: the departure would fall
            // in the probe, and a crashed node's recovery claims hold its
            // log for longer than the probe waits (swarm 208).
            return;
        }
        let up: Vec<usize> = (0..self.machines.len())
            .filter(|&n| {
                let m = &self.machines[n];
                m.up() && !m.retired && m.proc().shutdown.is_none()
            })
            .collect();
        // Someone must stay, and someone who can keep a lease: the
        // slow-mono node cannot (swarm 4434). Without a slow-mono node
        // this keeps every node up.
        let slow = self.config.extras.slow_mono.map(|slow| slow.node);
        let up: Vec<usize> = (up.iter().copied())
            .filter(|&n| up.iter().any(|&o| o != n && Some(o) != slow))
            .collect();
        if up.is_empty() {
            return;
        }
        let r = &mut self.extra_rngs.scale_in;
        let node = *r.pick(&up).unwrap();
        let drain = r.chance(0.5);
        let ttl = self.config.ttl_of(node);
        let gone = self.t + ttl + (3 * ttl).max(20_000);
        let m = &mut self.machines[node];
        m.retired = true;
        m.gone_from = Some(gone);
        self.stats.departures += 1;
        let how = if drain {
            "drains and leaves"
        } else {
            "crashes and leaves"
        };
        self.note(|| format!("n{node} {how} for good; its fate is decided at {gone}"));
        // Whatever touches it from now on is excused by its absence.
        self.fault_span(Some(node), Time::MAX);
        match drain {
            true => {
                let work = Work::Shutdown(ShutdownWork::Begin(Mode::Drain));
                self.work(node, 0, work);
            }
            false => self.crash(node, false),
        }
        self.departures.push(Departure {
            node,
            at: self.t,
            gone,
            requested: BTreeSet::new(),
        });
        let departure = self.departures.len() - 1;
        self.after(departure_bound_ms(ttl), Item::DepartureJudged { departure });
    }

    /// A request for `cell` reached a live, authoritative ingress.
    pub(super) fn departed_cell_requested(&mut self, cell: &str) {
        let t = self.t;
        for departure in self.departures.iter_mut().filter(|d| t >= d.gone) {
            departure.requested.insert(cell.to_string());
        }
    }

    /// Watched: **a departed member is released** within the member-fate
    /// bound (`departure_bound_ms`): no record names it for a cell a
    /// request reached the fleet for after its fate was decided, and no
    /// live log's ensemble names it while it ships or has a peer to reopen
    /// with (`log_holds_member`). Excused: a fault elsewhere in the window,
    /// and a lost record.
    pub(super) fn judge_departure(&mut self, departure: usize) {
        let t = self.t;
        let d = &self.departures[departure];
        let disturbed = (self.fault_spans.iter())
            .any(|(n, from, until)| *n != Some(d.node) && *from <= t && *until >= d.at);
        if disturbed {
            return;
        }
        self.stats.departures_judged += 1;
        let (node, name) = (d.node, self.machines[d.node].name.clone());
        let mut hits = Vec::new();
        for cell in self.cell_names.iter().chain(&self.tail_names) {
            if !d.requested.contains(cell) || self.store.is_lost(cell) {
                continue;
            }
            if let Some((Some(owner), epoch)) = self.store.recorded_owner(cell) {
                if owner == name {
                    hits.push((
                        format!("{name} {cell}"),
                        format!(
                            "{cell}'s record still names {name} at epoch {epoch}, {} ms after \
                             it left for good",
                            t - d.at
                        ),
                    ));
                }
            }
        }
        for leader in (0..self.machines.len()).filter(|&n| n != node) {
            if self.log_holds_member(leader, node) {
                hits.push((
                    format!("{name} ensemble n{leader}"),
                    format!(
                        "n{leader}'s log still names {name} in its ensemble, with a peer to \
                         reopen with, {} ms after it left for good",
                        t - d.at
                    ),
                ));
            }
        }
        for (subject, detail) in hits {
            self.checker
                .watch(t, Watched::DepartedMemberHeld, subject, detail);
        }
    }

    /// A node with a name the fleet has not seen joins.
    pub(super) fn join_fleet(&mut self) {
        let node = self.machines.len();
        let skew = self.config.faults.max_skew_ms;
        let offset = self.extra_rngs.scale_out.range(0, 2 * skew) as i64 - skew as i64;
        self.machines.push(Machine::new(node, offset));
        self.stats.joins += 1;
        self.note(|| format!("n{node} joins the fleet"));
        self.restart(node);
    }

    // -----------------------------------------------------------------------
    // A crash in the calm window (`takeover-slow`)

    /// A process crashes once the fleet has settled, with no other fault
    /// under way, and restarts as after any crash: `takeover-slow` judges
    /// how soon its cells are served elsewhere.
    pub(super) fn calm_crash(&mut self) {
        let after = self.config.extras.calm_crash.expect("calm crash").after_ms;
        if !self.calm_for(after, Item::CalmCrash) {
            return;
        }
        if self.t >= self.config.run_ms() {
            // The fleet settled too late for it: a crash now would fall in
            // the probe, which judges a fleet no fault disturbs (swarm 6677,
            // a slow-mono node fenced again and again).
            return;
        }
        let up: Vec<usize> = (0..self.machines.len())
            .filter(|&n| {
                let m = &self.machines[n];
                m.up() && !m.retired && m.proc().shutdown.is_none()
            })
            .collect();
        let Some(&node) = self.extra_rngs.calm.pick(&up) else {
            return;
        };
        self.stats.calm_crashes += 1;
        self.note(|| format!("n{node} crashes in the calm window"));
        self.crash(node, false);
    }

    // -----------------------------------------------------------------------
    // Clocks and memory

    /// A low monotonic origin for a process starting on `node` now
    /// (`ExtraPlan::low_mono`): its clock starts just above the
    /// longest suspend, so a suspend never takes it below zero, and
    /// within a lease of it. The base is relative to simulated time zero,
    /// so it wraps (`World::mono`).
    pub(super) fn low_mono_base(&mut self, node: usize) -> u64 {
        let longest = self.config.faults.max_pause_ms;
        let ttl = self.config.ttl_of(node);
        let origin = self.extra_rngs.origin.range(longest + 1, longest + ttl);
        origin.wrapping_sub(mono_ms(self.slow_mono(node), self.t))
    }

    /// A database on `node` closed: with the lagged release on, its
    /// memory stays in the next one to three samples, and a share of it,
    /// which the allocator kept, until a trim a few samples later.
    pub(super) fn lag_memory(&mut self, node: usize) {
        let lagged = self.config.extras.lagged_memory.is_some();
        let Some(memory) = self.config.memory_model().filter(|_| lagged) else {
            return;
        };
        let r = &mut self.extra_rngs.memory;
        let lag = r.range(1, 3) as u32;
        let kept = *r.pick(&[0, 0, 25, 50]).unwrap();
        let trim = lag + r.range(3, 8) as u32;
        let p = self.machines[node].proc_mut();
        p.lagged.push((memory.cell * (100 - kept) / 100, lag));
        if kept > 0 {
            p.lagged.push((memory.cell * kept / 100, trim));
        }
    }

    // -----------------------------------------------------------------------
    // Many cells (`idle-entries-unbounded`)

    /// A tail cell for the next client request, now and then: ranks drawn
    /// log-uniformly, a Zipf-like weight, so a few are hot and most are
    /// read once or never.
    pub(super) fn tail_cell(&mut self) -> Option<String> {
        let tail = self.config.extras.many_cells?;
        let n = tail.cells;
        if self.t + crate::TAIL_STOP_MS >= self.config.run_ms()
            || !self.extra_rngs.tail.chance(tail.share)
        {
            return None;
        }
        let u = self.extra_rngs.tail.below(1 << 20) as f64 / (1u64 << 20) as f64;
        let rank = ((n as f64 + 1.0).powf(u) - 1.0) as usize;
        Some(self.tail_names[rank.min(n - 1)].clone())
    }

    /// Whether `cell` is one of the tail's.
    pub(super) fn tail_cell_named(&self, cell: &str) -> bool {
        let index = cell.strip_prefix('t').and_then(|i| i.parse::<usize>().ok());
        index.is_some_and(|i| i < self.tail_names.len())
    }

    /// The ingress of request `op` forwards it: count the distinct cells it
    /// forwards, with the tail on.
    pub(super) fn forwarded_cell(&mut self, op: u64) {
        if self.config.extras.many_cells.is_none() {
            return;
        }
        let (ingress, cell) = self.op_route(op);
        let cells = self.forwarded_cells.entry(ingress).or_default();
        cells.insert(cell);
        self.stats.forwarded_cells = self.stats.forwarded_cells.max(cells.len() as u64);
    }

    /// Watched: **idle cell entries are bounded by live work**
    /// (`idle-entries-unbounded`): once the fleet settles, a core keeps no
    /// more idle entries (`State::idle_cells`) than the workload's hot cells
    /// and the cells a request reached it for in the last
    /// `IDLE_WINDOW_MS`. A fenced core is excused. Each load sample also
    /// records whether the process is full, for `refused`.
    pub(super) fn judge_idle_entries(&mut self, node: usize) {
        let t = self.t;
        let p = self.machines[node].proc_mut();
        if p.state.shedding() || p.state.occupied() >= self.config.max_resident {
            p.watch.last_full = Some(t);
        }
        if !self.settled() {
            return;
        }
        let p = self.machines[node].proc();
        if p.state.ledger().fenced {
            return;
        }
        let idle = p.state.idle_cells().count();
        let arrived = p.watch.arrived.values();
        let recent = arrived.filter(|at| **at + IDLE_WINDOW_MS >= t).count();
        let bound = self.config.cells + recent;
        if idle > bound {
            let who = self.who(node);
            let detail = format!(
                "{who} keeps {idle} idle cell entries, more than the {} hot cells and the \
                 {recent} a request reached it for in the last {IDLE_WINDOW_MS} ms",
                self.config.cells
            );
            self.checker
                .watch(t, Watched::IdleEntriesUnbounded, who, detail);
        }
    }

    // -----------------------------------------------------------------------
    // Failures in a quiet fleet (`quiet-failure`)

    /// Whether a request sent at `sent_at` is in the quiet window: once
    /// the fleet settled, and before the clients stop.
    pub(super) fn quiet_sent(&self, sent_at: Time) -> bool {
        sent_at >= self.settled_from()
            && sent_at + CLIENTS_STOP_BEFORE_END_MS < self.config.run_ms()
    }

    /// The core on `node` refused client request `op` with `error`.
    ///
    /// Watched: **a healthy fleet fails no request** (`quiet-failure`). A
    /// request sent in the quiet window that the core refuses with a
    /// failure kind is a hit unless: a fault (a crash, pause, partition,
    /// disk, surge or bucket fault, or a departure) touched its ingress,
    /// the refusing node, the cell's owner or the bucket since it was sent;
    /// an operator act reached one of them within an operation deadline
    /// before, or one is shutting down; the cell's open database there has
    /// a bad sector; its record is lost (`Faults::lost_records`, held a
    /// lease before a repair); in the fleet posture, a fault touched any
    /// machine, which may follow the logs a restore folds; two live
    /// machines' wall clocks are a third of the shortest lease apart, which
    /// lets a peer take a live owner's cell; or, for
    /// `CapacityExhausted`, the refusing node was
    /// full or shedding at a load sample since the request was sent, as a
    /// request waiting for capacity is (an approximation: a request that
    /// waited for an activation permit on a node full at some sample is
    /// excused too).
    pub(super) fn refused(&mut self, node: usize, op: u64, error: RequestError) {
        let kind = error_kind(error);
        self.op_errors.insert(op, kind);
        let judged = matches!(
            error,
            RequestError::NodeUnavailable
                | RequestError::ResolveFailed
                | RequestError::AcquireFailed
                | RequestError::RestoreFailed
                | RequestError::RuntimeFailed
                | RequestError::PublishFailed
                | RequestError::CapacityExhausted
                | RequestError::DurabilityUnproven
        );
        let Some((ingress, cell, sent_at)) = self.op_quiet(op) else {
            return;
        };
        if !judged || !self.quiet_sent(sent_at) {
            return;
        }
        let t = self.t;
        let owner = match self.store.recorded_owner(&cell) {
            Some((Some(owner), _)) => self.machines.iter().position(|m| m.name == owner),
            _ => None,
        };
        // In the fleet posture any machine may follow the logs a restore
        // folds, so a fault on any of them counts.
        let involved: Vec<usize> = match self.config.fleet {
            true => (0..self.machines.len()).collect(),
            false => [Some(node), Some(ingress), owner]
                .into_iter()
                .flatten()
                .collect(),
        };
        let faulted = involved
            .iter()
            .any(|&n| self.fault_end(n, sent_at, t).is_some());
        let operated = involved.iter().any(|&n| {
            let acted = self.operator_acts.get(&n);
            acted.is_some_and(|at| at + OPERATION_DEADLINE_MS >= sent_at)
                || (self.machines[n].proc.as_ref()).is_some_and(|p| p.shutdown.is_some())
        });
        let p = self.machines[node].proc();
        let sector = (p.replicas.iter()).any(|((c, _), r)| *c == cell && r.bad_sector.is_some());
        // Waiting for capacity: the refusing node was full at a sample
        // since the request was sent.
        let full = error == RequestError::CapacityExhausted
            && p.watch
                .last_full
                .is_some_and(|at| at + LOAD_SAMPLE_MS >= sent_at);
        // Clocks a step or skew left apart by the ownership margin of the
        // shortest lease, as after the chaos they stay: a peer may take a
        // live owner's cell.
        let offsets = (self.machines.iter())
            .filter(|m| m.up())
            .map(|m| m.wall_offset_ms);
        let (low, high) = offsets.fold((i64::MAX, i64::MIN), |(l, h), o| (l.min(o), h.max(o)));
        let apart = high.saturating_sub(low) >= (self.config.shortest_ttl() / 3) as i64;
        let lost = self.store.is_lost(&cell);
        if faulted || operated || sector || full || apart || lost {
            return;
        }
        let detail = format!(
            "request {op} for {cell}, sent at {sent_at} to n{ingress}, failed with {kind} at \
             n{node} in a quiet fleet"
        );
        self.checker
            .watch(t, Watched::QuietFailure, op.to_string(), detail);
    }
}

/// A refusal's kind, for `Outcome::answers`.
fn error_kind(error: RequestError) -> &'static str {
    match error {
        RequestError::NodeUnavailable => "NodeUnavailable",
        RequestError::ResolveFailed => "ResolveFailed",
        RequestError::AcquireFailed => "AcquireFailed",
        RequestError::RestoreFailed => "RestoreFailed",
        RequestError::RuntimeFailed => "RuntimeFailed",
        RequestError::PublishFailed => "PublishFailed",
        RequestError::NodeFenced => "NodeFenced",
        RequestError::PeerIncompatible => "PeerIncompatible",
        RequestError::CapacityExhausted => "CapacityExhausted",
        RequestError::DurabilityUnproven => "DurabilityUnproven",
    }
}
