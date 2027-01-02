//! The properties judged on the fleet's state at a moment: which cells a
//! process serves, what it holds open, what their alarms are. Handing all of
//! that to the checker as it changes would copy the world into it, so each
//! judge here picks out the facts its property needs, and the checker in
//! `checks.rs` decides and records the hit.
//!
//! A judge runs at the moment its property applies: when a process is
//! about to die, a runtime is evicted or stopped, a claim or a clean reload
//! applies, a load sample or a deploy comes due, or the run ends. What the
//! judges remember of a process between those moments is its [`Watch`].

use std::collections::BTreeMap;

use celld_logic::drain;
use celld_logic::{Effect, Epoch, OwnershipBasis, Phase, RequestError, Route, WebSocketKind};

use super::alarms::ALARM_SLACK_MS;
use super::{Pending, Time, World, LOAD_SAMPLE_MS, OPERATION_DEADLINE_MS, WALL_EPOCH_MS};
use crate::checks::Watched;

/// How long a quiet node may stay over its memory ceiling.
const MEMORY_RELIEF_MS: u64 = 10_000;
/// How long a request that reached a process counts toward the idle
/// entries it may keep (`judge_idle_entries`).
const IDLE_WINDOW_MS: u64 = 10_000;
/// How long a quiet degraded log may go without reopening once it could:
/// ten maintain ticks.
const REOPEN_MS: u64 = 10_000;
/// How long a process may stay unready once the fleet it could join has
/// settled.
const READY_MS: u64 = 10_000;
/// How long after a deploy's `max_age_ms` its forced moves may still take.
pub(super) const DEPLOY_SLACK_MS: u64 = 10_000;
/// How long a condemned heap may keep a cell in a quiet fleet.
const CONDEMNED_MOVE_MS: u64 = 10_000;
/// How long past the operation deadline an operation may stay open.
const RESOLVE_SLACK_MS: u64 = 5_000;
/// How long a client may wait for an answer once the fleet is quiet
/// (`judge_answered`).
const ANSWER_BOUND_MS: u64 = 2 * OPERATION_DEADLINE_MS;

/// The background record reads a core has issued (`refresh_ownership`).
fn refreshes(state: &celld_logic::State) -> u64 {
    (state.probes())
        .find(|(probe, _)| *probe == celld_logic::Probe::OwnershipRefreshIssued)
        .map_or(0, |(_, times)| times)
}

/// How long past a third of a lease a live owner's repair of its lost
/// record may land (`judge_lost_repairs`): a refresh read and the repair
/// write, each a store round trip, at sim latency.
const OWNER_REPAIR_SLACK_MS: u64 = 3_000;
/// How long past a lease a dead owner's cell may wait to be served
/// elsewhere (`judge_takeovers`): the takeover read, claim, restore and
/// start at sim latency.
const TAKEOVER_SLACK_MS: u64 = 5_000;
/// How many load samples a holding may disagree with the bucket before it
/// counts (`judge_holdings`).
const HOLDING_SAMPLES: u32 = 3;

/// A lost record whose live owner held the cell resident at the record's
/// epoch, with a lease that vouched and a proof its refresh reads again:
/// that owner writes it back within a third of a lease.
pub(super) struct LostWatch {
    cell: String,
    node: usize,
    inc: u64,
    epoch: Epoch,
    from: Time,
}

/// A cell whose owner died: served elsewhere within a lease of the first
/// request after the owner's lease expired.
pub(super) struct TakeoverWatch {
    cell: String,
    owner: String,
    epoch: Epoch,
    /// The dead owner's published expiry.
    expires_ms: u64,
    /// The first request after the expiry that reached a live,
    /// authoritative ingress: when, and which ingress.
    first: Option<(Time, usize)>,
}

/// What a process had done when its quiet window began
/// (`judge_bucket_budget`).
#[derive(Clone, Copy)]
pub(super) struct QuietMark {
    at: Time,
    refreshes: u64,
    lease_writes: u64,
    nudges: u64,
}

/// What the judges remember of one process.
#[derive(Default)]
pub(super) struct Watch {
    /// The generation each cell's runtime last started on.
    pub(super) generations: BTreeMap<String, u64>,
    /// When anything last used each cell here.
    pub(super) touched: BTreeMap<String, Time>,
    /// Since when the core has been shedding without a break.
    pub(super) shedding_since: Option<Time>,
    /// Since when the process's log could have reopened without a break.
    pub(super) reopen_due_since: Option<Time>,
    /// Since when the process could have become ready without a break.
    pub(super) ready_due_since: Option<Time>,
    /// Since when the process has held no node lease without a break.
    pub(super) unauthoritative_since: Option<Time>,
    /// Cells whose runtime this step stopped, for good: judged once the
    /// step is over, when every socket it closed has closed.
    pub(super) stopped: Vec<String>,
    /// Cells held at an epoch the bucket's record does not name for this
    /// node, and records naming it for cells its core does not hold: the
    /// epoch, and for how many load samples in a row.
    holdings: BTreeMap<String, (Epoch, u32)>,
    unheld: BTreeMap<String, (Epoch, u32)>,
    /// The cells the core itself would have evicted at some sample of the
    /// current latch (`judge_memory`).
    evictable: Vec<String>,
    /// Lease writes the core asked for, and nudges to renew that the log
    /// tier or an operator sent it.
    pub(super) lease_writes: u64,
    pub(super) nudges: u64,
    /// Where its quiet window began, and the cells whose record it read
    /// since: each was resident when it was read.
    quiet: Option<QuietMark>,
    quiet_cells: std::collections::BTreeSet<String>,
    /// When a request for each cell last reached this process
    /// (`judge_idle_entries`).
    pub(super) arrived: BTreeMap<String, Time>,
    /// The last load sample at which the process was full: at its
    /// residency cap, or shedding (`refused`).
    pub(super) last_full: Option<Time>,
    /// The current latch's cuts so far, and the residents at the last
    /// sample (`Stats::walkdowns_cleared`).
    shed_cuts: u32,
    shed_occupied: usize,
}

impl World {
    /// Record that something used `cell` on `node` just now.
    pub(super) fn touch(&mut self, node: usize, cell: &str) {
        let t = self.t;
        self.machines[node]
            .proc_mut()
            .watch
            .touched
            .insert(cell.to_string(), t);
    }

    /// Watched: **authority holds on the node's own wall clock.** A local
    /// route, a Worker route or an alarm fire happens only while the
    /// node's wall clock is before the expiry of the lease it published,
    /// and a release on the lease only while it is before that expiry less
    /// the ownership margin (`docs/guarantees.md`, `node_authoritative`).
    /// The node's own clock is the one the claim names, so skew and steps
    /// excuse nothing; a VM suspend the monotonic clock does not count is
    /// what breaks it today.
    pub(super) fn judge_authority(&mut self, node: usize, effect: &Effect) {
        let ttl = self.config.ttl_of(node);
        let (kind, cell, margin) = match effect {
            Effect::Complete {
                result: Ok(Route::Local),
                ..
            } => (Watched::RouteAfterPublishedExpiry, None, 0),
            Effect::CompleteWorker {
                route: Some(route), ..
            } => (Watched::RouteAfterPublishedExpiry, Some(&route.cell), 0),
            Effect::FireAlarm { cell, .. } => (Watched::AlarmAfterPublishedExpiry, Some(cell), 0),
            Effect::Release {
                result: Ok(OwnershipBasis::Lease),
                ..
            } => (Watched::LeasedReleaseInMargin, None, ttl / 3),
            _ => return,
        };
        let m = &self.machines[node];
        let Some(record) = self.store.lease_record(&m.name) else {
            return;
        };
        // Only the lease this process published: a predecessor's, or a
        // tombstone, is no authority it claims.
        if record.generation != super::shutdown::generation(node, m.inc) {
            return;
        }
        let (wall, bound) = (self.wall(node), record.expires_ms.saturating_sub(margin));
        if wall >= bound {
            let who = self.who(node);
            let what = match cell {
                Some(cell) => format!("{} on {cell}", kind.name()),
                None => kind.name().to_string(),
            };
            let detail = format!(
                "{who}: {what} at wall {wall}, {} ms past its bound {bound}",
                wall - bound
            );
            self.checker.watch(self.t, kind, who, detail);
        }
    }

    /// The core is evicting `cell`: what it leaves behind must be safe to
    /// leave. No transport pins it, and its alarm has a wake entry.
    pub(super) fn judge_eviction(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let who = self.who(node);
        let pinned = self.pinned(node, cell);
        let uncovered = self.alarm_uncovered(node, cell, epoch);
        self.checker.evicting(self.t, &who, cell, pinned, uncovered);
    }

    /// Watched: the core is releasing `cell`'s owner record. This process
    /// must hold no tail of the cell: a peer that adopts the record restores
    /// from the per-cell layout alone, and only this process folds a tail.
    pub(super) fn judge_release(&mut self, node: usize, cell: &str) {
        let tails: Vec<Epoch> = (self.machines[node].proc().tails.keys())
            .filter(|(c, _)| c == cell)
            .map(|(_, epoch)| *epoch)
            .collect();
        if !tails.is_empty() {
            let who = self.who(node);
            (self.checker).released_with_tail(self.t, &who, cell, &tails);
        }
        // Watched: nor a database of the cell open. A preserving process
        // is exempt, as for `judge_dormant`.
        let p = self.machines[node].proc();
        let open = (p.replicas.keys())
            .find(|(c, _)| c == cell)
            .map(|(_, e)| *e);
        if let Some(open) = open.filter(|_| !self.preserving(node)) {
            let who = self.who(node);
            self.checker.released_open(self.t, &who, cell, open);
        }
    }

    /// Watched: a cell the core holds dormant has no database open here.
    /// Every path to dormant either stops the runtime, which proves and
    /// closes the database, or never opened one; an open one is leaked. A
    /// preserving process is exempt: the restores its preserve retired run
    /// to the end, and the clean reload's prune deletes what they opened.
    pub(super) fn judge_dormant(&mut self, node: usize) {
        let p = self.machines[node].proc();
        if p.shutdown.is_some() {
            return;
        }
        let open: Vec<(String, Epoch, Epoch)> = (p.replicas.keys())
            .filter_map(|(cell, epoch)| match p.state.phase(cell) {
                Some(Phase::Dormant { epoch: dormant }) => Some((cell.clone(), *epoch, *dormant)),
                _ => None,
            })
            .collect();
        let who = self.who(node);
        for (cell, epoch, dormant) in open {
            (self.checker).dormant_open(self.t, &who, &cell, epoch, dormant);
        }
    }

    /// The process on `node` is about to die: every alarm a client was told
    /// was set must be covered by a wake entry.
    pub(super) fn judge_death(&mut self, node: usize) {
        let who = self.who(node);
        let published: Vec<(String, Epoch)> = self.machines[node]
            .proc()
            .published
            .iter()
            .map(|(cell, epoch)| (cell.clone(), *epoch))
            .collect();
        for (cell, epoch) in published {
            if !self.alarm_uncovered(node, &cell, epoch) {
                continue;
            }
            let content = self.seen(node, &cell, epoch).expect("uncovered: open");
            let last = content
                .iter()
                .rev()
                .find(|w| self.alarm_writes.contains_key(w))
                .copied()
                .expect("uncovered: armed");
            if self.checker.answered(&cell, last) {
                self.checker.died_uncovered(self.t, &who, &cell, last);
            } else if self.checker.handler_proved(&cell, last) {
                let at_ms = self.alarm_writes[&last].expect("armed");
                (self.checker).rearm_undiscoverable(self.t, Some(&who), &cell, last, at_ms);
            }
        }
    }

    /// The step is over: no cell whose runtime it stopped, and that it did
    /// not start again, may keep an outbound socket open here.
    pub(super) fn judge_stopped(&mut self, node: usize) {
        let Some(p) = self.machines[node].proc.as_mut() else {
            return;
        };
        let mut hits = Vec::new();
        for cell in std::mem::take(&mut p.watch.stopped) {
            if p.published.contains_key(&cell) {
                continue;
            }
            for (websocket, socket) in &p.sockets {
                if socket.cell == cell && socket.kind == WebSocketKind::Outbound {
                    hits.push((cell.clone(), *websocket));
                }
            }
        }
        let who = self.who(node);
        for (cell, websocket) in hits {
            self.checker.socket_outlived(self.t, &who, &cell, websocket);
        }
    }

    /// Watched: the bucket changed under `cell`. If the alarm a restore
    /// would load was set by a write whose handler answered its client, or
    /// by an alarm handler's proven re-arm, a wake entry must still be due
    /// by its time.
    pub(super) fn judge_discoverable(&mut self, cell: &str) {
        let Some((epoch, content)) = self.checker.newest_held(cell) else {
            return;
        };
        let Some(at_ms) = self.alarm_of(content, epoch).at_ms() else {
            return;
        };
        let set_by = content
            .iter()
            .rev()
            .find(|w| self.alarm_writes.contains_key(w))
            .copied()
            .expect("armed");
        if self.store.wake_covers(cell, at_ms) {
            return;
        }
        if self.checker.answered(cell, set_by) {
            self.checker
                .alarm_undiscoverable(self.t, cell, set_by, at_ms);
        } else if self.checker.handler_proved(cell, set_by)
            && self.checker.wake_ever_landed(cell, at_ms)
        {
            (self.checker).rearm_undiscoverable(self.t, None, cell, set_by, at_ms);
        }
    }

    /// Watched: the core fires `cell`'s alarm at `epoch` here. The newest
    /// report of the alarm it has taken must hold one, due by this node's
    /// clock. Not the database: a report already on its way when a handler
    /// commits a new alarm is stale by the time the core fires on it, in
    /// production too, and the handler finds nothing due.
    pub(super) fn judge_fire(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let now = self.wall(node) as i64;
        let detail = match self.machines[node].proc().alarms.told.get(cell) {
            None => "it was never told of one".to_string(),
            Some((_, None)) => "the newest report it took holds none".to_string(),
            Some((_, Some(at_ms))) if *at_ms > now => {
                format!(
                    "the newest report it took has it due {} ms later",
                    at_ms - now
                )
            }
            Some(_) => return,
        };
        let who = self.who(node);
        (self.checker).alarm_not_due(self.t, &who, cell, epoch, detail);
    }

    /// Watched: in a quiet fleet, a process that is up holds its node
    /// lease or halts, within two lease periods and a retry or two.
    pub(super) fn judge_zombie(&mut self, node: usize) {
        let (t, allowance) = (self.t, 2 * self.config.longest_ttl() + 5_000);
        let settled = self.settled_from();
        let p = self.machines[node].proc_mut();
        if p.state.node_authoritative() || p.halting || p.shutdown.is_some() {
            p.watch.unauthoritative_since = None;
            return;
        }
        let since = *p.watch.unauthoritative_since.get_or_insert(t);
        if t >= settled + allowance && t - since > allowance {
            let who = self.who(node);
            self.checker.zombie(t, &who, t - since);
        }
    }

    /// Watched: in a quiet fleet, every request running here, call held at
    /// the output gate, and alarm handler the core fired is answered
    /// within the operation deadline and some slack. Its clock starts no
    /// sooner than the fleet settled: what a fault held up before is the
    /// fault's doing.
    pub(super) fn judge_resolved(&mut self, node: usize) {
        let t = self.t;
        let from = self.settled_from();
        let p = self.machines[node].proc();
        let mut open: Vec<(String, Time)> = (p.pending.iter())
            .filter_map(|(request, pending)| match pending {
                Pending::Client(req) if req.epoch.is_some() => {
                    Some((format!("request {request:?} to {}", req.cell), req.admitted))
                }
                Pending::Gate(gate) => {
                    let cell = &gate.reveal.cell;
                    Some((format!("call {request:?} from {cell}"), gate.opened))
                }
                _ => None,
            })
            .collect();
        let alarms = p.alarms.fired_at.iter();
        open.extend(alarms.map(|(op, at)| (format!("alarm handler {op:?}"), *at)));
        let who = self.who(node);
        for (what, at) in open {
            if t.saturating_sub(at.max(from)) > OPERATION_DEADLINE_MS + RESOLVE_SLACK_MS {
                self.checker.unresolved(t, &who, what, t - at);
            }
        }
    }

    /// Watched: in a quiet fleet, every request a client waits on is
    /// answered, refused or failed within two operation deadlines. Unlike
    /// `judge_resolved`, it judges from the client's side, whatever the
    /// cores hold the request in, so it needs no knowledge of how a
    /// request can wait. A cold route may chain queue stints, each with a
    /// deadline of its own: the longest wait over 100k seeds of a fixed
    /// core was 24.9 s.
    pub(super) fn judge_answered(&mut self) {
        let (t, from) = (self.t, self.settled_from());
        let late: Vec<(u64, String, u64)> = (self.ops.iter())
            .map(|(op, entry)| (*op, entry.cell.clone(), entry.sent_at))
            .filter(|(_, _, sent_at)| t.saturating_sub((*sent_at).max(from)) > ANSWER_BOUND_MS)
            .collect();
        for (op, cell, sent_at) in late {
            self.checker.unanswered(t, op, &cell, t - sent_at);
        }
    }

    /// Watched: a draining node claims nothing new. Reclaiming a cell the
    /// record named this node for is not new ownership.
    pub(super) fn judge_claim(
        &mut self,
        sender: &str,
        name: &str,
        cell: &str,
        epoch: Epoch,
        prior: Option<String>,
        phase: &str,
    ) {
        if prior.as_deref() != Some(name) {
            let detail = format!("{phase}: epoch {epoch} over {prior:?}");
            self.checker
                .claimed_during_shutdown(self.t, sender, cell, detail);
        }
    }

    /// Watched: a clean reload opens its predecessor's file only while the
    /// owner record still names this node at the file's epoch.
    pub(super) fn judge_resume(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let name = self.machines[node].name.clone();
        // A lost record still names its owner; a resume under it is not
        // superseded.
        let owner = self.store.recorded_owner(cell);
        if owner != Some((Some(name.as_str()), epoch)) {
            let who = self.who(node);
            let owner = format!("{owner:?}");
            self.checker.resumed(self.t, &who, cell, epoch, owner);
        }
    }

    /// Every runtime of a cell still served here must have moved to the
    /// deploy's generation, unless a later deploy has superseded it, a
    /// shutdown or a fence ended the process, or its heap was condemned
    /// (`condemned-heap-kept` judges that). The deploy's age counts from
    /// `since` (`deploy_due`), and starts again at the end of any fault
    /// that touched the node or the bucket since.
    pub(super) fn judge_deploy(&mut self, node: usize, generation: u64, max_age_ms: u64) {
        self.stats.deploys_judged += 1;
        let p = self.machines[node].proc();
        let stuck: Vec<(String, u64)> = p
            .published
            .keys()
            .filter(|cell| !p.isolates.on_condemned(cell))
            .filter_map(|cell| {
                let on = p.watch.generations.get(cell).copied().unwrap_or(0);
                (on < generation).then(|| (cell.clone(), on))
            })
            .collect();
        let who = self.who(node);
        for (cell, on) in stuck {
            let detail = format!(
                "on generation {on}, {DEPLOY_SLACK_MS} ms after generation {generation}'s \
                 max age of {max_age_ms} ms"
            );
            self.checker.deploy_stuck(self.t, &who, &cell, detail);
        }
    }

    /// Watched: a condemned heap gives its cells up. In a quiet fleet, no
    /// cell lives in a heap condemned more than `CONDEMNED_MOVE_MS` ago:
    /// celld condemns a heap that stays over its V8 limit, so a cell kept
    /// there fails everything it runs until the process restarts.
    pub(super) fn judge_condemned(&mut self, node: usize) {
        let p = self.machines[node].proc();
        if self.t < self.settled_from() + CONDEMNED_MOVE_MS || p.shutdown.is_some() {
            return;
        }
        let kept: Vec<(String, String)> = (p.isolates.condemned().iter())
            .filter(|(_, since)| self.t >= **since + CONDEMNED_MOVE_MS)
            .flat_map(|(heap, since)| {
                let detail = format!("in heap {heap}, condemned at {since} ms");
                (p.isolates.cells_in(*heap).into_iter()).map(move |cell| (cell, detail.clone()))
            })
            .collect();
        let who = self.who(node);
        for (cell, detail) in kept {
            self.checker
                .condemned_heap_kept(self.t, &who, &cell, detail);
        }
    }

    /// Watched: the core cut a request or an alarm still running on `cell`
    /// before its time. A drain lets running work finish for its grace; a
    /// deploy moves a working cell only once its maximum age is up, unless
    /// its heap is condemned. Called when the core cancels running work.
    pub(super) fn judge_cut(&mut self, node: usize, cell: &str) {
        let p = self.machines[node].proc();
        let now = p.state.now_mono_ms();
        let detail = if p.state.draining() {
            match p.drain_grace {
                Some((since, grace)) if now < since + grace => {
                    format!("{} ms into a drain with a grace of {grace} ms", now - since)
                }
                _ => return,
            }
        } else {
            match p.deploy_age {
                Some((since, max_age))
                    if now < since + max_age && !p.isolates.on_condemned(cell) =>
                {
                    format!(
                        "{} ms into a deploy with a maximum age of {max_age} ms",
                        now - since
                    )
                }
                _ => return,
            }
        };
        let who = self.who(node);
        self.checker.work_cut_early(self.t, &who, cell, detail);
    }

    /// Watched: a draining process exited within its grace while a cell
    /// still ran work, cutting it as an early cancel would.
    pub(super) fn judge_exit_cut(&mut self, node: usize) {
        let p = self.machines[node].proc();
        let now = self.mono(node);
        let Some((since, grace)) = p.drain_grace.filter(|_| p.state.draining()) else {
            return;
        };
        if now >= since + grace {
            return;
        }
        let busy: Vec<String> = (p.state.residents().into_iter())
            .filter(|cell| p.state.is_active(cell))
            .collect();
        let who = self.who(node);
        for cell in busy {
            let detail = format!(
                "by exiting {} ms into a drain with a grace of {grace} ms",
                now - since
            );
            self.checker.work_cut_early(self.t, &who, &cell, detail);
        }
    }

    /// Watched: in a quiet fleet, a cell nothing has used for well over
    /// `idle_evict_ms` has been given back. The allowance covers a refused
    /// eviction, which waits out another idle period, and the sampling
    /// period. A cell with work in flight here is not idle: a request
    /// routed to it, or an output of its handler held at the gate. A cell
    /// with a socket open or an armed alarm is excused: the core may keep
    /// either resident.
    pub(super) fn judge_idle(&mut self, node: usize) {
        let Some(idle_ms) = self.config.idle_evict_ms else {
            return;
        };
        // The whole allowance must have passed in a quiet fleet: a process
        // that just woke from a pause has had no chance to evict.
        let allowance = 2 * idle_ms + 2 * LOAD_SAMPLE_MS + 2_000;
        let p = self.machines[node].proc();
        if self.t < self.settled_from() + allowance || p.shutdown.is_some() {
            return;
        }
        let kept: Vec<(String, u64)> = p
            .published
            .iter()
            .filter(|(cell, _)| !p.sockets.values().any(|s| s.cell == **cell))
            .filter(|(cell, _)| {
                !p.pending.values().any(|pending| match pending {
                    Pending::Client(req) => req.cell == **cell && req.epoch.is_some(),
                    Pending::Gate(gate) => gate.reveal.cell == **cell,
                    _ => false,
                })
            })
            .filter(|(cell, epoch)| {
                self.seen(node, cell, **epoch)
                    .is_some_and(|content| self.alarm_of(content, **epoch).at_ms().is_none())
            })
            .filter_map(|(cell, _)| {
                let idle = self.t - p.watch.touched.get(cell).copied().unwrap_or(0);
                (idle > allowance).then(|| (cell.clone(), idle))
            })
            .collect();
        let who = self.who(node);
        for (cell, idle) in kept {
            self.checker.idle_kept(self.t, &who, &cell, idle);
        }
    }

    /// Watched: in a quiet fleet, a node that latched on memory pressure
    /// sheds down to its resume line, 80% of the ceiling, and releases the
    /// latch within a few samples. Shedding cuts a tenth of the residents
    /// per sample (`release_target`), and here every cell's memory comes
    /// back when it goes, so 10 s is plenty. A node holding a socket is
    /// excused: a socket can pin its cell resident.
    ///
    /// Watched too, as **walkdown-wedged**: the latch outlives the same
    /// window while, at some sample of it, the core held a cell it would
    /// itself evict (`State::eviction_refusal` admits it). A latch with
    /// every resident cell refused at every sample has run out of cells to
    /// shed, which is not a wedge. A surge still under way excuses both.
    pub(super) fn judge_memory(&mut self, node: usize) {
        let t = self.t;
        let settled = self.settled_from();
        let p = self.machines[node].proc_mut();
        let surging = p.surge.is_some_and(|(_, until)| t < until);
        if !p.state.shedding() || !p.sockets.is_empty() || surging {
            if let Some(since) = p.watch.shedding_since.filter(|_| !p.state.shedding()) {
                // The latch cleared: a walk-down that took at least two
                // cuts, and one that took more than five seconds.
                self.stats.walkdowns_cleared += u64::from(p.watch.shed_cuts >= 2);
                self.stats.walkdowns_slow += u64::from(t - since > MEMORY_RELIEF_MS / 2);
            }
            p.watch.shedding_since = None;
            p.watch.evictable.clear();
            p.watch.shed_cuts = 0;
            return;
        }
        let occupied = p.state.occupied();
        if p.watch.shedding_since.is_some() && occupied < p.watch.shed_occupied {
            p.watch.shed_cuts += 1;
        }
        p.watch.shed_occupied = occupied;
        let since = *p.watch.shedding_since.get_or_insert(t);
        let evictable: Vec<String> = p.state.evictable_cells().map(str::to_string).collect();
        for cell in evictable {
            if !p.watch.evictable.contains(&cell) {
                p.watch.evictable.push(cell);
            }
        }
        let memory = p.memory;
        let wedged = (!p.watch.evictable.is_empty()).then(|| p.watch.evictable.join(", "));
        if t >= settled + MEMORY_RELIEF_MS && t - since > MEMORY_RELIEF_MS {
            let who = self.who(node);
            self.checker.memory_kept(t, &who, memory, t - since);
            if let Some(cells) = wedged {
                self.checker
                    .walkdown_wedged(t, &who, memory, t - since, cells);
            }
            self.stats.walkdowns_judged += 1;
        }
    }

    /// Watched: **a cell the core holds is named by its record.** An
    /// authoritative core holds a cell resident or dormant at epoch E only
    /// while the bucket's record names (this node, E); and, once the fleet
    /// is quiet, a record naming this node at E is held here. A cell with an
    /// operation in flight is mid-transition, and a lost record is the
    /// lost-record fault's; a mismatch counts only once it lasts
    /// `HOLDING_SAMPLES` load samples.
    pub(super) fn judge_holdings(&mut self, node: usize) {
        let (settled, t, who) = (self.settled(), self.t, self.who(node));
        let name = self.machines[node].name.clone();
        let p = self.machines[node].proc();
        let ledger = p.state.ledger();
        let mut held = BTreeMap::new();
        let mut unheld = BTreeMap::new();
        if !ledger.fenced && ledger.authoritative {
            let busy: std::collections::BTreeSet<&str> =
                ledger.cell_ops.values().map(String::as_str).collect();
            for cell in &ledger.cells {
                let epoch = match cell.phase {
                    Phase::Resident { epoch } | Phase::Dormant { epoch } => *epoch,
                    _ => continue,
                };
                if busy.contains(cell.id) || self.store.is_lost(cell.id) {
                    continue;
                }
                let recorded = self.store.recorded_owner(cell.id);
                if recorded != Some((Some(name.as_str()), epoch)) {
                    let id = cell.id;
                    let detail = format!(
                        "{who} holds {id} at epoch {epoch}, but its record is {recorded:?}"
                    );
                    held.insert(id.to_string(), (epoch, detail));
                }
            }
            for cell in self.cell_names.iter().filter(|_| settled) {
                let Some((Some(owner), epoch)) = self.store.bucket_owner(cell) else {
                    continue;
                };
                let known = ledger
                    .cell(cell)
                    .is_some_and(|c| !matches!(c.phase, Phase::Inactive | Phase::Remote { .. }));
                if owner == name && !known && !busy.contains(cell.as_str()) {
                    let phase = ledger.cell(cell).map(|c| c.phase);
                    let detail = format!(
                        "the record names {who} for {cell} at epoch {epoch}, held as {phase:?}"
                    );
                    unheld.insert(cell.clone(), (epoch, detail));
                }
            }
        }
        if settled {
            self.checker.core_quiet(t, &who, &ledger);
        }
        drop(ledger);
        let watch = &mut self.machines[node].proc_mut().watch;
        let mut hits = Vec::new();
        for (kind, now, seen) in [
            (Watched::HeldCellUnrecorded, held, &mut watch.holdings),
            (Watched::RecordedCellUnheld, unheld, &mut watch.unheld),
        ] {
            seen.retain(|cell, (epoch, _)| now.get(cell).is_some_and(|(e, _)| e == epoch));
            for (cell, (epoch, detail)) in now {
                let samples = &mut seen.entry(cell.clone()).or_insert((epoch, 0)).1;
                *samples += 1;
                if *samples >= HOLDING_SAMPLES {
                    hits.push((kind, format!("{who} {cell}"), detail));
                }
            }
        }
        for (kind, subject, detail) in hits {
            self.checker.watch(t, kind, subject, detail);
        }
    }

    /// A process takes `effect`: count what the bucket budget judges.
    pub(super) fn count_bucket_work(&mut self, node: usize, effect: &Effect) {
        let watch = &mut self.machines[node].proc_mut().watch;
        match effect {
            Effect::CasNodeLease { .. } => watch.lease_writes += 1,
            Effect::VerifyOwnership { cell, .. }
                if watch.quiet.is_some() && !watch.quiet_cells.contains(cell) =>
            {
                watch.quiet_cells.insert(cell.clone());
            }
            _ => {}
        }
    }

    /// Watched: **a quiet fleet's bucket calls stay within budget**
    /// (`docs/guarantees.md`): over a quiet window of at least three
    /// leases, a process renews its lease a third of a lease apart, and
    /// once more per nudge it was sent, and reads each resident cell's
    /// record in the background about once per renewal: at most three per
    /// lease. The cells it read any record of in the window bound how many
    /// were resident at a renewal. Marked at each load sample once the fleet
    /// settled, judged when the probe starts.
    pub(super) fn mark_quiet(&mut self, node: usize) {
        if !self.settled() {
            return;
        }
        let t = self.t;
        let p = self.machines[node].proc_mut();
        let refreshes = refreshes(&p.state);
        let watch = &mut p.watch;
        if watch.quiet.is_none() {
            watch.quiet = Some(QuietMark {
                at: t,
                refreshes,
                lease_writes: watch.lease_writes,
                nudges: watch.nudges,
            });
        }
    }

    /// The probe starts: judge every process's quiet window
    /// (`mark_quiet`).
    pub(super) fn judge_bucket_budget(&mut self) {
        let t = self.t;
        for node in 0..self.machines.len() {
            // Each node renews on its own lease.
            let ttl = self.config.ttl_of(node);
            let Some(p) = self.machines[node].proc.as_ref() else {
                continue;
            };
            let Some(mark) = p.watch.quiet else {
                continue;
            };
            let window = t - mark.at;
            if window < 3 * ttl {
                continue;
            }
            let leases = window / ttl + 1;
            let nudges = p.watch.nudges - mark.nudges;
            let writes = p.watch.lease_writes - mark.lease_writes;
            let reads = refreshes(&p.state) - mark.refreshes;
            let residents = p.watch.quiet_cells.len() as u64;
            let write_budget = 3 * leases + nudges + 2;
            let read_budget = residents * (write_budget + 1);
            let who = self.who(node);
            self.stats.quiet_windows_judged += 1;
            if writes > write_budget || reads > read_budget {
                let detail = format!(
                    "{who} made {writes} lease writes (budget {write_budget}) and {reads} \
                     background record reads (budget {read_budget}) in a quiet window of {window} \
                     ms, with {nudges} nudges, reading {residents} cells"
                );
                self.checker
                    .watch(t, Watched::BucketOpsOverBudget, who, detail);
            }
        }
    }

    /// A fault touches `node`, or the whole bucket for `None`, from now
    /// until `until`: the per-node windows the liveness monitors excuse.
    pub(super) fn fault_span(&mut self, node: Option<usize>, until: Time) {
        self.fault_spans.push((node, self.t, until));
    }

    /// The latest end of a fault touching `node` or the whole bucket that
    /// overlaps `[from, to]`.
    pub(super) fn fault_end(&self, node: usize, from: Time, to: Time) -> Option<Time> {
        (self.fault_spans.iter())
            .filter(|(n, start, end)| n.is_none_or(|n| n == node) && *start <= to && *end >= from)
            .map(|(_, _, end)| *end)
            .max()
    }

    /// Someone deleted `cell`'s record, which named `owner` at `epoch`. If
    /// that owner is up, holds the cell resident at that epoch with an
    /// ownership proof its refresh reads again, and its lease vouches, its
    /// own repair is judged (`judge_lost_repairs`).
    pub(super) fn watch_lost_record(&mut self, cell: &str, owner: Option<&str>, epoch: Epoch) {
        let Some(node) =
            (0..self.machines.len()).find(|&n| Some(self.machines[n].name.as_str()) == owner)
        else {
            return;
        };
        let m = &self.machines[node];
        let Some(p) = m.proc.as_ref() else {
            return;
        };
        let ledger = p.state.ledger();
        let judged = !ledger.fenced
            && ledger.vouches
            && ledger.cell(cell).is_some_and(|c| {
                *c.phase == (Phase::Resident { epoch })
                    && c.ownership_proof
                    && c.release_op.is_none()
            });
        if judged {
            let watch = LostWatch {
                cell: cell.to_string(),
                node,
                inc: m.inc,
                epoch,
                from: self.t,
            };
            drop(ledger);
            self.lost_watch.push(watch);
        }
    }

    /// The bucket took a repair of `cell`'s record naming `owner` at
    /// `epoch`: an owner repair under watch landed.
    pub(super) fn lost_record_repaired(&mut self, cell: &str, owner: Option<&str>, epoch: Epoch) {
        let bound = self.config.longest_ttl() / 3 + OWNER_REPAIR_SLACK_MS;
        let t = self.t;
        let mut landed = Vec::new();
        self.lost_watch.retain(|watch| {
            let done = watch.cell == cell && watch.epoch == epoch;
            if done {
                landed.push((watch.node, t - watch.from));
            }
            !done
        });
        for (node, after) in landed {
            if owner == Some(self.machines[node].name.as_str()) {
                self.stats.lost_repairs_judged += 1;
                self.stats.lost_repairs_slow += u64::from(after > bound / 2);
            }
        }
    }

    /// Watched: **a live owner writes its lost record back** within a
    /// third of a lease and `OWNER_REPAIR_SLACK_MS` (`docs/guarantees.md`,
    /// `lost_record.rs`). Excused: the owner died, paused or was cut off, a
    /// bucket call of its failed, or it left the cell or its lease stopped
    /// vouching, in the window.
    pub(super) fn judge_lost_repairs(&mut self) {
        let t = self.t;
        let bound = self.config.longest_ttl() / 3 + OWNER_REPAIR_SLACK_MS;
        let mut kept = Vec::new();
        for watch in std::mem::take(&mut self.lost_watch) {
            if t < watch.from + bound {
                kept.push(watch);
                continue;
            }
            let m = &self.machines[watch.node];
            let alive = m.inc == watch.inc && m.proc.is_some();
            // An eviction or a release gave the cell up, which ends the
            // owner's claim to repair it; a reset for the loss itself is
            // what the property is about.
            let still = alive && {
                let ledger = m.proc().state.ledger();
                let left = ledger.cell(&watch.cell).is_none_or(|c| {
                    c.release_op.is_some()
                        || matches!(
                            c.phase,
                            Phase::Dormant { .. }
                                | Phase::EnsuringDurability { .. }
                                | Phase::Cleaning { .. }
                        )
                });
                ledger.vouches && !left
            };
            let disturbed = self.fault_end(watch.node, watch.from, t).is_some();
            // Named again, by a write other than a repair.
            let named =
                self.store.bucket_owner(&watch.cell) == Some((Some(m.name.as_str()), watch.epoch));
            if !still || disturbed || named {
                continue;
            }
            self.stats.lost_repairs_judged += 1;
            let who = self.who_at(watch.node, watch.inc);
            let recorded = self.store.recorded_owner(&watch.cell);
            let detail = format!(
                "{who} held {} resident at epoch {} with a vouching lease when its record was \
                 lost {} ms ago, and the record is {recorded:?}",
                watch.cell,
                watch.epoch,
                t - watch.from
            );
            let subject = format!("{who} {}", watch.cell);
            self.checker
                .watch(t, Watched::LostRecordUnrepaired, subject, detail);
        }
        self.lost_watch = kept;
    }

    /// The process on `node` is about to die: every cell the bucket names
    /// it the owner of must be served elsewhere once its lease expires
    /// (`judge_takeovers`). The audit's retirement is the audit's own goal.
    pub(super) fn watch_takeovers(&mut self, node: usize) {
        let m = &self.machines[node];
        // A machine that left for good is judged; one the audit retired
        // has the audit's goal.
        if m.retired && m.gone_from.is_none() {
            return;
        }
        let Some(lease) = self.store.lease_record(&m.name) else {
            return;
        };
        let expires_ms = lease.expires_ms;
        for cell in &self.cell_names {
            if let Some((Some(owner), epoch)) = self.store.recorded_owner(cell) {
                if owner == m.name {
                    self.takeovers.push(TakeoverWatch {
                        cell: cell.clone(),
                        owner: owner.to_string(),
                        epoch,
                        expires_ms,
                        first: None,
                    });
                }
            }
        }
    }

    /// A request for `cell` reached a live process on `node`: the judges
    /// of departures and takeovers count it if that process is
    /// authoritative.
    pub(super) fn authoritative_request(&mut self, node: usize, cell: &str) {
        if self.takeovers.is_empty() && self.departures.is_empty() {
            return;
        }
        if !self.machines[node].proc().state.node_authoritative() {
            return;
        }
        self.departed_cell_requested(cell);
        self.takeover_requested(node, cell);
    }

    /// A request for `cell` reached a live, authoritative process on
    /// `node`: if the cell's dead owner's lease has expired on that
    /// ingress's clock, the takeover clock starts.
    fn takeover_requested(&mut self, node: usize, cell: &str) {
        let (t, wall) = (self.t, self.wall(node));
        for watch in self.takeovers.iter_mut().filter(|w| w.cell == cell) {
            if watch.first.is_none() && wall >= watch.expires_ms {
                watch.first = Some((t, node));
            }
        }
    }

    /// `cell` started at `epoch` on `node`: a takeover of a dead owner's
    /// epoch below it is done.
    pub(super) fn takeover_served(&mut self, node: usize, cell: &str, epoch: Epoch) {
        let name = &self.machines[node].name;
        let t = self.t;
        let mut judged = 0;
        self.takeovers.retain(|w| {
            let served = w.cell == cell && (epoch > w.epoch || *name != w.owner);
            if served && w.first.is_some_and(|(first, _)| first <= t) {
                judged += 1;
            }
            !served
        });
        self.stats.takeovers_judged += judged;
    }

    /// Watched: **a dead owner's cell is served elsewhere** within a lease
    /// and `TAKEOVER_SLACK_MS` of the first request after its lease expired
    /// that reached a live, authoritative ingress; within two leases for a
    /// lost record. Excused: a fault touching the ingress or the bucket in
    /// the window, and in the fleet posture any machine down, which can
    /// hold the dead session's log recovery.
    pub(super) fn judge_takeovers(&mut self) {
        let (t, ttl) = (self.t, self.config.longest_ttl());
        // A machine that left for good holds a dead session's recovery
        // only until its member fate is decided (`Machine::gone_from`).
        let decided = |m: &super::Machine| m.gone_from.is_some_and(|gone| t >= gone);
        let fleet_down = self.config.fleet && self.machines.iter().any(|m| !m.up() && !decided(m));
        let mut hits = Vec::new();
        for (i, watch) in self.takeovers.iter().enumerate() {
            let Some((first, ingress)) = watch.first else {
                continue;
            };
            // In the fleet posture the clock starts no earlier than the
            // departed members' fates are decided.
            let first = match self.config.fleet {
                true => (self.machines.iter())
                    .filter_map(|m| m.gone_from)
                    .fold(first, Time::max),
                false => first,
            };
            let lost = self.store.is_lost(&watch.cell);
            let bound = if lost { 2 * ttl } else { ttl } + TAKEOVER_SLACK_MS;
            if t < first + bound || fleet_down || self.fault_end(ingress, first, t).is_some() {
                continue;
            }
            hits.push((i, ingress, first));
        }
        for (i, ingress, first) in hits.into_iter().rev() {
            let watch = self.takeovers.remove(i);
            self.stats.takeovers_judged += 1;
            let detail = format!(
                "{} of dead {} at epoch {} unserved {} ms after the first request past its \
                 lease reached n{ingress}",
                watch.cell,
                watch.owner,
                watch.epoch,
                t - first
            );
            self.checker
                .watch(t, Watched::TakeoverSlow, watch.cell.clone(), detail);
        }
    }

    /// Watched: **one donor at a time.** A process that starts handing
    /// cells off under a claim on the drain token of its own finds no other
    /// process doing the same.
    pub(super) fn judge_donors(&mut self, node: usize) {
        if !self.donor_under_claim(node) {
            return;
        }
        let other =
            (0..self.machines.len()).find(|&other| other != node && self.donor_under_claim(other));
        if let Some(other) = other {
            let (me, other) = (self.who(node), self.who(other));
            self.checker.donors_overlap(self.t, &me, &other);
        }
    }

    /// Watched: in a quiet fleet, a process whose readiness gate has not
    /// opened becomes ready within 10 s of when it could: the bucket's
    /// token and leases show the fleet settled, at the true time and by the
    /// process's own clock alike. A peer short of memory or an ownership
    /// skew holds the gate shut by design, and a clock that misjudges a
    /// lease misjudges it in production too; neither counts.
    pub(super) fn judge_ready(&mut self, node: usize) {
        let t = self.t;
        let settled = self.unready_since(node).is_some_and(|started| {
            let me = &self.machines[node].name;
            let token = self.store.drain_token().map(|(token, _)| token);
            let peers = self.store.capacity_peers();
            let max = self.config.max_activations as u64;
            let at = |now| drain::fleet_status(token, me, now, &peers, max).is_ok();
            t >= started && at(WALL_EPOCH_MS + t) && at(self.wall(node))
        });
        let watch = &mut self.machines[node].proc_mut().watch;
        if !settled {
            watch.ready_due_since = None;
            return;
        }
        let since = *watch.ready_due_since.get_or_insert(t);
        if t >= self.settled_from() + READY_MS && t - since > READY_MS {
            let who = self.who(node);
            self.checker.ready_stuck(t, &who, t - since);
        }
    }

    /// Watched: in a quiet fleet, a degraded log reopens within ten
    /// maintain ticks of when it could: the bucket holds everything it
    /// shipped, and a peer could follow it.
    pub(super) fn judge_reopen(&mut self, node: usize) {
        let (t, due) = (self.t, self.reopen_due(node));
        let watch = &mut self.machines[node].proc_mut().watch;
        if !due {
            watch.reopen_due_since = None;
            return;
        }
        let since = *watch.reopen_due_since.get_or_insert(t);
        if t >= self.settled_from() + REOPEN_MS && t - since > REOPEN_MS {
            let who = self.who(node);
            self.checker.reopen_stuck(t, &who, t - since);
        }
    }

    /// **Every durable alarm fires.** When the probe ends, no cell's newest
    /// durable database may still hold an alarm that came due long before.
    /// When the audit ends, the same is watched.
    pub(super) fn judge_alarms(&mut self, audit: bool) {
        let now = (WALL_EPOCH_MS + self.t) as i64;
        for cell in 0..self.config.cells {
            let cell = format!("c{cell}");
            let Some((epoch, content)) = self.checker.newest_held(&cell) else {
                continue;
            };
            let at_ms = self.alarm_of(content, epoch).at_ms();
            if let Some(at_ms) = at_ms.filter(|at| *at + (ALARM_SLACK_MS as i64) < now) {
                if audit {
                    self.checker.audit_alarm_unfired(self.t, &cell, now - at_ms);
                } else {
                    self.checker.alarm_unfired(self.t, &cell, now - at_ms);
                }
            }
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

    /// Watched: **idle cell entries are bounded by live work**
    /// (`idle-entries-unbounded`): once the fleet settles, a core keeps no
    /// more idle entries (`State::idle_cells`) than the workload's hot cells
    /// and the cells a request reached it for in the last
    /// `IDLE_WINDOW_MS`. A fenced core is excused.
    pub(super) fn judge_idle_entries(&mut self, node: usize) {
        let t = self.t;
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
    pub(super) fn judge_quiet_failure(&mut self, node: usize, op: u64, error: RequestError) {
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
            "request {op} for {cell}, sent at {sent_at} to n{ingress}, failed with {error:?} at \
             n{node} in a quiet fleet"
        );
        self.checker
            .watch(t, Watched::QuietFailure, op.to_string(), detail);
    }
}
