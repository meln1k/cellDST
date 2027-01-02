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

mod authority;
mod budget;
mod holdings;
mod lost_repair;
mod memory;
mod quiet;
mod takeover;

use std::collections::BTreeMap;

use celld_logic::drain;
use celld_logic::{Epoch, Phase, WebSocketKind};

use super::alarms::ALARM_SLACK_MS;
use super::{Pending, Time, World, LOAD_SAMPLE_MS, OPERATION_DEADLINE_MS, WALL_EPOCH_MS};
use budget::QuietMark;

pub(super) use lost_repair::LostWatch;
pub(super) use takeover::TakeoverWatch;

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
    /// sample (`Judged::walkdowns_cleared`).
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

    /// Watched: a process that serves, having resumed and confirmed what
    /// its disk held, keeps no closed live database of a cell it does not
    /// hold. One of a cell it holds dormant lets a restart find the cell,
    /// and the cell's next activation here deletes it, as one of a cell
    /// whose record is lost does: no record shows it moved on, and the
    /// node's repair claims it back. A fenced or stopping process is exempt:
    /// it closes its databases in place.
    pub(super) fn judge_dead_files(&mut self, node: usize) {
        let m = &self.machines[node];
        let p = m.proc();
        if p.shutdown.is_some() || !p.state.ready_to_serve() || !p.state.ownership_confirmed() {
            return;
        }
        let dead: Vec<(String, Epoch)> = (m.disk.live_files())
            .filter(|(cell, _)| {
                !self.store.is_lost(cell)
                    && matches!(
                        p.state.phase(cell),
                        None | Some(Phase::Inactive | Phase::Remote { .. })
                    )
            })
            .cloned()
            .collect();
        let who = self.who(node);
        for (cell, epoch) in dead {
            self.checker.dead_file(self.t, &who, &cell, epoch);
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
        self.stats.judged.deploys += 1;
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
}
