//! What a process's core did, read back from its audit facts: the runtimes
//! it started, its coverage, and what it did to hand its cells off.

use super::coverage::SharedTally;
use super::History;
use crate::core_audit::{Fact, LeaseCasOutcome};
use std::sync::{Arc, Mutex};

/// What one process did to hand its cells off, as its core saw it.
#[derive(Default)]
pub(super) struct HandoffLog {
    /// Whether the process's drain has begun (`Event::ReleaseAll`).
    draining: bool,
    /// Each claim the core issued once draining for a record that did not
    /// name this node.
    pub(super) claims_while_draining: Vec<String>,
    /// The core's phase for each cell it ever read the owner of, as of the
    /// last event of a draining process.
    pub(super) phases: std::collections::BTreeMap<String, String>,
    /// Each released cell the core asked a peer to adopt, by operation.
    offers: std::collections::BTreeMap<celld_logic::OpId, (String, u64)>,
    /// Each successor the core took for a released cell.
    pub(super) adoptions: Vec<Adoption>,
}

pub(super) type Handoffs = Arc<Mutex<HandoffLog>>;

/// One `Event::SuccessorAdopted` with a successor.
#[derive(Clone, Debug)]
pub(super) struct Adoption {
    pub(super) cell: String,
    pub(super) released_epoch: u64,
    pub(super) successor: String,
    pub(super) epoch: u64,
    /// When the donor's core took it, on the simulation's wall clock.
    pub(super) at_ms: i64,
}

impl HandoffLog {
    /// Note what the core decided, at `at_ms` on the world's wall clock.
    fn observe(&mut self, fact: &Fact, at_ms: i64) {
        match fact {
            Fact::ReleaseAll => self.draining = true,
            Fact::SuccessorAdopted { op, node, epoch } => {
                if let Some((cell, released_epoch)) = self.offers.remove(op) {
                    self.adoptions.push(Adoption {
                        cell,
                        released_epoch,
                        successor: node.clone(),
                        epoch: *epoch,
                        at_ms,
                    });
                }
            }
            Fact::AdoptReleased {
                op,
                cell,
                released_epoch,
            } => {
                self.offers.insert(*op, (cell.clone(), *released_epoch));
            }
            // A claim over its own record is not a takeover and is guarded
            // by that record's tag.
            Fact::CasOwner {
                cell,
                epoch,
                takeover,
                absent,
                guard,
            } if self.draining && (*takeover || *absent) => {
                self.claims_while_draining
                    .push(format!("{cell} at epoch {epoch} ({guard})"));
            }
            Fact::ReadOwner { cell } if !self.phases.contains_key(cell) => {
                self.phases.insert(cell.clone(), String::new());
            }
            Fact::Applied(applied) if self.draining => {
                for (cell, phase) in &mut self.phases {
                    let now = (applied.cells.iter()).find(|(held, _)| held == cell);
                    *phase = now.map_or("unknown", |(_, now)| now).to_string();
                }
            }
            _ => {}
        }
    }
}

/// Each runtime a process started, in order.
pub(super) type Runtimes = Arc<Mutex<Vec<Started>>>;

/// One `Effect::StartRuntime`.
#[derive(Clone, Debug)]
pub(super) struct Started {
    pub(super) cell: String,
    pub(super) epoch: u64,
    /// A restart in place (`Fact::StartRuntime::in_place`).
    pub(super) in_place: bool,
    /// When the core started it, on the world's wall clock.
    pub(super) at_ms: i64,
}

/// One conditional write of the node's lease the core issued
/// (`Effect::CasNodeLease`), and the outcome the shell reported for it
/// (`Event::NodeLeaseCasCompleted`), on the world's wall clock.
#[derive(Clone, Debug)]
pub(super) struct LeaseCas {
    pub(super) op: u64,
    pub(super) issued_ms: i64,
    pub(super) completed_ms: Option<i64>,
    pub(super) outcome: Option<LeaseCasOutcome>,
}

/// Each lease write a process's core issued, in order.
pub(super) type LeaseCasLog = Arc<Mutex<Vec<LeaseCas>>>;

/// What one process's core did, as its audit facts say: its coverage,
/// its handoffs, the runtimes it starts and, in the run's `history`, every
/// event it applied.
#[derive(Clone)]
pub(super) struct CoreView {
    /// The node, and its process by incarnation (`n0#2`).
    pub(super) node: String,
    pub(super) process: String,
    /// The node's lease TTL (`Extras::ttl_ms` of its machine's rank).
    pub(super) ttl_ms: u64,
    pub(super) tally: SharedTally,
    pub(super) handoffs: Handoffs,
    pub(super) started: Runtimes,
    pub(super) history: History,
    pub(super) leases: LeaseCasLog,
    /// Each cell whose running requests the core cancelled
    /// (`Effect::CancelCellActivity` with requests), and when, on the
    /// world's wall clock.
    pub(super) cancels: Arc<Mutex<Vec<(String, i64)>>>,
    /// Each runtime the core stopped to reset it (`Effect::StopRuntime`
    /// with `cause: Reset`), as (cell, epoch): a refused ownership or a
    /// failed database, never a drain.
    pub(super) resets: Arc<Mutex<Vec<(String, u64)>>>,
    /// What the shell decided outside the core (`asyncrt::ShellNote`), on
    /// the world's wall clock.
    pub(super) shell: Arc<Mutex<Vec<(i64, crate::asyncrt::ShellNote)>>>,
    /// Each peer request this process's listener answered.
    pub(super) heard: Arc<Mutex<Vec<HeardPeer>>>,
}

/// One peer request a process's listener answered (`wire::Heard`).
#[derive(Clone, Debug)]
pub(super) struct HeardPeer {
    pub(super) at_ms: i64,
    pub(super) path: String,
    pub(super) source: Option<String>,
    pub(super) status: u16,
    /// The answer's text, for a refusal.
    pub(super) answer: String,
    /// Whether the process had recovered its predecessor's log when it
    /// accepted the connection.
    pub(super) recovered: bool,
    /// For an append: the leader session, its log epoch and the end this
    /// follower confirmed durable, if it confirmed one.
    pub(super) confirmed: Option<(String, u64, u64)>,
}

impl HeardPeer {
    /// Read what `heard` says at `at_ms`, by a process `recovered` or not.
    pub(super) fn of(
        heard: &crate::sim::moonpool::wire::Heard<'_>,
        at_ms: i64,
        recovered: bool,
    ) -> Self {
        let confirmed = (heard.path == crate::node_log::APPEND_PATH && heard.status.is_success())
            .then(|| {
                let request = crate::node_log::decode_append(heard.body).ok()?;
                let answer: crate::node_log::AppendResp =
                    serde_json::from_slice(heard.answer).ok()?;
                // An answer confirms its end at the request's epoch: a refusal
                // whose echo matches the request's epoch confirms it too.
                let at_epoch = answer.ok || answer.epoch == Some(request.epoch);
                at_epoch.then_some((request.leader, request.epoch, answer.end))
            })
            .flatten();
        let refused = !heard.status.is_success();
        Self {
            at_ms,
            path: heard.path.to_string(),
            source: heard.source.map(str::to_string),
            status: heard.status.as_u16(),
            answer: if refused {
                String::from_utf8_lossy(&heard.answer[..heard.answer.len().min(200)]).into()
            } else {
                String::new()
            },
            recovered,
            confirmed,
        }
    }
}

impl CoreView {
    /// Apply one fact the core emitted at `at_ms` on the world's wall clock.
    pub(super) fn apply(&self, fact: &Fact, at_ms: i64) {
        self.handoffs.lock().unwrap().observe(fact, at_ms);
        match fact {
            Fact::StartRuntime {
                cell,
                epoch,
                in_place,
            } => self.started.lock().unwrap().push(Started {
                cell: cell.clone(),
                epoch: *epoch,
                in_place: *in_place,
                at_ms,
            }),
            Fact::NodeLeaseCasCompleted { op, outcome } => {
                let mut leases = self.leases.lock().unwrap();
                if let Some(cas) = leases.iter_mut().rev().find(|cas| cas.op == *op) {
                    cas.completed_ms = Some(at_ms);
                    cas.outcome = Some(outcome.clone());
                }
            }
            Fact::CasNodeLease { op } => self.leases.lock().unwrap().push(LeaseCas {
                op: *op,
                issued_ms: at_ms,
                completed_ms: None,
                outcome: None,
            }),
            // Within a drain's grace the core cancels a cell's sockets
            // alone, with no request: that cuts no work.
            Fact::CancelCellActivity {
                cell,
                with_requests: true,
            } => self.cancels.lock().unwrap().push((cell.clone(), at_ms)),
            Fact::StopRuntime {
                cell,
                epoch,
                reset: true,
            } => self.resets.lock().unwrap().push((cell.clone(), *epoch)),
            Fact::Applied(applied) => {
                self.tally.lock().unwrap().observe(applied);
                (self.history.lock().unwrap()).push(format!("{}: {}", self.node, applied.detail));
            }
            _ => {}
        }
    }
}
