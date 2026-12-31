//! What a process's core did, read back from its audit facts: the runtimes
//! it started, its coverage, and what it did to hand its cells off.

use super::coverage::SharedTally;
use super::History;
use crate::core_audit::Fact;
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
}

/// One conditional write of the node's lease the core issued
/// (`Effect::CasNodeLease`), and the outcome the shell reported for it
/// (`Event::NodeLeaseCasCompleted`), on the world's wall clock.
#[derive(Clone, Debug)]
pub(super) struct LeaseCas {
    pub(super) op: u64,
    pub(super) issued_ms: i64,
    pub(super) completed_ms: Option<i64>,
    /// `applied <etag>`, `rejected`, `not-committed` or `ambiguous`.
    pub(super) outcome: Option<String>,
}

/// Each lease write a process's core issued, in order.
pub(super) type LeaseCasLog = Arc<Mutex<Vec<LeaseCas>>>;

/// The lease writes a core's applied event issues and completes, read from
/// its `Debug` detail (`core_audit::Applied::detail`).
fn lease_cas(detail: &str, at_ms: i64, log: &mut Vec<LeaseCas>) {
    let op_after = |text: &str, marker: &str| -> Vec<u64> {
        (text.match_indices(marker))
            .filter_map(|(at, _)| {
                let rest = &text[at + marker.len()..];
                rest[..rest.find(|c: char| !c.is_ascii_digit())?]
                    .parse()
                    .ok()
            })
            .collect()
    };
    let (event, effects) = detail.split_once(" => ").unwrap_or((detail, ""));
    for op in op_after(event, "NodeLeaseCasCompleted { op: ") {
        let result = (event.split_once("result: ")).map_or("", |(_, rest)| rest);
        let outcome = if let Some(rest) = result.strip_prefix("Ok(Applied { etag: \"") {
            format!("applied {}", rest.split('"').next().unwrap_or_default())
        } else if result.starts_with("Ok(Rejected") {
            "rejected".into()
        } else if result.starts_with("Err(Definite") {
            "not-committed".into()
        } else {
            "ambiguous".into()
        };
        if let Some(cas) = log.iter_mut().rev().find(|cas| cas.op == op) {
            cas.completed_ms = Some(at_ms);
            cas.outcome = Some(outcome);
        }
    }
    for op in op_after(effects, "CasNodeLease { op: ") {
        log.push(LeaseCas {
            op,
            issued_ms: at_ms,
            completed_ms: None,
            outcome: None,
        });
    }
}

/// What one process's core did, as its audit facts say: its coverage,
/// its handoffs, the runtimes it starts and, in the run's `history`, every
/// event it applied.
#[derive(Clone)]
pub(super) struct CoreView {
    /// The node, and its process by incarnation (`n0#2`).
    pub(super) node: String,
    pub(super) process: String,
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
            }),
            Fact::Applied(applied) => {
                self.tally.lock().unwrap().observe(applied);
                if applied.detail.contains("NodeLease") {
                    lease_cas(&applied.detail, at_ms, &mut self.leases.lock().unwrap());
                }
                const CANCEL: &str = "CancelCellActivity { cell: \"";
                for (at, _) in applied.detail.match_indices(CANCEL) {
                    let rest = &applied.detail[at + CANCEL.len()..];
                    // Within a drain's grace the core cancels a cell's
                    // sockets alone, with no request: that cuts no work.
                    let cut = |rest: &str| !rest.starts_with(", requests: [],");
                    if let Some((cell, _)) = rest.split_once('"').filter(|(_, r)| cut(r)) {
                        (self.cancels.lock().unwrap()).push((cell.to_string(), at_ms));
                    }
                }
                const STOP: &str = "StopRuntime { op: ";
                for (at, _) in applied.detail.match_indices(STOP) {
                    let rest = &applied.detail[at + STOP.len()..];
                    let field = |name: &str| {
                        let (_, value) = rest.split_once(name)?;
                        Some(value.split([',', '"']).next()?.trim().to_string())
                    };
                    let cell = (rest.split_once("cell: \""))
                        .and_then(|(_, rest)| rest.split_once('"'))
                        .map(|(cell, _)| cell.to_string());
                    let epoch = field("epoch: ").and_then(|epoch| epoch.parse().ok());
                    let reset = field("cause: ").is_some_and(|cause| cause == "Reset");
                    if let (Some(cell), Some(epoch), true) = (cell, epoch, reset) {
                        self.resets.lock().unwrap().push((cell, epoch));
                    }
                }
                (self.history.lock().unwrap()).push(format!("{}: {}", self.node, applied.detail));
            }
            _ => {}
        }
    }
}
