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
    /// The core took an eviction back (`RuntimeStopCancelled`) and put the
    /// cell into service again at the epoch it already held.
    pub(super) resumed: bool,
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
}

impl CoreView {
    /// Apply one fact the core emitted at `at_ms` on the world's wall clock.
    pub(super) fn apply(&self, fact: &Fact, at_ms: i64) {
        self.handoffs.lock().unwrap().observe(fact, at_ms);
        match fact {
            Fact::StartRuntime {
                cell,
                epoch,
                resumed,
            } => self.started.lock().unwrap().push(Started {
                cell: cell.clone(),
                epoch: *epoch,
                resumed: *resumed,
            }),
            Fact::Applied(applied) => {
                self.tally.lock().unwrap().observe(applied);
                (self.history.lock().unwrap()).push(format!("{}: {}", self.node, applied.detail));
            }
            _ => {}
        }
    }
}
