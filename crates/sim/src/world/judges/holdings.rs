//! What a core holds against what the bucket records, and how many idle
//! entries it keeps (`held-cell-unrecorded`, `recorded-cell-unheld`, `idle-
//! entries-unbounded`).

use std::collections::BTreeMap;

use celld_logic::Phase;

use super::super::World;
use crate::checks::Watched;

/// How long a request that reached a process counts toward the idle
/// entries it may keep (`judge_idle_entries`).
const IDLE_WINDOW_MS: u64 = 10_000;

/// How many load samples a holding may disagree with the bucket before it
/// counts (`judge_holdings`).
const HOLDING_SAMPLES: u32 = 3;

impl World {
    /// Watched: **a cell the core holds is named by its record.** An
    /// authoritative core holds a cell resident or dormant at epoch E only
    /// while the bucket's record names (this node, E); and, once the fleet
    /// is quiet, a record naming this node at E is held here. A cell with an
    /// operation in flight is mid-transition, and a lost record is the
    /// lost-record fault's; a mismatch counts only once it lasts
    /// `HOLDING_SAMPLES` load samples.
    pub(in crate::world) fn judge_holdings(&mut self, node: usize) {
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

    /// Watched: **idle cell entries are bounded by live work**
    /// (`idle-entries-unbounded`): once the fleet settles, a core keeps no
    /// more idle entries (`State::idle_cells`) than the workload's hot cells
    /// and the cells a request reached it for in the last
    /// `IDLE_WINDOW_MS`. A fenced core is excused.
    pub(in crate::world) fn judge_idle_entries(&mut self, node: usize) {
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
}
