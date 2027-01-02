//! The alarms' properties: a handler's commit and its call go out once,
//! on time, and every alarm stays discoverable through its wake entry.

use celld_logic::Epoch;

use super::{Checker, Watched};
use crate::WriteId;

impl Checker {
    /// The output gate proved alarm handler `who`'s commit `write`: through
    /// the fleet, or through the bucket and an ownership read.
    pub fn handler_commit_proven(
        &mut self,
        who: &str,
        cell: &str,
        epoch: Epoch,
        write: WriteId,
        fleet: bool,
    ) {
        self.handler_proven.insert((cell.to_string(), epoch, write));
        if fleet && !self.held(cell, epoch).contains(&write) {
            let key = (who.to_string(), cell.to_string(), epoch, write);
            self.fleet_acked.insert(key);
        }
    }

    /// Watched: **an acknowledged alarm stays discoverable.** Cleanup
    /// deletes only older installations or a proven consumed one, and
    /// retires an armed one only behind a confirmed replacement
    /// (`docs/guarantees.md`). So whenever the alarm a restore would load
    /// was set by a write whose handler answered its client, a wake entry
    /// due by its time stands in the bucket.
    pub fn alarm_undiscoverable(&mut self, t: u64, cell: &str, write: WriteId, at_ms: i64) {
        self.watch(
            t,
            Watched::AlarmUndiscoverable,
            format!("{cell} {write}"),
            format!(
                "{cell}'s durable alarm at {at_ms}, set by acknowledged write {write}, has no \
                 wake entry due by then"
            ),
        );
    }

    /// **An acknowledged alarm outlives its process.** The arm gate holds a
    /// response until a wake entry covers the alarm (README), so when a
    /// process dies, every alarm whose handler answered its client must have
    /// a wake entry due by its time. Its `fetch()`es are not held, as in
    /// production, so a third party may learn of the alarm sooner.
    pub fn died_uncovered(&mut self, t: u64, who: &str, cell: &str, write: WriteId) {
        self.violation(
            t,
            "crash-uncovered-alarm",
            format!(
                "{who} died holding {cell}'s alarm, set by acknowledged write {write}, with no \
                 wake entry due by then"
            ),
        );
    }

    /// Watched: **alarms survive the fleet.** After the audit's full
    /// restart, the fresh node must still fire every overdue durable alarm:
    /// the waker wakes cells whose owner has stopped (README).
    pub fn audit_alarm_unfired(&mut self, t: u64, cell: &str, overdue_ms: i64) {
        self.watch(
            t,
            Watched::AuditAlarmNotFired,
            cell.to_string(),
            format!("{cell}'s durable alarm is still armed {overdue_ms} ms after it came due"),
        );
    }

    /// Watched: **an alarm fires only when due.** The core asks for a
    /// handler only when the database it fires on holds an armed alarm
    /// due by the node's own clock. `detail` says what the database held.
    pub fn alarm_not_due(&mut self, t: u64, who: &str, cell: &str, epoch: Epoch, detail: String) {
        self.watch(
            t,
            Watched::AlarmNotDue,
            format!("{who} {cell} {epoch}"),
            format!("{who} fired {cell}'s alarm at epoch {epoch}, but {detail}"),
        );
    }

    /// Watched: **an alarm's call goes out once across the fleet.** An
    /// alarm handler's call to a third party leaves only once the commit
    /// that consumed the alarm is durable, and every later restore loads
    /// that consumption, so no other run of a handler for the same
    /// installation (set by `set_by`) can release one: not on this node,
    /// and not on the node that takes the cell over. A declared loss that
    /// forgives the consuming commit forgives the repeat too.
    pub fn alarm_call_released(
        &mut self,
        t: u64,
        who: &str,
        cell: &str,
        set_by: WriteId,
        commit: WriteId,
    ) {
        let key = (cell.to_string(), set_by);
        let (first, by) = (self.alarm_calls)
            .entry(key)
            .or_insert_with(|| (commit, who.to_string()))
            .clone();
        if first != commit {
            self.watch(
                t,
                Watched::AlarmCallRepeated,
                format!("{cell} {set_by}"),
                format!(
                    "{who} released a call of {cell}'s alarm set by {set_by}, consumed by \
                     {commit}, after {by} released one consumed by {first}"
                ),
            );
        }
    }

    /// The bucket took a wake entry for `cell` due at `at_ms`.
    pub fn wake_landed(&mut self, cell: &str, at_ms: i64) {
        self.wakes.insert((cell.to_string(), at_ms));
    }

    /// Whether the bucket ever took a wake entry for `cell` due at `at_ms`.
    pub fn wake_ever_landed(&self, cell: &str, at_ms: i64) -> bool {
        self.wakes.contains(&(cell.to_string(), at_ms))
    }

    /// Whether the output gate proved an alarm handler's commit `write`.
    pub fn handler_proved(&self, cell: &str, write: WriteId) -> bool {
        (self.handler_proven.iter()).any(|(c, _, w)| c == cell && *w == write)
    }

    /// Watched: **a handler's re-arm stays discoverable**, as an
    /// acknowledged alarm does (`alarm-undiscoverable`, and
    /// `crash-uncovered-alarm` at a death): the core settles a proven
    /// re-arm as durable, so cleanup may retire its entries no more than a
    /// client's. `dying` names the process whose death left it uncovered.
    /// Unlike a client's, a re-arm's arm gate tells nobody when its entry
    /// write fails, so while its owner lives only an entry that landed and
    /// went counts.
    pub fn rearm_undiscoverable(
        &mut self,
        t: u64,
        dying: Option<&str>,
        cell: &str,
        write: WriteId,
        at_ms: i64,
    ) {
        let at = dying.map_or(String::new(), |who| format!(" as {who} dies"));
        self.watch(
            t,
            Watched::RearmUndiscoverable,
            format!("{cell} {write}"),
            format!(
                "{cell}'s durable alarm at {at_ms}, re-armed by proven handler write {write}, \
                 has no wake entry due by then{at}"
            ),
        );
    }

    /// **Every durable alarm fires.** Once faults heal, an alarm the bucket
    /// holds is fired and consumed soon after it comes due.
    pub fn alarm_unfired(&mut self, t: u64, cell: &str, overdue_ms: i64) {
        self.violation(
            t,
            "alarm-not-fired",
            format!("{cell}'s durable alarm is still armed {overdue_ms} ms after it came due"),
        );
    }
}
