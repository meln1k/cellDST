//! Wake entries, each cell's retirement certificate and the waker role
//! (`wake/`).

use std::collections::{BTreeMap, BTreeSet};

use celld_logic::wake::{scan_opens, waker_may_claim, AlarmSnapshot, PublicationId, Retirement};

use super::Store;
use crate::Mutation;

impl Store {
    /// `WakeFlusher::publish`: write the wake entry of an armed alarm.
    pub fn publish_wake(&mut self, cell: &str, alarm: AlarmSnapshot) {
        if let (Some(at_ms), Some(source)) = (alarm.at_ms(), alarm.source()) {
            if self.mutation != Some(Mutation::LostWakeEntry) {
                self.wake.insert((cell.to_string(), source.id), at_ms);
            }
        }
    }

    /// `publish_retirement`: raise the cell's certificate to `retirement`
    /// unless it is already newer. The entries it retires stay until a
    /// delete removes them.
    pub fn retire_wake(&mut self, cell: &str, retirement: Retirement) {
        let certificate = self
            .retirements
            .entry(cell.to_string())
            .or_insert(retirement);
        if certificate.id < retirement.id {
            *certificate = retirement;
        }
    }

    /// The cell's retirement certificate, `wake/retired/<cell>.json`.
    pub fn retirement(&self, cell: &str) -> Option<Retirement> {
        self.retirements.get(cell).copied()
    }

    /// Delete every wake entry of `cell` its certificate retires.
    pub fn delete_retired(&mut self, cell: &str) {
        if let Some(certificate) = self.retirement(cell) {
            self.wake
                .retain(|(c, id), _| c != cell || !certificate.retires(*id));
        }
    }

    /// Delete one wake entry.
    pub fn delete_wake(&mut self, cell: &str, id: PublicationId) {
        self.wake.remove(&(cell.to_string(), id));
    }

    /// Every wake entry, by cell: its installation and the minute it is
    /// filed under.
    pub fn wake_entries(&self) -> BTreeMap<String, Vec<(PublicationId, i64)>> {
        let mut cells: BTreeMap<String, Vec<(PublicationId, i64)>> = BTreeMap::new();
        for ((cell, id), at_ms) in &self.wake {
            let minute_ms = at_ms.div_euclid(60_000) * 60_000;
            cells
                .entry(cell.clone())
                .or_default()
                .push((*id, minute_ms));
        }
        cells
    }

    /// `try_hold_waker`: take or renew the waker role, `wake/waker.json`,
    /// unless another node holds it unexpired.
    pub fn try_hold_waker(&mut self, node: &str, now_ms: i64, ttl_ms: i64) -> bool {
        if let Some((holder, expires_ms)) = &self.waker {
            if !waker_may_claim(holder == node, *expires_ms, now_ms) {
                return false;
            }
        }
        self.waker = Some((node.to_string(), now_ms + ttl_ms));
        true
    }

    /// The nodes whose lease has not expired at `now_ms` (`live_nodes`).
    pub fn live_nodes(&self, now_ms: u64) -> BTreeSet<String> {
        (self.leases.iter())
            .filter(|(_, (record, _, _))| record.expires_ms > now_ms)
            .map(|(node, _)| node.clone())
            .collect()
    }

    /// Whether a scan will wake `cell` by `at_ms`: some wake entry for it, of
    /// any installation, is due by then. The woken owner reads the alarm its
    /// database really holds. Only a certificate deletes an entry, and only
    /// once a newer installation is published and durable.
    pub fn wake_covers(&self, cell: &str, at_ms: i64) -> bool {
        self.wake
            .iter()
            .any(|((c, _), due)| c == cell && *due <= at_ms)
    }

    /// `due_scan`: every wake entry a scan at `now_ms` opens, the next scan
    /// `tick_ms` later (`scan_opens`), as (cell, due). Entries are filed by
    /// the minute they fall due in, so one is listed under that minute. Each
    /// cell is listed once, at its earliest minute.
    pub fn wake_due(&self, now_ms: i64, tick_ms: u64) -> Vec<(String, i64)> {
        let mut due: Vec<(String, i64)> = self
            .wake
            .iter()
            .map(|((cell, _), at_ms)| (cell.clone(), at_ms.div_euclid(60_000) * 60_000))
            .filter(|(_, minute_ms)| scan_opens(*minute_ms, now_ms, tick_ms))
            .collect();
        due.sort();
        due.dedup_by(|a, b| a.0 == b.0);
        due
    }
}
