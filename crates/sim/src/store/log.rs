//! Node logs' state in the lease bodies: seals and recovery claims.

use std::collections::BTreeSet;

use celld_logic::log_tier::{self, ClaimStep, LogRecord, LogState};

use super::Store;

/// What a recovery's claim step found.
#[derive(Debug, PartialEq, Eq)]
pub enum Claim {
    /// The log is sealed, or the lease no longer names the session.
    Done,
    /// This node holds the claim now: it held it already, or claimed an
    /// open log.
    Held,
    /// This node took over the stale claim of the node named.
    TookOver(String),
    /// Another node holds a live claim.
    Live(String),
}
impl Store {
    /// Recovery, or a graceful shutdown, seals the log folded into `node`'s
    /// lease body, if the lease still names session `generation`. A write
    /// like any other: the etag moves, so the session's own next renewal
    /// fails. Returns whether it sealed.
    pub fn seal_log(&mut self, node: &str, generation: &str) -> bool {
        let etag = self.etag();
        let Some((record, current, _)) = self.leases.get_mut(node) else {
            return false;
        };
        if record.generation != generation {
            return false;
        }
        record.log_state = Some(LogState::Sealed);
        *current = etag;
        self.claims.remove(node);
        true
    }

    /// `recover_serial`'s first step on `node`'s lease body, if it still
    /// names session `generation` (`log_tier::claim_step`): claim the
    /// recovery, stamp a claim this node already holds, or take over one
    /// whose heartbeat is older than `stale_ms` by `now_ms`. Every write
    /// moves the etag, so it fences the session's own renewals too.
    pub fn claim_recovery(
        &mut self,
        node: &str,
        generation: &str,
        claimant: &str,
        now_ms: u64,
        stale_ms: u64,
    ) -> Claim {
        let Some(record) = self.log_record(node, generation) else {
            return Claim::Done;
        };
        match log_tier::claim_step(&record, claimant, now_ms, stale_ms) {
            ClaimStep::Sealed => Claim::Done,
            ClaimStep::WaitBehind(claimant) => Claim::Live(claimant),
            ClaimStep::Write { record, took_over } => {
                self.write_log_record(node, &record);
                match took_over {
                    Some(stale) => Claim::TookOver(stale),
                    None => Claim::Held,
                }
            }
        }
    }

    /// The claimant's heartbeat (`beat_claim`). False when the claim is no
    /// longer `claimant`'s: another node took it over, or the log sealed.
    pub fn beat_recovery(
        &mut self,
        node: &str,
        generation: &str,
        claimant: &str,
        now_ms: u64,
    ) -> bool {
        let Some(record) = self.log_record(node, generation) else {
            return true;
        };
        match log_tier::refresh_recovery(&record, claimant, now_ms) {
            Some(refreshed) => {
                self.write_log_record(node, &refreshed);
                true
            }
            None => false,
        }
    }

    /// Recovery's last step: seal the log, only while `claimant` still holds
    /// the claim. Ok when it sealed, or the log was sealed or replaced
    /// already; an error when another node took the claim over.
    pub fn finish_recovery(
        &mut self,
        node: &str,
        generation: &str,
        claimant: &str,
    ) -> Result<(), ()> {
        let Some(record) = self.log_record(node, generation) else {
            return Ok(());
        };
        if record.state == LogState::Sealed {
            return Ok(());
        }
        if !log_tier::recovery_claimed_by(&record, claimant) {
            return Err(());
        }
        let done = log_tier::finish_recovery(&record, 0).expect("a recovering log seals");
        self.write_log_record(node, &done);
        Ok(())
    }

    /// The log fields of `node`'s lease body as `log_tier` reads them, while
    /// the lease names session `generation` and has a log. The sim carries
    /// no epoch, ensemble or tiered offset in the record.
    fn log_record(&self, node: &str, generation: &str) -> Option<LogRecord> {
        let (lease, _, _) = self.leases.get(node)?;
        if lease.generation != generation {
            return None;
        }
        let claim = self.claims.get(node);
        Some(LogRecord {
            epoch: 0,
            ensemble: BTreeSet::new(),
            tiered: 0,
            state: lease.log_state?,
            claimant: claim.map(|(claimant, _)| claimant.clone()),
            claimed_ms: claim.map(|(_, at)| *at),
        })
    }

    fn write_log_record(&mut self, node: &str, record: &LogRecord) {
        let etag = self.etag();
        let (lease, current, _) = self.leases.get_mut(node).expect("read just now");
        lease.log_state = Some(record.state);
        *current = etag;
        match (&record.claimant, record.claimed_ms) {
            (Some(claimant), Some(at)) => {
                self.claims.insert(node.to_string(), (claimant.clone(), at));
            }
            _ => {
                self.claims.remove(node);
            }
        }
    }
}
