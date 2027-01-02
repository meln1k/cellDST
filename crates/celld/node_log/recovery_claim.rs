// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! A recovery's claim on a dead session's log: taking it, beating its
//! heartbeat while the gather runs, confirming it before a loss record, and
//! releasing it after a sweep refuses to seal. The decisions are
//! `log_tier`'s; this module only carries them out against the bucket.

use super::{
    mono_ms, read_record, write_dead_record, FoldedRead, NodeLogManager, RecoverMode,
    RECOVERY_CLAIM_POLL, RECOVERY_CLAIM_TTL, RECOVERY_HEARTBEAT, RECOVERY_WAIT_REPORT,
};
use crate::plant::{self, Plant};
use celld_logic::log_tier::{self, ClaimStep, LogState};
use tracing::{info, warn};

/// The claimant's heartbeat while it gathers, beaten cooperatively at each
/// step of the gather and the upload. A cooperative beat cannot race the
/// seal, and it is deterministic under the simulated clock.
pub(super) struct ClaimBeat {
    last_mono_ms: u64,
}

impl ClaimBeat {
    pub(super) fn new() -> Self {
        Self {
            last_mono_ms: mono_ms(),
        }
    }
}

/// Where a pass stands after its claim step.
pub(super) enum Claimed {
    /// This node holds the claim, with a fresh heartbeat: recover.
    Held,
    /// Nothing to do: the log is sealed, or a sweep found another node on it.
    Done,
    /// The record changed under the pass: read it again.
    Retry,
}

impl NodeLogManager {
    /// A pass's claim step on the record it just read (`log_tier::claim_step`).
    /// A boot waits behind another node's live claim until the log seals or
    /// the claim goes stale; a sweep leaves it alone.
    pub(super) async fn claim(
        &self,
        dead: &str,
        mode: RecoverMode,
        folded: &FoldedRead,
        now_ms: u64,
    ) -> anyhow::Result<Claimed> {
        let stale_after_ms = RECOVERY_CLAIM_TTL.as_millis() as u64;
        match log_tier::claim_step(&folded.record, &self.node, now_ms, stale_after_ms) {
            ClaimStep::Sealed => Ok(Claimed::Done),
            ClaimStep::Write { .. }
                if plant::on(Plant::StaleRecoveryClaim)
                    && log_tier::recovery_claimed_by(&folded.record, &self.node) =>
            {
                Ok(Claimed::Held)
            }
            ClaimStep::Write { record, took_over } => {
                if let Some(stale) = took_over {
                    warn!(
                        dead,
                        stale_claimant = stale,
                        "taking over a stale recovery claim"
                    );
                }
                let written = write_dead_record(
                    &self.bucket,
                    dead,
                    &folded.wire,
                    &record,
                    folded.may_have_fleet_acks,
                    &folded.token,
                )
                .await?;
                Ok(match written {
                    Some(_) => Claimed::Held,
                    None => Claimed::Retry,
                })
            }
            ClaimStep::WaitBehind(claimant) if mode == RecoverMode::Sweep => {
                info!(dead, claimant, "another node is recovering this log");
                Ok(Claimed::Done)
            }
            ClaimStep::WaitBehind(claimant) => self.wait_behind(dead, &claimant).await,
        }
    }

    /// The Open -> Recovering CAS elects one reader, and its heartbeat is
    /// the proof it is still reading. A boot cannot go on without the seal,
    /// so it waits until the log seals or the heartbeat goes stale.
    async fn wait_behind(&self, dead: &str, claimant: &str) -> anyhow::Result<Claimed> {
        let stale_after_ms = RECOVERY_CLAIM_TTL.as_millis() as u64;
        let waited_from = mono_ms();
        let mut reported = waited_from;
        loop {
            crate::asyncrt::sleep(RECOVERY_CLAIM_POLL).await;
            let Some(current) = read_record(&self.bucket, dead).await? else {
                return Ok(Claimed::Done);
            };
            let now = crate::ownership_store::now_ms();
            if current.record.state == LogState::Sealed {
                return Ok(Claimed::Done);
            }
            if !log_tier::recovery_claim_live(&current.record, now, stale_after_ms) {
                return Ok(Claimed::Retry);
            }
            if mono_ms().saturating_sub(reported) >= RECOVERY_WAIT_REPORT.as_millis() as u64 {
                reported = mono_ms();
                info!(
                    dead,
                    claimant,
                    waited_ms = mono_ms().saturating_sub(waited_from),
                    "waiting behind another node's live recovery"
                );
            }
        }
    }

    /// Refresh the claim's heartbeat once `RECOVERY_HEARTBEAT` has passed.
    /// An error means another node took the claim over because this one
    /// looked stale; the gather stops and the caller re-resolves.
    pub(super) async fn beat_claim(&self, dead: &str, beat: &mut ClaimBeat) -> anyhow::Result<()> {
        if mono_ms().saturating_sub(beat.last_mono_ms) < RECOVERY_HEARTBEAT.as_millis() as u64 {
            return Ok(());
        }
        // A lost CAS is a concurrent record write, not a lost claim; the
        // next beat re-reads and refreshes again.
        self.stamp_claim(dead).await?;
        beat.last_mono_ms = mono_ms();
        Ok(())
    }

    /// One heartbeat: re-read the record and, while the claim is still this
    /// node's, CAS a fresh heartbeat into it. `Ok(false)` when the CAS lost
    /// to a concurrent record write; an error when the claim is gone,
    /// including when the record itself is.
    async fn stamp_claim(&self, dead: &str) -> anyhow::Result<bool> {
        let Some(folded) = read_record(&self.bucket, dead).await? else {
            anyhow::bail!("node-log recovery for {dead}: the log record is gone");
        };
        let now = crate::ownership_store::now_ms();
        let Some(refreshed) = log_tier::refresh_recovery(&folded.record, &self.node, now) else {
            anyhow::bail!("node-log recovery for {dead} was taken over by another node");
        };
        Ok(write_dead_record(
            &self.bucket,
            dead,
            &folded.wire,
            &refreshed,
            folded.may_have_fleet_acks,
            &folded.token,
        )
        .await?
        .is_some())
    }

    /// Land a fresh heartbeat before a write the claim guards. The periodic
    /// beat may be up to a heartbeat old, and a pass that resumed an old
    /// claim may not have beaten at all, so another node can have taken the
    /// log over since: a loss declared then would contradict the new
    /// claimant's recovery. This narrows that window; it does not close it.
    /// A pause or a wall-clock step longer than `RECOVERY_CLAIM_TTL` between
    /// this stamp and the loss record can still race a takeover.
    pub(super) async fn confirm_claim(
        &self,
        dead: &str,
        beat: &mut ClaimBeat,
    ) -> anyhow::Result<()> {
        if plant::on(Plant::StaleRecoveryClaim) {
            return Ok(());
        }
        for _ in 0..3 {
            if self.stamp_claim(dead).await? {
                beat.last_mono_ms = mono_ms();
                return Ok(());
            }
        }
        anyhow::bail!("node-log recovery for {dead}: could not confirm the claim")
    }

    /// Give up this node's claim after a pass that refused to seal, so a
    /// node waiting behind it, or one that can reach the members, takes
    /// over at once. Best effort: a claim left
    /// in place still goes stale after `RECOVERY_CLAIM_TTL`.
    pub(super) async fn release_claim(&self, dead: &str) {
        if plant::on(Plant::StaleRecoveryClaim) {
            return;
        }
        let released = async {
            let Some(folded) = read_record(&self.bucket, dead).await? else {
                return anyhow::Ok(());
            };
            let Some(released) = log_tier::release_recovery(&folded.record, &self.node) else {
                return Ok(());
            };
            write_dead_record(
                &self.bucket,
                dead,
                &folded.wire,
                &released,
                folded.may_have_fleet_acks,
                &folded.token,
            )
            .await?;
            Ok(())
        }
        .await;
        if let Err(error) = released {
            warn!(dead, %error, "could not release the node-log recovery claim");
        }
    }
}
