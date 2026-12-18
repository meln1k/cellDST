//! The decisions of a node's graceful stop that do not depend on how it
//! serves while it stops: its deadlines, the fleet's drain token, when the
//! admitted requests count as drained, when the core may release its cells,
//! and how long a drain that makes progress may run. `main` drives a
//! [`ShutdownDrain`] from its shutdown loop, beside its listeners and
//! dispatch queues; the simulated node drives the same one.
//!
//! Every time here is on the domain's monotonic clock (`asyncrt::mono_ms`).

use crate::actor::{AppHandle, DrainStatus};
use crate::asyncrt;
use crate::drain_token::{self, Hold, Outcome};
use crate::env_vars::ShutdownTiming;
use crate::ownership_store::BucketOwnership;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Who claims the fleet's drain token, through which ownership store.
pub struct TokenClaim {
    pub ownership: Arc<BucketOwnership>,
    pub node: String,
}

/// One graceful stop, from the stop signal to its exit.
pub struct ShutdownDrain {
    started_ms: u64,
    process_deadline_ms: u64,
    /// The process deadline less the reserve for the token's release.
    handoff_deadline_ms: u64,
    stall_window_ms: u64,
    grace_ms: u64,
    wait_ms: u64,
    claim: Option<TokenClaim>,
    slot: Arc<Mutex<Option<Outcome>>>,
    hold: Option<Hold>,
    token_lost: bool,
    admitted: Option<bool>,
    pre_drain_deadline_ms: u64,
    grace_end_ms: u64,
    stall_deadline_ms: u64,
    handed_off: u64,
}

impl ShutdownDrain {
    /// A stop that starts now under `timing`. A handoff passes `claim` to
    /// serialize donors on the drain token; a preserve stop or a node
    /// without a fleet bucket passes `None`.
    pub fn new(timing: &ShutdownTiming, claim: Option<TokenClaim>) -> Self {
        let started_ms = asyncrt::mono_ms();
        let process_deadline_ms = started_ms + timing.total_ms;
        let claim = claim.filter(|_| timing.drain_token_wait_ms > 0);
        // A donor normally spends its complete budget making safe handoff
        // progress. Reserve at most one second, and never more than ten
        // percent of a short configured budget, for the token CAS.
        // Otherwise a deadline-cut donor leaves the replacement behind the
        // 120-second token TTL and turns serialization into artificial
        // rollout recovery.
        let reserve_ms = if claim.is_some() {
            (timing.total_ms / 10).min(1_000)
        } else {
            0
        };
        let handoff_deadline_ms = process_deadline_ms - reserve_ms;
        Self {
            started_ms,
            process_deadline_ms,
            handoff_deadline_ms,
            stall_window_ms: timing.drain_no_progress_ms,
            grace_ms: timing.drain_grace_ms,
            wait_ms: timing.drain_token_wait_ms,
            claim,
            slot: Arc::default(),
            hold: None,
            token_lost: false,
            admitted: None,
            pre_drain_deadline_ms: handoff_deadline_ms,
            grace_end_ms: started_ms,
            stall_deadline_ms: handoff_deadline_ms,
            handed_off: 0,
        }
    }

    pub fn started_ms(&self) -> u64 {
        self.started_ms
    }

    pub fn process_deadline_ms(&self) -> u64 {
        self.process_deadline_ms
    }

    pub fn handoff_deadline_ms(&self) -> u64 {
        self.handoff_deadline_ms
    }

    /// A handoff begins: claim the drain token beside the admitted-request
    /// drain, so simultaneous stop signals hand off one node at a time. A
    /// waiting donor keeps serving peers and refuses new handoffs because it
    /// is already draining. The wait has its own bound inside the task; the
    /// pre-drain deadline never covers it.
    pub fn claim_token(&mut self) {
        let now = asyncrt::mono_ms();
        self.pre_drain_deadline_ms = (now + self.stall_window_ms).min(self.handoff_deadline_ms);
        let Some(claim) = &self.claim else {
            *self.slot.lock().expect("drain token slot") = Some(Outcome::Disabled);
            return;
        };
        let (ownership, node, slot) = (
            claim.ownership.clone(),
            claim.node.clone(),
            self.slot.clone(),
        );
        let wait = Duration::from_millis(
            self.wait_ms
                .min(self.handoff_deadline_ms.saturating_sub(now)),
        );
        asyncrt::spawn(async move {
            let now_ms = crate::ownership_store::now_ms();
            let restoration_baseline = match ownership.read_capacity_peers().await {
                Ok(peers) => {
                    let mut baseline = peers
                        .into_iter()
                        .filter(|peer| peer.expires_ms > now_ms)
                        .map(|peer| celld_logic::drain::RestorationBaseline {
                            node: peer.node,
                            restoring: peer.restoring,
                        })
                        .collect::<Vec<_>>();
                    baseline.sort_by(|left, right| left.node.cmp(&right.node));
                    baseline
                }
                Err(error) => {
                    tracing::warn!(
                        event = "drain_restoration_baseline_unavailable",
                        %error,
                        "the donor could not snapshot the pre-drain restore baseline"
                    );
                    Vec::new()
                }
            };
            tracing::info!(
                event = "drain_restoration_baseline",
                nodes = restoration_baseline.len(),
                maximum = restoration_baseline
                    .iter()
                    .map(|baseline| baseline.restoring)
                    .max()
                    .unwrap_or(0),
                "captured the pre-drain restore baseline"
            );
            let outcome = drain_token::acquire(
                &ownership.bucket_client(),
                &node,
                wait,
                restoration_baseline,
            )
            .await;
            *slot.lock().expect("drain token slot") = Some(outcome);
        })
        .detach();
    }

    /// Whether the pre-drain is over, with `public_in_flight` requests still
    /// admitted: `Some(true)` once they finished and the token is settled,
    /// `Some(false)` when a deadline cut them off.
    pub fn pre_drained(&mut self, public_in_flight: usize) -> Option<bool> {
        if self.admitted.is_none() && public_in_flight == 0 {
            self.admitted = Some(true);
        }
        let now = asyncrt::mono_ms();
        let token_ready = self.slot.lock().expect("drain token slot").is_some();
        match self.admitted {
            Some(admitted) if token_ready => return Some(admitted),
            _ if now >= self.handoff_deadline_ms => return Some(false),
            None if now >= self.pre_drain_deadline_ms => self.admitted = Some(false),
            _ => {}
        }
        None
    }

    /// When [`Self::pre_drained`] can next change on its own.
    pub fn pre_drain_wake_ms(&self) -> u64 {
        match self.admitted {
            None => self.pre_drain_deadline_ms,
            Some(_) => self.handoff_deadline_ms,
        }
    }

    /// The pre-drain ended, with its admitted requests drained or not:
    /// take the token, and decide whether the core releases its cells.
    /// Returns the grace the core's `ReleaseAll` gets, or `None` when the
    /// node exits without a handoff.
    ///
    /// A public request still open after the window waits, most often, on
    /// a Durable Object call that has pinned its cell. With a grace the
    /// handoff lets such a call finish, so it starts anyway; without one it
    /// would cut the call. The grace counts from the stop signal, so a
    /// pre-drain that ran long has already spent part of it.
    pub fn hand_off(&mut self, admitted_drained: bool) -> Option<u64> {
        self.hold = match self.slot.lock().expect("drain token slot").take() {
            Some(Outcome::Acquired(hold)) => Some(hold),
            _ => None,
        };
        let now = asyncrt::mono_ms();
        let release = admitted_drained || (self.grace_ms > 0 && now < self.handoff_deadline_ms);
        let grace_end = self.started_ms + self.grace_ms;
        let grace = release.then(|| grace_end.saturating_sub(now));
        self.start_stall_window(grace_end);
        grace
    }

    /// A preserve stop begins: it has no grace before its stall window.
    pub fn preserve(&mut self) {
        self.start_stall_window(asyncrt::mono_ms());
    }

    /// The stall window starts only once the grace is over.
    fn start_stall_window(&mut self, grace_end_ms: u64) {
        self.grace_end_ms = grace_end_ms.max(asyncrt::mono_ms());
        self.stall_deadline_ms =
            (self.grace_end_ms + self.stall_window_ms).min(self.handoff_deadline_ms);
    }

    /// The core's drain status, unless the core does not answer within
    /// 50 ms or the handoff deadline. The actor can be busy driving an
    /// immediate-effect failure loop, so a status request is not itself
    /// allowed to bypass the drain deadline.
    pub async fn status(&self, app: &AppHandle) -> Option<DrainStatus> {
        asyncrt::timeout_at(
            self.handoff_deadline_ms,
            asyncrt::timeout(Duration::from_millis(50), app.drain_status()),
        )
        .await
        .ok()
        .and_then(Result::ok)
    }

    /// Note a handoff's `status`: progress extends the stall deadline, but
    /// never the handoff deadline.
    pub fn progressed(&mut self, status: Option<DrainStatus>) {
        if let Some(status) = status.filter(|status| status.handed_off > self.handed_off) {
            self.handed_off = status.handed_off;
            self.stall_deadline_ms = (asyncrt::mono_ms().max(self.grace_end_ms)
                + self.stall_window_ms)
                .min(self.handoff_deadline_ms);
        }
    }

    pub fn handed_off(&self) -> u64 {
        self.handed_off
    }

    pub fn stall_deadline_ms(&self) -> u64 {
        self.stall_deadline_ms
    }

    /// Renew the token when it is due: a drain that makes progress can
    /// outlive the token TTL, so the holder renews and only a dead holder
    /// lets the token lapse. `false` when the handoff deadline cut the
    /// renewal; a token another donor took over is dropped, and the drain
    /// goes on without it.
    pub async fn renew_token(&mut self) -> bool {
        let (Some(claim), Some(hold)) = (&self.claim, self.hold.as_mut()) else {
            return true;
        };
        if !drain_token::renew_due(hold, crate::ownership_store::now_ms()) {
            return true;
        }
        if asyncrt::mono_ms() >= self.handoff_deadline_ms {
            return false;
        }
        let bucket = claim.ownership.bucket_client();
        let renewed = asyncrt::timeout_at(
            self.handoff_deadline_ms,
            drain_token::renew(&bucket, &claim.node, hold),
        );
        match renewed.await {
            Err(_) => false,
            Ok(true) => true,
            Ok(false) => {
                self.hold = None;
                self.token_lost = true;
                true
            }
        }
    }

    /// Release the token whether or not the drain completed: the process is
    /// about to exit either way, and the next donor must not wait out the
    /// TTL. `false` when the process deadline skipped or cut the release.
    pub async fn release_token(&mut self) -> bool {
        let (Some(claim), Some(hold)) = (&self.claim, self.hold.take()) else {
            return true;
        };
        let bucket = claim.ownership.bucket_client();
        asyncrt::mono_ms() < self.process_deadline_ms
            && asyncrt::timeout_at(
                self.process_deadline_ms,
                drain_token::release(&bucket, &claim.node, hold),
            )
            .await
            .is_ok()
    }

    /// What became of the token: `acquired` while held, `lost` to another
    /// donor, or `bypassed`.
    pub fn token(&self) -> &'static str {
        match (&self.hold, self.token_lost) {
            (Some(_), _) => "acquired",
            (None, true) => "lost",
            (None, false) => "bypassed",
        }
    }
}
