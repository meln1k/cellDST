//! A node's graceful stop, as `main.rs` runs it on SIGTERM (the drain
//! extra), and the judgment of what the stop left behind.

use super::core_view::CoreView;
use super::operator::record_key;
use super::timeline::LeftRecord;
use super::CELLS;
use crate::actor::{AppHandle, DrainStatus};
use crate::asyncrt;
use crate::shutdown_drain::{ShutdownDrain, TokenClaim};
use crate::sim::io::store::SimStore;
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod preserve;

pub(super) use preserve::{preserve_and_seal, Marker, Preserved};

/// The parts of a process that `main.rs` holds through its shutdown.
#[derive(Clone)]
pub(super) struct Shutdown {
    pub(super) bucket: crate::bucket::Bucket,
    pub(super) ownership: Arc<crate::ownership_store::BucketOwnership>,
    /// The durability stack, once the process has recovered its
    /// predecessor's log and started it.
    pub(super) durability: Arc<Mutex<Option<crate::node_log::DurabilityOwner>>>,
    /// The node's drain grace (`Extras::drain_grace_ms`).
    pub(super) drain_grace_ms: u64,
    /// A planted bug (`Mutation::KeepDrainToken`): the stop never releases
    /// the drain token.
    pub(super) keep_token: bool,
    /// A planted bug (`Mutation::GraceFromHandOff`): the grace ends where
    /// the handoff begins, so the core gets none.
    pub(super) grace_from_hand_off: bool,
}

/// What a graceful stop came to.
#[derive(Clone, Debug)]
#[expect(
    dead_code,
    reason = "`Stop::reason` reports every field through `Debug`, and the trace records it"
)]
pub(super) struct Stop {
    /// Whether the core reported every cell handed off before the deadline.
    drained: bool,
    /// Whether the drain reached `ReleaseAll` at all.
    handoff_started: bool,
    handed_off: u64,
    /// `acquired`, `bypassed` or `lost`: what became of the drain token.
    token: &'static str,
    /// Whether the node log sealed before the process deadline.
    sealed: bool,
    /// What the core still held at the end, when it did not drain.
    left: String,
    took_ms: u64,
}

/// When a graceful stop began and ended, on the world's wall clock.
pub(super) struct StopWindow {
    pub(super) sigterm_ms: i64,
    pub(super) exit_ms: i64,
}

impl Stop {
    /// Why the process exited, as its supervisor notes it.
    pub(super) fn reason(&self) -> String {
        format!("stopped gracefully: {self:?}")
    }
}

/// What `main.rs` does on SIGTERM (`ShutdownMode::Handoff`) to the node
/// `name` behind `app`, up to its exit, through the shipped
/// [`ShutdownDrain`]: close public admission, claim the fleet's drain token
/// while the admitted requests finish, tell the core to release every cell,
/// and poll it until nothing is left or the stall and process deadlines cut
/// the drain. Then release the token and seal the node log. Only the loop
/// that drives it is here, without `main`'s listeners, connections and
/// containers.
pub(super) async fn drain_and_seal(app: &AppHandle, shutdown: &Shutdown, name: &str) -> Stop {
    let mut drain = begin(app, shutdown, name);
    drain.claim_token();
    let admitted_drained = loop {
        if let Some(admitted_drained) = drain.pre_drained(app.public_in_flight()) {
            break admitted_drained;
        }
        asyncrt::sleep(Duration::from_millis(5)).await;
    };
    let release = drain.hand_off(admitted_drained);
    let release = release.map(|grace_ms| {
        if shutdown.grace_from_hand_off {
            0
        } else {
            grace_ms
        }
    });
    if let Some(grace_ms) = release {
        let _ = app.tx.send(crate::actor::Message::ReleaseAll { grace_ms });
    }
    let (drained, last) = match release {
        Some(_) => poll_until(&mut drain, app, true, DrainStatus::handed_off_all).await,
        None => (false, None),
    };
    let left = last.map_or_else(String::new, |status| {
        format!(
            "occupied {} activating {} quiescing {} evicting {} releasing {} adopting {}",
            status.occupied,
            status.activating,
            status.quiescing,
            status.evicting,
            status.releasing,
            status.adopting
        )
    });
    let token = drain.token();
    if !shutdown.keep_token {
        drain.release_token().await;
    }
    let mut log = LogStop::take(shutdown, &drain);
    let sealed = log.seal().await.unwrap_or(false);
    log.shutdown_local().await;
    Stop {
        drained,
        handoff_started: release.is_some(),
        handed_off: drain.handed_off(),
        token,
        sealed,
        left,
        took_ms: asyncrt::mono_ms() - drain.started_ms(),
    }
}

/// A stop's drain as SIGTERM begins it: the shipped [`ShutdownDrain`] with
/// the node's claim on the drain token, and public admission closed.
fn begin(app: &AppHandle, shutdown: &Shutdown, name: &str) -> ShutdownDrain {
    let timing = crate::env_vars::shutdown_timing_with_grace_ms(shutdown.drain_grace_ms)
        .expect("the default shutdown timing");
    let drain = ShutdownDrain::new(
        &timing,
        Some(TokenClaim {
            ownership: shutdown.ownership.clone(),
            node: name.to_string(),
        }),
    );
    app.draining
        .store(true, std::sync::atomic::Ordering::SeqCst);
    drain
}

/// Poll the core's drain status every 50 ms, renewing the drain token
/// after each read, until `done` holds of it or the stall deadline passes
/// or the token is lost. `progress` reports each status to the drain
/// first, as a handoff does. Returns whether `done` held, and the last
/// status read before a renewal that held.
async fn poll_until(
    drain: &mut ShutdownDrain,
    app: &AppHandle,
    progress: bool,
    done: impl Fn(&DrainStatus) -> bool,
) -> (bool, Option<DrainStatus>) {
    let mut last = None;
    loop {
        let status = drain.status(app).await;
        if progress {
            drain.progressed(status);
        }
        if !drain.renew_token().await {
            return (false, last);
        }
        if let Some(status) = status {
            last = Some(status);
            if done(&status) {
                return (true, last);
            }
        }
        let (now, stall) = (asyncrt::mono_ms(), drain.stall_deadline_ms());
        if now >= stall {
            return (false, last);
        }
        asyncrt::sleep(Duration::from_millis(50.min(stall - now))).await;
    }
}

/// The node log's part of a stop, within the process deadline: seal it,
/// then shut its local half down, as `main` does.
struct LogStop {
    owner: Option<crate::node_log::DurabilityOwner>,
    deadline_ms: u64,
}

impl LogStop {
    /// The durability stack `shutdown` holds, if the process started one,
    /// with `drain`'s process deadline.
    fn take(shutdown: &Shutdown, drain: &ShutdownDrain) -> Self {
        Self {
            owner: shutdown.durability.lock().unwrap().take(),
            deadline_ms: drain.process_deadline_ms(),
        }
    }

    /// What is left of the process deadline.
    fn remaining(&self) -> Duration {
        Duration::from_millis(self.deadline_ms.saturating_sub(asyncrt::mono_ms()))
    }

    /// Quiesce and seal the log within the deadline, or stop it at once if
    /// none is left. Returns whether it sealed, or `None` without a log.
    async fn seal(&mut self) -> Option<bool> {
        let remaining = self.remaining();
        let owner = self.owner.as_mut()?;
        if remaining.is_zero() {
            owner.stop_local_now();
            return Some(false);
        }
        Some(owner.quiesce_and_seal_within(remaining).await)
    }

    /// Shut the log's local half down within the deadline, or at once if
    /// none is left.
    async fn shutdown_local(self) {
        let remaining = self.remaining();
        let Some(mut owner) = self.owner else {
            return;
        };
        if remaining.is_zero() {
            owner.stop_local_now();
        } else {
            let _ = owner.shutdown_local_within(remaining).await;
        }
    }
}

/// What a graceful stop left behind, judged as the node `name` exits at
/// `now_ms` after `stop`, with its core's `tally` and its `handoffs`.
///
/// - **drain-stalled**: the stop ended before the core had handed every
///   cell off.
/// - **drain-left-record**: the core reported itself drained while an
///   owner record still named the node, so that cell waits for the node
///   to come back or for its lease to run out. It is a
///   **drain-kept-record** when the core holds the cell dormant and
///   says it kept a record on purpose (`Probe::DormantKeptUnfolded`):
///   the node may hold a tail of that cell that no restore here folded,
///   which a peer adopting a released record would lose.
/// - **stop-unsealed**: the drain finished and the node log did not
///   seal within the process deadline.
/// - **drain-token-left**: the stop ended while the fleet's drain token
///   still named the node with a claim live by world time, though no
///   request the node made to the token since its SIGTERM met a bucket
///   fault (whose residue the token's TTL bounds by design). Judged before
///   the others, which a stalled drain hides.
///
/// `at` says when the stop began and ended on the world's wall clock.
/// Also returns each record a drained stop left naming the node, for
/// **drain-left-unserved** (`judge/drain.rs`).
pub(super) fn judge_stop(
    store: &SimStore,
    name: &str,
    stop: &Stop,
    core: &CoreView,
    now_ms: u64,
    at: StopWindow,
) -> (Vec<String>, Vec<LeftRecord>) {
    let reason = stop.reason();
    let StopWindow {
        sigterm_ms,
        exit_ms: wall_ms,
    } = at;
    let mut findings = Vec::new();
    let token = (store.object(crate::drain_token::TOKEN_KEY))
        .and_then(|token| serde_json::from_slice::<serde_json::Value>(&token).ok());
    if let Some(token) = token.filter(|token| {
        token["node"] == name && token["expires_ms"].as_i64().is_some_and(|ms| ms > wall_ms)
    }) {
        let faulted = (store.failed().iter()).any(|failed| {
            failed.domain == name
                && failed.path == crate::drain_token::TOKEN_KEY
                && failed.at_ms >= sigterm_ms
        });
        if !faulted {
            findings.push(format!(
                "drain-token-left: {name} stopped at {wall_ms} while the drain token named it \
                 until {}; {reason}",
                token["expires_ms"]
            ));
        }
    }
    if !stop.drained {
        findings.push(format!("drain-stalled: {name} {reason}"));
        return (findings, Vec::new());
    }
    let mut left = Vec::new();
    if !stop.sealed {
        findings.push(format!("stop-unsealed: {name} {reason}"));
    }
    let kept = (core.tally)
        .lock()
        .unwrap()
        .probe(celld_logic::Probe::DormantKeptUnfolded)
        > 0;
    let handoffs = core.handoffs.lock().unwrap();
    for cell in CELLS {
        let record = (store.object(&record_key(cell)))
            .and_then(|record| serde_json::from_slice::<serde_json::Value>(&record).ok());
        let Some(record) = record.filter(|record| record["node"] == name) else {
            continue;
        };
        let phase = handoffs.phases.get(cell).map_or("unknown", String::as_str);
        let kind = if kept && phase == "dormant" {
            "drain-kept-record"
        } else {
            "drain-left-record"
        };
        findings.push(format!(
            "{kind}: {name} drained and exited at {now_ms} while {} was {record}; its core held \
             the cell as {phase}",
            record_key(cell)
        ));
        left.push(LeftRecord {
            cell: cell.to_string(),
            node: name.to_string(),
            epoch: record["epoch"].as_u64().unwrap_or_default(),
            exit_ms: wall_ms,
        });
    }
    (findings, left)
}
