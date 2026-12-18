//! A node's graceful stop, as `main.rs` runs it on SIGTERM (the drain
//! extra), and the judgment of what the stop left behind.

use super::core_view::CoreView;
use super::operator::record_key;
use super::CELLS;
use crate::actor::AppHandle;
use crate::asyncrt;
use crate::shutdown_drain::{ShutdownDrain, TokenClaim};
use crate::sim::io::store::SimStore;
use std::sync::{Arc, Mutex};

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
    use std::time::Duration;
    let timing = crate::env_vars::shutdown_timing_with_grace_ms(shutdown.drain_grace_ms)
        .expect("the default shutdown timing");
    let mut drain = ShutdownDrain::new(
        &timing,
        Some(TokenClaim {
            ownership: shutdown.ownership.clone(),
            node: name.to_string(),
        }),
    );
    app.draining
        .store(true, std::sync::atomic::Ordering::SeqCst);
    drain.claim_token();
    let admitted_drained = loop {
        if let Some(admitted_drained) = drain.pre_drained(app.public_in_flight()) {
            break admitted_drained;
        }
        asyncrt::sleep(Duration::from_millis(5)).await;
    };
    let release = drain.hand_off(admitted_drained);
    if let Some(grace_ms) = release {
        let _ = app.tx.send(crate::actor::Message::ReleaseAll { grace_ms });
    }
    let mut left = String::new();
    let drained = release.is_some()
        && loop {
            let status = drain.status(app).await;
            drain.progressed(status);
            if !drain.renew_token().await {
                break false;
            }
            if let Some(status) = status {
                left = format!(
                    "occupied {} activating {} quiescing {} evicting {} releasing {} adopting {}",
                    status.occupied,
                    status.activating,
                    status.quiescing,
                    status.evicting,
                    status.releasing,
                    status.adopting
                );
                if status.handed_off_all() {
                    break true;
                }
            }
            let (now, stall) = (asyncrt::mono_ms(), drain.stall_deadline_ms());
            if now >= stall {
                break false;
            }
            asyncrt::sleep(Duration::from_millis(50.min(stall - now))).await;
        };
    let token = drain.token();
    drain.release_token().await;
    let process_deadline = drain.process_deadline_ms();
    let remaining = || Duration::from_millis(process_deadline.saturating_sub(asyncrt::mono_ms()));
    let durability = shutdown.durability.lock().unwrap().take();
    let mut sealed = false;
    if let Some(mut owner) = durability {
        if remaining().is_zero() {
            owner.stop_local_now();
        } else {
            sealed = owner.quiesce_and_seal_within(remaining()).await;
        }
        if remaining().is_zero() {
            owner.stop_local_now();
        } else {
            let _ = owner.shutdown_local_within(remaining()).await;
        }
    }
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
pub(super) fn judge_stop(
    store: &SimStore,
    name: &str,
    stop: &Stop,
    core: &CoreView,
    now_ms: u64,
) -> Vec<String> {
    let reason = stop.reason();
    if !stop.drained {
        return vec![format!("drain-stalled: {name} {reason}")];
    }
    let mut findings = Vec::new();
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
    }
    findings
}
