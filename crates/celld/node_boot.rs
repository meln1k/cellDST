//! The steps of a node's life that `main` and the system simulator share:
//! the node log over its peer transport, recovery of the predecessor's log
//! before the lease install, and the core's run until it stops. `main` adds
//! what only an OS process has: listeners, signals, its own threads and
//! `exit_flushed`.

use crate::actor::{Actor, Message};
use crate::bucket::Bucket;
use crate::node_log::{LogTransport, NodeLogManager, OwnLog};
use crate::ownership_store::BucketOwnership;
use futures_util::FutureExt as _;
use std::sync::Arc;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

/// Build this process's node log on `ownership`'s bucket and hand it to
/// `actor`'s takeover interlock. `nudge` reaches the actor's inbox: the
/// log asks for a lease write through it.
pub fn install_node_log(
    actor: &Actor,
    node: &str,
    ownership: Arc<BucketOwnership>,
    ltx: Arc<crate::ltx_repl::LtxRepl>,
    transport: Arc<dyn LogTransport>,
    nudge: UnboundedSender<Message>,
) -> anyhow::Result<Arc<NodeLogManager>> {
    let bucket = Arc::new(ownership.bucket_client());
    let own_log = Arc::new(OwnLog {
        ownership,
        nudge: Box::new(move || {
            let _ = nudge.send(Message::NudgeNodeLease);
        }),
        write_lock: tokio::sync::Mutex::new(()),
    });
    let manager = Arc::new(NodeLogManager::new(
        &format!("{node}/{}", actor.lease_spec.generation),
        bucket,
        own_log,
        ltx,
        transport,
        crate::node_log::eviction_policy_from_env()?,
    ));
    *actor.node_log.lock().unwrap() = Some(manager.clone());
    Ok(manager)
}

/// A node log whose predecessor's log is recovered: the only kind a
/// [`DurabilityOwner`](crate::node_log::DurabilityOwner) takes, so nothing
/// ships before recovery.
pub struct RecoveredLog(pub(crate) Arc<NodeLogManager>);

/// Recover the predecessor's log before this process installs its lease.
///
/// Fatal for every posture: the predecessor's folded state lives in the
/// lease record this session is about to replace, and the install writes a
/// fresh log, so an unrecovered predecessor must stop the boot, or the
/// install erases the only evidence recovery was needed. The ladder waits
/// out the predecessor's own lease, because the fence recheck refuses a
/// live lease, retries with backoff, and gives up after four attempts.
pub async fn recover_predecessor(
    manager: Arc<NodeLogManager>,
    ttl_ms: u64,
) -> anyhow::Result<RecoveredLog> {
    // At least one full TTL between attempts, so a refused-because-live
    // predecessor lease has expired by the retry.
    let ttl_backoff = std::time::Duration::from_millis(ttl_ms.max(1_000));
    let mut recovered = Ok(());
    // A boot waits behind a peer's live recovery claim and takes it over
    // only once its heartbeat is stale, so one attempt can legitimately
    // last as long as the peer's gather. The bound is a backstop against a
    // wedge, not a pace.
    for attempt in 1..=4u32 {
        recovered = crate::asyncrt::timeout(
            std::time::Duration::from_secs(15 * 60),
            manager.recover_self(),
        )
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("predecessor recovery timed out")));
        if recovered.is_ok() || attempt == 4 {
            break;
        }
        if let Err(error) = &recovered {
            tracing::warn!(
                event = "predecessor_recovery_failed",
                attempt,
                error = %format!("{error:#}"),
                "celld predecessor recovery attempt failed"
            );
        }
        crate::asyncrt::sleep(ttl_backoff.saturating_mul(attempt)).await;
    }
    match recovered {
        Ok(()) => Ok(RecoveredLog(manager)),
        Err(error) => Err(anyhow::anyhow!(
            "refused to install a lease over an unrecovered predecessor log: {error:#}"
        )),
    }
}

/// How the core stopped.
#[derive(Debug)]
pub enum CoreExit {
    /// `Actor::run` returned: its inbox closed.
    Stopped,
    /// The core panicked, which `celld_logic` does on a broken invariant.
    Panicked(String),
}

impl std::fmt::Display for CoreExit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stopped => formatter.write_str("its actor stopped"),
            Self::Panicked(message) => write!(formatter, "{ACTOR_PANICKED}: {message}"),
        }
    }
}

/// How a [`CoreExit::Panicked`] reads.
pub(crate) const ACTOR_PANICKED: &str = "its actor panicked";

/// Run the core until it stops. A panic ends it as an exit, which the
/// process answers by exiting too. Release builds abort on a panic instead.
pub async fn run_core(actor: Actor, inbox: UnboundedReceiver<Message>) -> CoreExit {
    match std::panic::AssertUnwindSafe(actor.run(inbox))
        .catch_unwind()
        .await
    {
        Ok(()) => CoreExit::Stopped,
        Err(panic) => CoreExit::Panicked(
            panic
                .downcast_ref::<&str>()
                .map(|message| (*message).to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "no message".into()),
        ),
    }
}

/// The boot wake scan. It acts for the fleet: it finds the alarms this
/// node's previous incarnation left behind, and any orphan that came due
/// while nothing was watching. It probes like the elected waker does, so a
/// rolling restart does not send every node the whole fleet's due set once
/// each.
pub async fn boot_wake_scan(
    bucket: &Bucket,
    ownership: &BucketOwnership,
    node: &str,
    actor: &UnboundedSender<Message>,
) {
    let boot_ms = crate::ownership_store::now_ms();
    let live = crate::dead_node_gc::live_nodes(bucket, boot_ms).await;
    let due = crate::wake::due_scan(bucket, boot_ms as i64).await;
    for (cell, entry_ms) in crate::wake::elected_due(ownership, node, &live, due).await {
        let _ = actor.send(Message::WakeHint {
            cell,
            entry_ms,
            scope: celld_logic::WakeHintScope::Fleet,
        });
    }
}
