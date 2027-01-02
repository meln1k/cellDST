//! A node's preserve stop, as `main.rs` runs it on SIGTERM in
//! `ShutdownMode::Preserve` (the preserve extra): drain to quiet, seal,
//! close every resident cell for a clean reload, and write the marker its
//! replacement boots from.

use super::{begin, poll_until, LogStop, Shutdown};
use crate::actor::{AppHandle, DrainStatus};
use crate::asyncrt;

/// What a preserve stop came to (the preserve extra).
#[derive(Clone, Debug)]
pub(in super::super) struct Preserved {
    /// Whether the core reported nothing activating or evicting before
    /// the stall deadline.
    pub(in super::super) drained: bool,
    /// Whether the node log sealed.
    pub(in super::super) sealed: bool,
    /// The resident cells the stop closed for the replacement.
    pub(in super::super) kept: Vec<(String, u64)>,
    /// Eviction snapshots and live databases on disk as the stop began
    /// preparing (`LtxRepl::local_cells`).
    pub(in super::super) local: Vec<celld_logic::LocalCell>,
    /// What became of the clean-reload marker.
    pub(in super::super) marker: Marker,
}

/// What became of a preserve stop's clean-reload marker: written, or why
/// not, as `main.rs` logs `clean_reload_abandoned`.
#[derive(Clone)]
pub(in super::super) enum Marker {
    Written,
    /// The stop did not both seal and drain.
    Ineligible {
        sealed: bool,
        drained: bool,
    },
    /// The shutdown deadline cut this step.
    DeadlineCut(&'static str),
    /// The core held no resident snapshot.
    NoSnapshot,
    /// The node's lease lapsed before the marker.
    AuthorityLost,
    /// The preparation or the marker's write failed with `error`.
    /// `faulted`: the error says a lost lease, the deadline or a bucket
    /// fault failed it.
    Failed {
        step: &'static str,
        error: String,
        faulted: bool,
    },
}

impl Marker {
    fn failed(step: &'static str, error: anyhow::Error) -> Self {
        let error = format!("{error:#}");
        let faulted = ["authority", "deadline", "SimStore error"]
            .iter()
            .any(|fault| error.contains(fault));
        Self::Failed {
            step,
            faulted,
            error,
        }
    }

    /// Whether a fault the preserve did not cause explains an abandoned
    /// marker: a lost lease, the shutdown deadline, or a bucket fault that
    /// failed a final upload.
    pub(in super::super) fn excused(&self) -> bool {
        match self {
            Self::AuthorityLost | Self::DeadlineCut(_) => true,
            Self::Failed { faulted, .. } => *faulted,
            Self::Written | Self::Ineligible { .. } | Self::NoSnapshot => false,
        }
    }
}

/// Why the marker was not written, as `main.rs` logs it.
impl std::fmt::Display for Marker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Written => formatter.write_str("written"),
            Self::Ineligible { sealed, drained } => {
                write!(formatter, "ineligible: sealed {sealed}, drained {drained}")
            }
            Self::DeadlineCut(step) => formatter.write_str(step),
            Self::NoSnapshot => formatter.write_str("clean reload requires a resident snapshot"),
            Self::AuthorityLost => formatter.write_str("node authority was lost"),
            Self::Failed { step, error, .. } => write!(formatter, "{step} failed: {error}"),
        }
    }
}

/// `Ok(())`, or `Err` with why not, as the trace has always noted it.
impl std::fmt::Debug for Marker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Written => formatter.write_str("Ok(())"),
            abandoned => write!(formatter, "Err({:?})", abandoned.to_string()),
        }
    }
}

/// What `main.rs` does on SIGTERM in `ShutdownMode::Preserve`, in its
/// order: `BeginPreserve` and `drain.preserve()`, with no token claim; poll
/// until nothing activates or evicts; release the token; seal the node
/// log (`quiesce_and_seal_within`, before the prepare); prepare the clean
/// reload (`Runtime::prepare_clean_reload`'s steps on the simulated host:
/// `close_activations_for_reload`, then each resident cell swapped out and
/// closed for reload, then `prune_stale_live`); check `app.healthy()`;
/// write the clean-reload marker; and `shutdown_local_within`. Without
/// `main`'s listeners, connections and containers.
pub(in super::super) async fn preserve_and_seal(
    app: &AppHandle,
    shutdown: &Shutdown,
    host: &crate::sim::io::cell_host::SimCellHost,
    name: &str,
    generation: &str,
) -> Preserved {
    let mut drain = begin(app, shutdown, name);
    let _ = app.tx.send(crate::actor::Message::BeginPreserve);
    drain.preserve();
    let quiet = |status: &DrainStatus| status.activating == 0 && status.evicting == 0;
    let (drained, _) = poll_until(&mut drain, app, false, quiet).await;
    drain.release_token().await;
    let mut log = LogStop::take(shutdown, &drain);
    let sealed = log.seal().await.unwrap_or(true);
    let remaining = || log.remaining();
    // `main`'s storage calls are synchronous; a simulated node makes each
    // in a storage job.
    let ltx = host.ltx();
    let local = asyncrt::on_disk(move || ltx.local_cells()).await;
    let mut kept = Vec::new();
    let marker = if !(sealed && drained) {
        Marker::Ineligible { sealed, drained }
    } else {
        let within = |future| asyncrt::timeout(remaining(), future);
        match within(app.presence()).await {
            Err(_) => Marker::DeadlineCut("the shutdown deadline cut the presence read"),
            Ok(None) => Marker::NoSnapshot,
            Ok(Some(presence)) => {
                kept = (presence.cells.iter())
                    .map(|cell| (cell.id.to_string(), cell.epoch))
                    .collect();
                let prepared =
                    asyncrt::timeout(remaining(), prepare_clean_reload(host, &presence.cells))
                        .await;
                match prepared {
                    Err(_) => Marker::DeadlineCut("preparation exceeded the shutdown deadline"),
                    Ok(Err(error)) => Marker::failed("preparation", error),
                    Ok(Ok(_pruned)) => match asyncrt::timeout(remaining(), app.healthy()).await {
                        Err(_) => Marker::DeadlineCut("the deadline skipped the authority check"),
                        Ok(false) => Marker::AuthorityLost,
                        Ok(true) => {
                            let (name, generation) = (name.to_string(), generation.to_string());
                            let written = asyncrt::on_disk(move || {
                                crate::runtime::write_clean_reload_marker(
                                    std::path::Path::new("/data"),
                                    &name,
                                    &generation,
                                )
                            })
                            .await;
                            match written {
                                Ok(()) => Marker::Written,
                                Err(error) => Marker::failed("marker write", error),
                            }
                        }
                    },
                }
            }
        }
    };
    log.shutdown_local().await;
    Preserved {
        drained,
        sealed,
        kept,
        local,
        marker,
    }
}

/// `Runtime::prepare_clean_reload` on the simulated host: let every
/// activation end and refuse later ones, swap each resident cell out and
/// close it for reload, and prune every other live database.
async fn prepare_clean_reload(
    host: &crate::sim::io::cell_host::SimCellHost,
    cells: &[celld_logic::PresenceCell],
) -> anyhow::Result<usize> {
    let replication = host.ltx();
    let keep: std::collections::BTreeSet<_> = (cells.iter())
        .map(|cell| (cell.id.to_string(), cell.epoch))
        .collect();
    anyhow::ensure!(
        keep.len() == cells.len(),
        "clean reload resident inventory contains duplicates"
    );
    replication.close_activations_for_reload().await;
    for cell in cells {
        host.swap_out_cell(&cell.id, cell.epoch).await?;
        replication.close_for_reload(&cell.id, cell.epoch).await?;
    }
    asyncrt::on_disk(move || replication.prune_stale_live(&keep)).await
}
