//! A node's graceful stop, as `main.rs` runs it on SIGTERM (the drain
//! extra), and the judgment of what the stop left behind.

use super::core_view::CoreView;
use super::operator::record_key;
use super::timeline::LeftRecord;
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
    if !shutdown.keep_token {
        drain.release_token().await;
    }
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
/// - **drain-token-left**: the stop ended while the fleet's drain token
///   still named the node with a claim live by world time, though no
///   request the node made to the token since its SIGTERM met a bucket
///   fault (whose residue the token's TTL bounds by design). Judged before
///   the others, which a stalled drain hides.
///
/// `at` is (SIGTERM, now) on the world's wall clock. Also returns each
/// record a drained stop left naming the node, for
/// **drain-left-unserved** (`judge.rs`).
pub(super) fn judge_stop(
    store: &SimStore,
    name: &str,
    stop: &Stop,
    core: &CoreView,
    now_ms: u64,
    at: (i64, i64),
) -> (Vec<String>, Vec<LeftRecord>) {
    let reason = stop.reason();
    let (sigterm_ms, wall_ms) = at;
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

/// How long a cell a drained node left may go unserved: a lease and a
/// restart's slack.
const LEFT_BOUND_MS: i64 = 20_000;

/// **drain-left-unserved** (watched): a record a drained node left naming
/// itself (`judge_stop`) kept its cell unserved past [`LEFT_BOUND_MS`] from
/// the later of the exit and the heal of every fault on the node or on a
/// node that claimed the recovery of its log, though clients asked for the
/// cell in that window. `drain-left-record` judges that a record remains,
/// which is by design for a reset cell; this judges the outage it costs.
/// Returns the findings and how many left records it judged.
pub(super) fn left_unserved(
    timeline: &super::timeline::Timeline,
    changes: &[(crate::sim::io::store::Mutation, Option<bytes::Bytes>)],
    ops: &[super::judge::Op],
) -> (Vec<String>, u64) {
    let mut findings = Vec::new();
    let mut judged = 0;
    for left in &timeline.left {
        // The node and every node that claimed the recovery of its log.
        let key = format!("nodes/{}.json", left.node);
        let mut nodes: std::collections::BTreeSet<String> = (changes.iter())
            .filter(|(change, _)| change.path == key && change.at_ms >= left.exit_ms)
            .filter_map(|(_, body)| {
                let wire = serde_json::from_slice::<serde_json::Value>(body.as_ref()?).ok()?;
                Some(wire["log"]["claimant"].as_str()?.to_string())
            })
            .collect();
        nodes.insert(left.node.clone());
        let mut from = left.exit_ms;
        for _ in 0..8 {
            let healed = (timeline.faults.iter())
                .filter(|span| nodes.contains(&span.node) && span.end_ms.is_some())
                .filter(|span| span.overlaps(from, from + LEFT_BOUND_MS))
                .filter_map(|span| span.end_ms)
                .max()
                .unwrap_or(from);
            if healed <= from {
                break;
            }
            from = healed;
        }
        let until = from + LEFT_BOUND_MS;
        let on_cell = |op: &&super::judge::Op| op.cell == left.cell;
        let served = (ops.iter().filter(on_cell))
            .any(|op| op.result.is_ok() && left.exit_ms <= op.end_ms && op.end_ms <= until);
        let asked =
            (ops.iter().filter(on_cell)).any(|op| from <= op.start_ms && op.end_ms <= until);
        if !asked {
            continue;
        }
        judged += 1;
        if served {
            continue;
        }
        findings.push(format!(
            "drain-left-unserved: {} left {} at epoch {} at {}, and no node served it by {until}",
            left.node, left.cell, left.epoch, left.exit_ms
        ));
    }
    (findings, judged)
}

/// **grace-work-cut** (watched): a drain cancelled a cell's activity
/// (`Effect::CancelCellActivity`) or stopped its runtime while `waitUntil`
/// work admitted before its SIGTERM still ran, before the grace ended:
/// work that would settle within the grace must settle, and longer work
/// may be cut only once the grace is over. The real
/// `ShutdownDrain::hand_off` computes the grace the core gets and the real
/// core cancels at its end. The scripted host does not cut work it is told
/// to cancel, so the cancel is judged, not only the stop. A work item is
/// cut by the first stop of the runtime it ran on, or a cancel of its cell
/// before that. Excused: a process that halted, and a runtime the core
/// reset (`StopRuntime` with `cause: Reset`: a refused ownership read, as a
/// lapsed lease gives, or a failed database), which ReleaseAll cannot hold.
/// Returns the findings, how many drains ended their grace with
/// pre-SIGTERM work still running, and how many cut such work once the
/// grace was over (the core's cancel branch, `end_drain_grace`).
pub(super) fn grace_work(
    timeline: &super::timeline::Timeline,
    hosted: &[(String, crate::sim::io::cell_host::HostView)],
    cores: &[CoreView],
) -> (Vec<String>, u64, u64) {
    let mut findings = Vec::new();
    let mut ran_over = 0;
    let mut cut_after_grace = 0;
    for term in timeline.sigterms.iter().filter(|term| term.grace_ms > 0) {
        let halted = (timeline.incarnations.iter())
            .any(|life| life.process == term.process && life.end.contains("halted"));
        let grace_end = term.at_ms + term.grace_ms as i64;
        for (_, host) in hosted
            .iter()
            .filter(|(process, _)| *process == term.process)
        {
            let lifecycle = host.lifecycle();
            let before: Vec<_> = (lifecycle.work.iter())
                .filter(|work| work.began_ms <= term.at_ms && work.settles_ms > term.at_ms)
                .collect();
            if before.iter().any(|work| work.settles_ms > grace_end) {
                ran_over += 1;
            }
            let core = cores.iter().find(|core| core.process == term.process);
            let cancels = core.map_or_else(Vec::new, |core| core.cancels.lock().unwrap().clone());
            let resets = core.map_or_else(Vec::new, |core| core.resets.lock().unwrap().clone());
            for work in before {
                let (cell, epoch) = (&work.cell, work.epoch);
                let (began, settles) = (work.began_ms, work.settles_ms);
                // The first stop of the runtime the work ran on, and the
                // core's cancels of its cell before that stop.
                let stop = (lifecycle.stops.iter())
                    .filter(|stop| {
                        stop.cell == *cell && Some(stop.epoch) == epoch && stop.at_ms >= began
                    })
                    .map(|stop| stop.at_ms)
                    .min();
                let cancel = (cancels.iter())
                    .filter(|(of, at_ms)| of == cell && *at_ms >= began)
                    .map(|(_, at_ms)| *at_ms)
                    .filter(|at_ms| stop.is_none_or(|stop| *at_ms <= stop))
                    .min();
                let (what, cut) = match (cancel, stop) {
                    (Some(cancel), _) => ("cancelled", cancel),
                    (None, Some(stop)) => ("stopped", stop),
                    (None, None) => continue,
                };
                // A runtime the core reset (a refused ownership read, a
                // failed database) is not the drain's to hold.
                let reset = what == "stopped"
                    && (resets.iter()).any(|(of, at)| of == cell && Some(*at) == epoch);
                if cut >= settles || halted || reset {
                    continue;
                }
                if cut >= grace_end && what == "cancelled" {
                    cut_after_grace += 1;
                }
                if term.at_ms <= cut && cut < grace_end {
                    findings.push(format!(
                        "grace-work-cut: {} {what} {cell} e{} at {cut}, {} ms after SIGTERM \
                         with a {} ms grace, while work begun at {began} ran to {settles}",
                        term.process,
                        epoch.unwrap_or_default(),
                        cut - term.at_ms,
                        term.grace_ms
                    ));
                }
            }
        }
    }
    (findings, ran_over, cut_after_grace)
}

/// moonpool's kills of a stopping process (`grace_period_expired`), as
/// (cut before the stop's own deadline, killed after it). moonpool ends
/// every graceful reboot still in its grace when the chaos window closes
/// (`cut_pending_graces`), its only kill before a grace runs out: a stop
/// drawn late in the run is cut there unjudged, a harness artifact, which
/// the first count tracks. The grace a stop gets is celld's process
/// deadline with a drain grace of `grace_ms`, and a second (`Faults::stop`).
pub(super) fn grace_kills(timeline: &super::timeline::Timeline, grace_ms: u64) -> (u64, u64) {
    let total = crate::env_vars::shutdown_timing_with_grace_ms(grace_ms)
        .map_or(0, |timing| timing.total_ms as i64);
    let (mut cut, mut past) = (0, 0);
    for (node, _, at_ms) in
        (timeline.kills.iter()).filter(|(_, cause, _)| cause == "grace_period_expired")
    {
        let stop = (timeline.faults.iter().rev()).find(|span| {
            span.kind == super::timeline::FaultKind::Stop
                && span.node == *node
                && span.start_ms <= *at_ms
        });
        if stop.is_some_and(|stop| stop.start_ms + total + 1_000 > *at_ms + 1) {
            cut += 1;
        } else {
            past += 1;
        }
    }
    (cut, past)
}

/// What a preserve stop came to (the preserve extra).
#[derive(Clone, Debug)]
pub(super) struct Preserved {
    /// Whether the core reported nothing activating or evicting before
    /// the stall deadline.
    pub(super) drained: bool,
    /// Whether the node log sealed.
    pub(super) sealed: bool,
    /// The resident cells the stop closed for the replacement.
    pub(super) kept: Vec<(String, u64)>,
    /// Eviction snapshots and live databases on disk as the stop began
    /// preparing (`LtxRepl::local_cells`).
    pub(super) local: Vec<celld_logic::LocalCell>,
    /// `Ok` once the clean-reload marker is written, else why not, as
    /// `main.rs` logs `clean_reload_abandoned`.
    pub(super) marker: Result<(), String>,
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
pub(super) async fn preserve_and_seal(
    app: &AppHandle,
    shutdown: &Shutdown,
    host: &crate::sim::io::cell_host::SimCellHost,
    name: &str,
    generation: &str,
) -> Preserved {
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
    let _ = app.tx.send(crate::actor::Message::BeginPreserve);
    drain.preserve();
    let drained = loop {
        let status = drain.status(app).await;
        if !drain.renew_token().await {
            break false;
        }
        if status.is_some_and(|status| status.activating == 0 && status.evicting == 0) {
            break true;
        }
        let (now, stall) = (asyncrt::mono_ms(), drain.stall_deadline_ms());
        if now >= stall {
            break false;
        }
        asyncrt::sleep(Duration::from_millis(50.min(stall - now))).await;
    };
    drain.release_token().await;
    let process_deadline = drain.process_deadline_ms();
    let remaining = || Duration::from_millis(process_deadline.saturating_sub(asyncrt::mono_ms()));
    let mut durability = shutdown.durability.lock().unwrap().take();
    let sealed = match &mut durability {
        Some(owner) if remaining().is_zero() => {
            owner.stop_local_now();
            false
        }
        Some(owner) => owner.quiesce_and_seal_within(remaining()).await,
        None => true,
    };
    // `main`'s storage calls are synchronous; a simulated node makes each
    // in a storage job.
    let ltx = host.ltx();
    let local = asyncrt::on_disk(move || ltx.local_cells()).await;
    let mut kept = Vec::new();
    let marker = if !(sealed && drained) {
        Err(format!("ineligible: sealed {sealed}, drained {drained}"))
    } else {
        let within = |future| asyncrt::timeout(remaining(), future);
        match within(app.presence()).await {
            Err(_) => Err("the shutdown deadline cut the presence read".to_string()),
            Ok(None) => Err("clean reload requires a resident snapshot".to_string()),
            Ok(Some(presence)) => {
                kept = (presence.cells.iter())
                    .map(|cell| (cell.id.to_string(), cell.epoch))
                    .collect();
                let prepared =
                    asyncrt::timeout(remaining(), prepare_clean_reload(host, &presence.cells))
                        .await;
                match prepared {
                    Err(_) => Err("preparation exceeded the shutdown deadline".to_string()),
                    Ok(Err(error)) => Err(format!("preparation failed: {error:#}")),
                    Ok(Ok(_pruned)) => match asyncrt::timeout(remaining(), app.healthy()).await {
                        Err(_) => Err("the deadline skipped the authority check".to_string()),
                        Ok(false) => Err("node authority was lost".to_string()),
                        Ok(true) => {
                            let (name, generation) = (name.to_string(), generation.to_string());
                            asyncrt::on_disk(move || {
                                crate::runtime::write_clean_reload_marker(
                                    std::path::Path::new("/data"),
                                    &name,
                                    &generation,
                                )
                            })
                            .await
                            .map_err(|error| format!("marker write failed: {error:#}"))
                        }
                    },
                }
            }
        }
    };
    if let Some(mut owner) = durability {
        if remaining().is_zero() {
            owner.stop_local_now();
        } else {
            let _ = owner.shutdown_local_within(remaining()).await;
        }
    }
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
