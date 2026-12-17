// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Nodes that own their cells through the bucket and keep them on a disk,
//! and the power-loss test that reads them back.

use super::coverage::SharedTally;
use super::world::Mutation;
use super::History;
use crate::actor::{Actor, ActorIdentity, AdmissionLimits, AppHandle, Ownership};
use crate::asyncrt::{self, sim::Domain, sim::DomainOptions, sim::Simulation};
use crate::engine_api::{RequestBody, RuntimeFetch};
use crate::sim::io::cell_host::SimCellHost;
use crate::sim::io::{disk::SimDisk, store::SimStore, store::StoreFaults};
use anyhow::Context as _;
use celld_logic::{Effect, Route};
use futures_util::FutureExt as _;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// A node that owns cells through the shared bucket and keeps them on its
/// own disk, and the shell's handle to it.
#[derive(Clone)]
pub(super) struct StorageNode {
    pub(super) domain: Domain,
    pub(super) app: AppHandle,
    /// Why the process exited, once it has. A node that halts, or whose
    /// actor stops, exits as `celld`'s main loop does: everything on it
    /// stops at once, and a supervisor may start it again.
    pub(super) exited: Arc<Mutex<Option<String>>>,
    /// Whether this process has recovered its predecessor's log, which is
    /// when a booting `celld` goes on to install its lease and report
    /// healthy.
    pub(super) recovered: Arc<std::sync::atomic::AtomicBool>,
    pub(super) runtimes: Runtimes,
    /// What this process reached (`coverage.rs`).
    pub(super) coverage: SharedTally,
    /// Where the node keeps what other nodes' logs replicate to it.
    pub(super) follower: Arc<crate::node_log::FollowerStore>,
    /// What a graceful stop needs of the process (`graceful_stop`).
    pub(super) shutdown: Shutdown,
    /// What the process did to hand its cells off.
    pub(super) handoffs: Handoffs,
}

/// The parts of a process that `main.rs` holds through its shutdown.
#[derive(Clone)]
pub(super) struct Shutdown {
    bucket: crate::bucket::Bucket,
    ownership: Arc<crate::ownership_store::BucketOwnership>,
    /// The durability stack, once the process has recovered its
    /// predecessor's log and started it.
    durability: Arc<Mutex<Option<crate::node_log::DurabilityOwner>>>,
}

/// What one process did to hand its cells off, as its core saw it.
#[derive(Default)]
pub(super) struct HandoffLog {
    /// Whether the process's drain has begun (`Event::ReleaseAll`).
    draining: bool,
    /// Each claim the core issued once draining for a record that did not
    /// name this node.
    pub(super) claims_while_draining: Vec<String>,
    /// The core's phase for each cell it ever read the owner of, as of the
    /// last event of a draining process.
    pub(super) phases: std::collections::BTreeMap<String, String>,
    /// Each released cell the core asked a peer to adopt, by operation.
    offers: std::collections::BTreeMap<celld_logic::OpId, (String, u64)>,
    /// Each successor the core took for a released cell.
    pub(super) adoptions: Vec<Adoption>,
}

pub(super) type Handoffs = Arc<Mutex<HandoffLog>>;

/// One `Event::SuccessorAdopted` with a successor.
#[derive(Clone, Debug)]
pub(super) struct Adoption {
    pub(super) cell: String,
    pub(super) released_epoch: u64,
    pub(super) successor: String,
    pub(super) epoch: u64,
    /// When the donor's core took it, on the simulation's wall clock.
    pub(super) at_ms: i64,
}

impl HandoffLog {
    fn observe(
        &mut self,
        state: &celld_logic::State,
        event: &celld_logic::Event,
        effects: &[Effect],
    ) {
        match event {
            celld_logic::Event::ReleaseAll { .. } => self.draining = true,
            celld_logic::Event::SuccessorAdopted {
                op,
                result: Ok(adopted),
            } => {
                if let Some((cell, released_epoch)) = self.offers.remove(op) {
                    self.adoptions.push(Adoption {
                        cell,
                        released_epoch,
                        successor: adopted.node.clone(),
                        epoch: adopted.epoch,
                        at_ms: asyncrt::sim::world_wall_ms(),
                    });
                }
            }
            _ => {}
        }
        for effect in effects {
            match effect {
                Effect::AdoptReleased {
                    op,
                    cell,
                    released_epoch,
                    ..
                } => {
                    self.offers.insert(*op, (cell.clone(), *released_epoch));
                }
                // A claim over its own record is not a takeover and is
                // guarded by that record's tag.
                Effect::CasOwner {
                    cell,
                    guard,
                    epoch,
                    takeover,
                    ..
                } if self.draining
                    && (*takeover || matches!(guard, celld_logic::CasGuard::Absent)) =>
                {
                    self.claims_while_draining
                        .push(format!("{cell} at epoch {epoch} ({guard:?})"));
                }
                Effect::ReadOwner { cell, .. } if !self.phases.contains_key(cell) => {
                    self.phases.insert(cell.clone(), String::new());
                }
                _ => {}
            }
        }
        if self.draining {
            for (cell, phase) in &mut self.phases {
                let now = state.phase(cell).map(|phase| format!("{phase:?}"));
                let now = now.as_deref().unwrap_or("Unknown");
                // The variant's name, without its fields.
                *phase = now.split([' ', '(', '{']).next().unwrap_or(now).to_string();
            }
        }
    }
}

/// The nodes alive now, by name: whom a client or a peer can reach.
pub(super) type Directory = Arc<Mutex<DirectoryMap>>;
pub(super) type DirectoryMap = std::collections::BTreeMap<String, StorageNode>;

/// How a node proves a write durable before it acknowledges it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Posture {
    /// `CELLD_DURABILITY=bucket`: every acknowledgement takes a bucket
    /// proof.
    Bucket,
    /// `CELLD_DURABILITY=fleet`, the default: a follower's fsync is enough
    /// while the node has an ensemble.
    Fleet,
}

/// How a node is configured.
#[derive(Clone, Copy, Debug)]
pub(super) struct NodeOptions {
    pub(super) posture: Posture,
    /// Epoch GC (`CELLD_LTX_RETENTION_SECS`), with no grace.
    pub(super) epoch_gc: bool,
    pub(super) extras: Extras,
    /// The bug planted in the nodes, if any.
    pub(super) planted: Option<Mutation>,
}

impl NodeOptions {
    /// Whether `mutation` is planted.
    pub(super) fn planted(&self, mutation: Mutation) -> bool {
        self.planted == Some(mutation)
    }
}

impl From<Posture> for NodeOptions {
    fn from(posture: Posture) -> Self {
        Self {
            posture,
            epoch_gc: false,
            extras: Extras::default(),
            planted: None,
        }
    }
}

/// What a fleet run generates beyond its base faults and clients; some of
/// it configures the nodes. Each is off unless asked for, draws from a
/// stream of its own, and adds nothing to a run it is off in, so that run
/// stays the run it was before the extra existed: its trace hash does not
/// move.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Extras {
    /// Someone outside the fleet deletes a cell's owner record, and an
    /// operator repairs it by the procedure of `docs/guarantees.md`.
    pub(super) lost_record: bool,
    /// An operator stops nodes gracefully, as a rolling restart does: each
    /// drains and hands its cells to its peers before it exits.
    pub(super) drain: bool,
    /// Clients arm cells' alarms, and every node runs celld's wake-entry
    /// gate and waker.
    pub(super) alarms: bool,
    /// A drain lets running work finish for a grace of 2 or 10 s
    /// (`CELLD_DRAIN_GRACE_S`) before it cancels it. Without it the grace
    /// is 0, and a drain cancels at once.
    pub(super) grace: bool,
}

impl Extras {
    const NAMES: [&'static str; 4] = ["lost-record", "drain", "alarms", "grace"];

    fn set(&mut self, name: &str) {
        match name {
            "lost-record" => self.lost_record = true,
            "drain" => self.drain = true,
            "alarms" => self.alarms = true,
            "grace" => self.grace = true,
            other => panic!("no extra {other}; there are {:?}", Self::NAMES),
        }
    }

    /// The names of the extras that are on.
    pub(super) fn names(&self) -> Vec<&'static str> {
        let on = [self.lost_record, self.drain, self.alarms, self.grace];
        (Self::NAMES.into_iter().zip(on))
            .filter_map(|(name, on)| on.then_some(name))
            .collect()
    }

    /// The extras `spec` asks for in the run of `seed`: a comma-separated
    /// list of names, `all`, or `swarm`, which gives each seed its own
    /// subset, each extra with even odds.
    pub(super) fn parse(spec: &str, seed: u64) -> Self {
        use rand::{Rng as _, SeedableRng as _};
        let mut extras = Self::default();
        match spec {
            "" => {}
            "all" => Self::NAMES.iter().for_each(|name| extras.set(name)),
            "swarm" => {
                let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0x5a17_e87a);
                for name in Self::NAMES {
                    if rng.gen_bool(0.5) {
                        extras.set(name);
                    }
                }
            }
            names => names.split(',').for_each(|name| extras.set(name.trim())),
        }
        extras
    }

    /// The drain grace of the run of `seed`, from a stream of its own.
    pub(super) fn drain_grace_ms(&self, seed: u64) -> u64 {
        use rand::{Rng as _, SeedableRng as _};
        if !self.grace {
            return 0;
        }
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed ^ 0x6ace_d4a1);
        if rng.gen_bool(0.5) {
            2_000
        } else {
            10_000
        }
    }
}

/// Each runtime a process started, in order.
pub(super) type Runtimes = Arc<Mutex<Vec<Started>>>;

/// One `Effect::StartRuntime`.
#[derive(Clone, Debug)]
pub(super) struct Started {
    pub(super) cell: String,
    pub(super) epoch: u64,
    /// The core took an eviction back (`RuntimeStopCancelled`) and put the
    /// cell into service again at the epoch it already held.
    pub(super) resumed: bool,
}

/// Start node `name` over `store` and `disk`: a scripted cell host on the
/// real replicator, bucket ownership, the node log over its peers in
/// `directory`, and the actor on `Actor::run`, assembled in `main.rs`'s
/// order.
pub(super) fn start_storage_node(
    sim: &Simulation,
    name: &str,
    store: &SimStore,
    disk: &SimDisk,
    history: &History,
    directory: &Directory,
    options: NodeOptions,
) -> StorageNode {
    let domain = sim.domain_with(
        name,
        DomainOptions {
            filesystem: Some(disk.filesystem()),
            ..Default::default()
        },
    );
    let (messages, inbox) = mpsc::unbounded_channel();
    let (fence, mut fenced) = mpsc::unbounded_channel();
    let node = name.to_string();
    let history = history.clone();
    let (store, disk) = (store.clone(), disk.clone());
    let runtimes = Runtimes::default();
    let started = runtimes.clone();
    let coverage = SharedTally::default();
    let tally = coverage.clone();
    let nudge = messages.clone();
    let peers = directory.clone();
    let handoffs = Handoffs::default();
    let handed = handoffs.clone();
    // The peer a handoff request reaches is a node in `directory`.
    domain
        .services()
        .set_handoff_transport_for_test(Arc::new(super::peers::SimHandoffTransport {
            directory: Arc::downgrade(directory),
            eager_ack: options.planted(Mutation::EagerHandoffAck),
        }));
    let (actor, host, manager, follower, shutdown) = sim.block_on(&domain, async move {
        let host = SimCellHost::start(
            std::path::Path::new("/data"),
            &store,
            &disk,
            options.epoch_gc,
            &node,
        )
        .expect("the cell host starts");
        let bucket = crate::sim::io::store::bucket(&store, "");
        if options.extras.alarms {
            host.set_alarms(true);
            host.set_silent_alarm(options.planted(Mutation::SilentAlarm));
            // `main.rs` installs the arm gate beside the bucket client.
            crate::wake_entry::set_arm_gate(crate::wake_entry::ArmGate {
                bucket: bucket.clone(),
                flusher: Arc::new(crate::wake::WakeFlusher::new()),
            });
        }
        // The probe key doubles as the lease generation, so each process
        // draws its own, as a restarted node does.
        let generation = crate::machine::random_process_generation();
        let mut ownership = crate::ownership_store::BucketOwnership::new(
            bucket.clone(),
            bucket.clone(),
            node.clone(),
            generation.clone(),
        )
        .with_lease_ttl_ms(10_000);
        if options.planted(Mutation::UngappedRepair) {
            ownership = ownership.with_lost_record_epoch_gap(0);
        }
        let ownership = Arc::new(ownership);
        let mut actor = Actor::from_environment_with_scripted_host(
            AdmissionLimits {
                resident: 4,
                activations: 2,
                evictions: 2,
                releases: 2,
                placement_weight: 1,
            },
            false,
            fence,
            host.clone(),
            Some(Ownership::Bucket(ownership.clone())),
            reqwest::Client::new(),
            ActorIdentity {
                node: node.clone(),
                advertise: format!("{node}:4000"),
                region: "sim".into(),
            },
            None,
        )
        .await
        .expect("the actor builds");
        let observed = node.clone();
        actor.observe_core_for_test(Arc::new(move |state, event, effects| {
            let node = &observed;
            tally.lock().unwrap().observe(state, event, effects);
            handed.lock().unwrap().observe(state, event, effects);
            for effect in effects {
                if let Effect::StartRuntime { cell, epoch, .. } = effect {
                    started.lock().unwrap().push(Started {
                        cell: cell.clone(),
                        epoch: *epoch,
                        resumed: matches!(event, celld_logic::Event::RuntimeStopCancelled { .. }),
                    });
                }
            }
            history
                .lock()
                .unwrap()
                .push(format!("{node}: {event:?} => {effects:?}"));
        }));
        // The log tier, as `main.rs` installs it in every posture: the
        // follower store beside the cells, and the manager the actor's
        // takeover interlock recovers a dead owner's log through.
        let follower = Arc::new(crate::node_log::FollowerStore::new(
            std::path::Path::new("/data"),
            Some(Arc::new(bucket.clone())),
            &node,
        ));
        let shutdown = Shutdown {
            bucket: bucket.clone(),
            ownership: ownership.clone(),
            durability: Arc::default(),
        };
        let own_log = Arc::new(crate::node_log::OwnLog {
            ownership,
            nudge: Box::new(move || {
                let _ = nudge.send(crate::actor::Message::NudgeNodeLease);
            }),
            write_lock: tokio::sync::Mutex::new(()),
        });
        let manager = Arc::new(crate::node_log::NodeLogManager::new_with_transport(
            &format!("{node}/{generation}"),
            Arc::new(bucket),
            own_log,
            host.ltx(),
            Arc::new(super::peers::SimLogTransport {
                directory: Arc::downgrade(&peers),
            }),
            crate::node_log::eviction_policy_from_env().expect("the default eviction policy"),
        ));
        *actor.node_log.lock().unwrap() = Some(manager.clone());
        (actor, host, manager, follower, shutdown)
    });
    let app = AppHandle {
        tx: messages,
        runtime: None,
        scripted_activity_host: Some(host),
        reload: crate::generation::reload_channel().0,
        peer_http: reqwest::Client::new(),
        peer_auth: Arc::new(crate::peer_auth::PeerAuth::new([0; 32], name).unwrap()),
        advertise: format!("{name}:4000"),
        websockets: mpsc::unbounded_channel().0,
        max_outbound_websockets: 0,
        draining: Arc::default(),
        fleet_ready: Arc::default(),
        public_in_flight: Arc::default(),
        drain_pins: actor.drain_pins_for_test(),
        follower: Some(follower.clone()),
        trust_forwarded_headers: false,
        max_request_body_bytes: 1 << 20,
        operation_deadline_ms: 30_000,
    };
    let exited = Arc::new(Mutex::new(None));
    let (process, exit) = (domain.clone(), exited.clone());
    let node_name = name.to_string();
    let recovered_log = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let log_recovered = recovered_log.clone();
    let background = follower.clone();
    let stack = shutdown.durability.clone();
    let (waker_app, waker_shutdown, waker_node) = (app.clone(), shutdown.clone(), name.to_string());
    domain
        .spawn(async move {
            // Recovery before install, as at boot: the predecessor's folded
            // log is in the lease record this process is about to replace.
            let mut recovered = Ok(());
            for attempt in 1..=4u32 {
                recovered = asyncrt::timeout(
                    std::time::Duration::from_secs(15 * 60),
                    manager.recover_self(),
                )
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("predecessor recovery timed out")));
                if recovered.is_ok() || attempt == 4 {
                    break;
                }
                // `main` prints this line on every failed attempt; a trace
                // needs it to explain a slow boot.
                if let (Err(error), true) = (&recovered, std::env::var_os("CELLD_SIM_TRACE").is_some()) {
                    eprintln!(
                        "@{} {node_name}: celld predecessor recovery attempt {attempt} failed: {error:#}",
                        asyncrt::sim::world_wall_ms() - asyncrt::sim::WALL_EPOCH_MS
                    );
                }
                asyncrt::sleep(std::time::Duration::from_millis(10_000).saturating_mul(attempt))
                    .await;
            }
            let reason = match recovered {
                Err(error) => format!(
                    "refused to install a lease over an unrecovered predecessor log: {error:#}"
                ),
                Ok(()) => {
                    log_recovered.store(true, std::sync::atomic::Ordering::SeqCst);
                    if options.extras.alarms {
                        asyncrt::spawn(waker(waker_app, waker_shutdown, waker_node)).detach();
                    }
                    let mut durability = crate::node_log::DurabilityOwner::new(
                        manager,
                        options.posture == Posture::Fleet,
                    );
                    durability.start_background(Some(background));
                    // Where a graceful stop finds it.
                    *stack.lock().unwrap() = Some(durability);
                    let reason = asyncrt::select! {
                        code = fenced.recv() => format!("halted with code {code:?}"),
                        // A panic ends the actor's thread, and `main` exits
                        // when that thread is gone.
                        stopped = std::panic::AssertUnwindSafe(actor.run(inbox)).catch_unwind() => {
                            match stopped {
                                Ok(()) => "its actor stopped".to_string(),
                                Err(panic) => format!("{ACTOR_PANICKED}: {}", panic_message(&*panic)),
                            }
                        }
                    };
                    drop(stack.lock().unwrap().take());
                    reason
                }
            };
            // Nothing else on the node runs after this; the fleet reaps it.
            process.set_paused(true);
            *exit.lock().unwrap() = Some(reason);
        })
        .detach();
    StorageNode {
        domain,
        app,
        exited,
        recovered: recovered_log,
        runtimes,
        coverage,
        follower,
        shutdown,
        handoffs,
    }
}

/// How often the waker ticks (`CELLD_WAKER_TICK_MS`, a minute by default):
/// a run lasts 100 s.
const WAKER_TICK_MS: u64 = 5_000;

/// The wake scans of `main.rs`: once the node is healthy, the boot scan
/// hints every due entry the elected probe keeps, and then
/// `wake::run_periodic` runs the due scans, the elected waker with its
/// dead-node GC, and the wake-entry cleanup for the life of the process.
async fn waker(app: AppHandle, shutdown: Shutdown, node: String) {
    while !app.healthy().await {
        asyncrt::sleep(std::time::Duration::from_millis(10)).await;
    }
    let boot_ms = crate::ownership_store::now_ms();
    let live = crate::dead_node_gc::live_nodes(&shutdown.bucket, boot_ms).await;
    let due = crate::wake::due_scan(&shutdown.bucket, boot_ms as i64, WAKER_TICK_MS).await;
    for (cell, entry_ms) in crate::wake::elected_due(&shutdown.ownership, &node, &live, due).await {
        let _ = app.tx.send(crate::actor::Message::WakeHint {
            cell,
            entry_ms,
            scope: celld_logic::WakeHintScope::Fleet,
        });
    }
    crate::wake::run_periodic(
        shutdown.bucket,
        shutdown.ownership,
        node,
        app.tx,
        WAKER_TICK_MS,
    )
    .await;
}

/// How the exit reason of a node that stopped gracefully begins.
pub(super) const STOPPED: &str = "stopped gracefully";

/// What a graceful stop came to.
#[derive(Clone, Debug)]
pub(super) struct Stop {
    /// Whether the core reported every cell handed off before the deadline.
    pub(super) drained: bool,
    /// Whether the drain reached `ReleaseAll` at all.
    pub(super) handoff_started: bool,
    pub(super) handed_off: u64,
    /// `acquired`, `bypassed` or `lost`: what became of the drain token.
    pub(super) token: &'static str,
    /// Whether the node log sealed before the process deadline.
    pub(super) sealed: bool,
    /// What the core still held at the end, when it did not drain.
    pub(super) left: String,
    pub(super) took_ms: u64,
}

/// Stop the node as `celld` stops on SIGTERM (`ShutdownMode::Handoff` in
/// `main.rs`), on the node's own domain: close public admission, claim the
/// fleet's drain token while the admitted requests finish, tell the core to
/// release every cell, and poll it until nothing is left or the stall and
/// process deadlines cut the drain. Then release the token, seal the node
/// log and exit. The token (`drain_token.rs`), the core's drain and the
/// durability stack are the shipping ones; this loop is `main.rs`'s by
/// hand, without its listeners, connections and containers.
///
/// A node that fences or loses its actor meanwhile exits on that, as the
/// shutdown loop of `main.rs` does.
pub(super) async fn graceful_stop(node: StorageNode, name: String) {
    use crate::drain_token::{self, Outcome};
    use std::time::Duration;
    let timing = crate::env_vars::shutdown_timing().expect("the default shutdown timing");
    let started = asyncrt::mono_ms();
    let process_deadline = started + timing.total_ms;
    // "Reserve at most one second ... for the token CAS."
    let handoff_deadline = process_deadline - (timing.total_ms / 10).min(1_000);
    let stall_window = timing.drain_no_progress_ms;
    let (app, shutdown) = (&node.app, &node.shutdown);
    app.draining
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let slot: Arc<Mutex<Option<Outcome>>> = Arc::default();
    {
        let (slot, shutdown, name) = (slot.clone(), shutdown.clone(), name.clone());
        let wait = Duration::from_millis(
            (timing.drain_token_wait_ms).min(handoff_deadline.saturating_sub(started)),
        );
        asyncrt::spawn(async move {
            let now_ms = crate::ownership_store::now_ms();
            let mut baseline: Vec<_> = (shutdown.ownership.read_capacity_peers().await)
                .unwrap_or_default()
                .into_iter()
                .filter(|peer| peer.expires_ms > now_ms)
                .map(|peer| celld_logic::drain::RestorationBaseline {
                    node: peer.node,
                    restoring: peer.restoring,
                })
                .collect();
            baseline.sort_by(|left, right| left.node.cmp(&right.node));
            let outcome = drain_token::acquire(&shutdown.bucket, &name, wait, baseline).await;
            *slot.lock().unwrap() = Some(outcome);
        })
        .detach();
    }
    let pre_drain_deadline = (started + stall_window).min(handoff_deadline);
    let mut admitted = None;
    let admitted_drained = loop {
        if admitted.is_none() && app.public_in_flight() == 0 {
            admitted = Some(true);
        }
        let now = asyncrt::mono_ms();
        match admitted {
            Some(admitted) if slot.lock().unwrap().is_some() => break admitted,
            _ if now >= handoff_deadline => break false,
            None if now >= pre_drain_deadline => admitted = Some(false),
            _ => {}
        }
        asyncrt::sleep(Duration::from_millis(5)).await;
    };
    let mut hold = match slot.lock().unwrap().take() {
        Some(Outcome::Acquired(hold)) => Some(hold),
        _ => None,
    };
    let mut token = if hold.is_some() {
        "acquired"
    } else {
        "bypassed"
    };
    // As `main.rs` does: with a grace, a request still open after the
    // window does not keep the node from handing its cells off.
    let admitted_drained =
        admitted_drained || (timing.drain_grace_ms > 0 && asyncrt::mono_ms() < handoff_deadline);
    // The grace counts from the stop signal, as in `main.rs`.
    let grace_end = started + timing.drain_grace_ms;
    if admitted_drained {
        let _ = app.tx.send(crate::actor::Message::ReleaseAll {
            grace_ms: grace_end.saturating_sub(asyncrt::mono_ms()),
        });
    }
    // "the stall window starts only once the grace is over."
    let grace_end = grace_end.max(asyncrt::mono_ms());
    let mut stall_deadline = (grace_end + stall_window).min(handoff_deadline);
    let (mut handed_off, mut left) = (0, String::new());
    let drained = admitted_drained
        && loop {
            let status = asyncrt::timeout_at(
                handoff_deadline,
                asyncrt::timeout(Duration::from_millis(50), app.drain_status()),
            )
            .await
            .ok()
            .and_then(Result::ok);
            if let Some(status) = status.filter(|status| status.handed_off > handed_off) {
                handed_off = status.handed_off;
                stall_deadline =
                    (asyncrt::mono_ms().max(grace_end) + stall_window).min(handoff_deadline);
            }
            if let Some(held) = hold.as_mut() {
                if drain_token::renew_due(held, crate::ownership_store::now_ms()) {
                    let renewed = asyncrt::timeout_at(
                        handoff_deadline,
                        drain_token::renew(&shutdown.bucket, &name, held),
                    );
                    match renewed.await {
                        Err(_) => break false,
                        Ok(true) => {}
                        Ok(false) => {
                            hold = None;
                            token = "lost";
                        }
                    }
                }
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
                if status.occupied == 0
                    && status.activating == 0
                    && status.quiescing == 0
                    && status.evicting == 0
                    && status.releasing == 0
                    && status.adopting == 0
                {
                    break true;
                }
            }
            let now = asyncrt::mono_ms();
            if now >= stall_deadline {
                break false;
            }
            asyncrt::sleep(Duration::from_millis(50.min(stall_deadline - now))).await;
        };
    // "Release the token whether or not the drain completed."
    if let Some(hold) = hold.take() {
        let released = drain_token::release(&shutdown.bucket, &name, hold);
        let _ = asyncrt::timeout_at(process_deadline, released).await;
    }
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
    let stop = Stop {
        drained,
        handoff_started: admitted_drained,
        handed_off,
        token,
        sealed,
        left,
        took_ms: asyncrt::mono_ms() - started,
    };
    // `exit_flushed(0)`: nothing else on the node runs after this.
    node.domain.set_paused(true);
    *node.exited.lock().unwrap() = Some(format!("{STOPPED}: {stop:?}"));
}

/// How the exit reason of a node whose actor panicked begins.
pub(super) const ACTOR_PANICKED: &str = "its actor panicked";

fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".into())
}

/// How a node answered one request.
#[derive(Debug)]
pub(super) enum Served {
    /// The cell ran here, at this epoch, and its answer passed the output
    /// gate.
    Answer(String, u64),
    /// Another node owns the cell.
    Elsewhere(String),
    /// Routing, the handler or the output gate refused.
    Failed(String),
}

/// One request to `cell` through the shell's local path: route, run the
/// handler, and hold the answer behind the output gate.
pub(super) async fn serve(app: &AppHandle, cell: &str, method: &str, body: &str) -> Served {
    let routed = match app.request(cell.to_string()).await {
        Ok(routed) => routed,
        Err(error) => return Served::Failed(format!("route: {error:?}")),
    };
    if let Route::Remote { node, .. } = routed.route {
        return Served::Elsewhere(node);
    }
    let completed = app
        .local_request(routed.request, cell.to_string(), None, "sim")
        .run(|settled| async {
            let host = app.execution_host().context("no cell host")?;
            host.fetch_cell(
                cell.to_string(),
                None,
                RuntimeFetch {
                    url: format!("http://sim/{cell}"),
                    method: method.to_string(),
                    body: RequestBody::Bytes(body.to_string().into()),
                    headers: Vec::new(),
                    request_id: None,
                    order: None,
                    parent: None,
                },
                None,
                settled,
            )
            .await
        })
        .await;
    match completed.result {
        Ok(response) => {
            let epoch = response
                .headers
                .iter()
                .find(|(name, _)| name == crate::sim::io::cell_host::EPOCH_HEADER)
                .and_then(|(_, epoch)| epoch.parse().ok())
                .expect("the scripted host names its epoch");
            Served::Answer(String::from_utf8_lossy(&response.body).into_owned(), epoch)
        }
        Err(failure) => Served::Failed(format!(
            "{:#}",
            crate::cell_dispatch::local_request_error(failure)
        )),
    }
}

/// [`serve`], where only an answer is a success.
pub(super) async fn call(
    app: &AppHandle,
    cell: &str,
    method: &str,
    body: &str,
) -> anyhow::Result<String> {
    match serve(app, cell, method, body).await {
        Served::Answer(answer, _) => Ok(answer),
        other => anyhow::bail!("{other:?}"),
    }
}

/// Read `cell`'s log through `node`, retrying while ownership settles.
pub(super) fn read_log(sim: &Simulation, node: &StorageNode, cell: &str) -> Vec<String> {
    let app = node.app.clone();
    let cell = cell.to_string();
    sim.block_on(&node.domain, async move {
        for _ in 0..200 {
            match call(&app, &cell, "GET", "").await {
                Ok(log) => {
                    return log
                        .split(',')
                        .filter(|value| !value.is_empty())
                        .map(str::to_string)
                        .collect();
                }
                Err(_) => asyncrt::sleep(std::time::Duration::from_millis(500)).await,
            }
        }
        panic!("{cell} never served a read");
    })
}

/// What a power-loss run did.
pub(super) struct PowerLossRun {
    /// Per cell, the writes n0 acknowledged and the log the successor read.
    pub(super) cells: Vec<(Vec<String>, Vec<String>)>,
    /// Every core event of both nodes, then every change to the bucket.
    pub(super) history: Vec<String>,
    /// Every object left in the bucket, with a hash of its bytes. The bytes
    /// carry SQLite's WAL salts, which come from a process-wide generator,
    /// so they repeat only in a process of their own.
    pub(super) objects: Vec<String>,
}

/// One power-loss run: three clients append to their own cells on n0, n0
/// loses power at a seeded instant mid-stream, and after its lease runs
/// out `successor` serves the cells, from n0's disk when it is n0 itself
/// and from the bucket alone otherwise.
pub(super) fn power_loss_run(seed: u64, successor: &str) -> PowerLossRun {
    const CELLS: [&str; 3] = ["do:c0", "do:c1", "do:c2"];
    let sim = Simulation::new(seed);
    let store = SimStore::new(StoreFaults {
        latency_ms: 5..40,
        unavailable_per_mille: 10,
        lost_response_per_mille: 10,
        ..Default::default()
    });
    let history = History::default();
    let disk = SimDisk::new();
    let directory = Directory::default();
    let n0 = start_storage_node(
        &sim,
        "n0",
        &store,
        &disk,
        &history,
        &directory,
        Posture::Bucket.into(),
    );
    let acked: Vec<Arc<Mutex<Vec<String>>>> = CELLS.iter().map(|_| Arc::default()).collect();
    for (cell, writes) in CELLS.into_iter().zip(&acked) {
        let (app, writes) = (n0.app.clone(), writes.clone());
        n0.domain
            .spawn(async move {
                let mut write = 0;
                loop {
                    write += 1;
                    let value = format!("{cell}/w{write}");
                    match call(&app, cell, "POST", &value).await {
                        Ok(_) => writes.lock().unwrap().push(value),
                        // A node refuses at once until it holds its lease,
                        // and a client waits before it tries again.
                        Err(_) => asyncrt::sleep(std::time::Duration::from_millis(50)).await,
                    }
                }
            })
            .detach();
    }
    sim.run_for(2_000 + seed.wrapping_mul(7_919) % 3_000);
    disk.power_loss();
    n0.domain.crash();
    drop(n0);

    // Past the dead node's lease, so a successor may take the cells.
    sim.run_for(15_000);
    let disk = if successor == "n0" {
        disk
    } else {
        SimDisk::new()
    };
    let next = start_storage_node(
        &sim,
        successor,
        &store,
        &disk,
        &history,
        &directory,
        Posture::Bucket.into(),
    );
    let cells = CELLS
        .iter()
        .zip(&acked)
        .map(|(cell, acked)| (acked.lock().unwrap().clone(), read_log(&sim, &next, cell)))
        .collect();
    let mut history = history.lock().unwrap().clone();
    history.extend(
        store
            .mutations()
            .iter()
            .map(|mutation| format!("{mutation:?}")),
    );
    let objects = store
        .keys("")
        .into_iter()
        .map(|key| {
            use std::hash::{Hash as _, Hasher as _};
            let mut hasher = std::hash::DefaultHasher::new();
            store.object(&key).unwrap().hash(&mut hasher);
            format!("{key} {:016x}", hasher.finish())
        })
        .collect();
    PowerLossRun {
        cells,
        history,
        objects,
    }
}

/// Writes acknowledged before a power loss come back, whether the node
/// restarts on what its disk kept or another node restores from the
/// bucket. The node dies mid-stream, so some writes were in flight.
#[test]
fn an_acknowledged_write_survives_a_power_loss() {
    let mut acknowledged = 0;
    for seed in 0..6 {
        for successor in ["n0", "n1"] {
            for (acked, log) in power_loss_run(seed, successor).cells {
                acknowledged += acked.len();
                let lost: Vec<&String> =
                    acked.iter().filter(|value| !log.contains(value)).collect();
                assert!(
                    lost.is_empty(),
                    "seed {seed}: {successor} lost acknowledged writes {lost:?}; read {log:?}"
                );
            }
        }
    }
    assert!(
        acknowledged >= 1_000,
        "only {acknowledged} writes were acknowledged"
    );
}

/// A first claim does not land over a lost owner record. The core claims
/// from an owner read that found neither a record nor LTX, and it may act
/// on that read long after it; by then another node may have claimed the
/// cell, shipped LTX, and lost the record (counterexample 8 of the shell
/// catalogue, fleet seed 119056 before the fresh output gate). The claim
/// must be refused and leave the record missing.
#[test]
fn a_first_claim_does_not_land_over_a_lost_record() {
    let sim = Simulation::new(0);
    let store = SimStore::new(StoreFaults::default());
    let domain = sim.domain("n0");
    let (outcome, record) = sim.block_on(&domain, {
        let store = store.clone();
        async move {
            let bucket = crate::sim::io::store::bucket(&store, "");
            let ownership =
                Ownership::Bucket(Arc::new(crate::ownership_store::BucketOwnership::new(
                    bucket.clone(),
                    bucket.clone(),
                    "n0".into(),
                    "generation".into(),
                )));
            // What another node's epoch left once its record was lost.
            bucket
                .put(
                    "cells/do:c0/ltx/e1/0000/0000000000000001-0000000000000001.ltx",
                    b"ltx".to_vec(),
                )
                .await
                .expect("the LTX lands");
            let outcome = ownership
                .cas_owner("do:c0", celld_logic::CasGuard::Absent, 1)
                .await;
            (
                outcome,
                bucket.get("cells/do:c0/own.json").await.expect("a read"),
            )
        }
    });
    assert_eq!(outcome, Ok(celld_logic::CasOutcome::Rejected));
    assert!(record.is_none(), "the claim wrote a record over a lost one");
}
