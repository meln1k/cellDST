// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Nodes that own their cells through the bucket and keep them on a disk,
//! and the power-loss test that reads them back.

use super::coverage::SharedTally;
use super::History;
use crate::actor::{Actor, ActorIdentity, AdmissionLimits, AppHandle, Ownership};
use crate::asyncrt::{self, sim::Domain, sim::DomainOptions, sim::Simulation};
use crate::conformance_sim_cell_host::SimCellHost;
use crate::conformance_sim_store::{SimDisk, SimStore, StoreFaults};
use crate::engine_api::{RequestBody, RuntimeFetch};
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
}

/// The nodes alive now, by name: whom a client or a peer can reach.
pub(super) type Directory = Arc<Mutex<std::collections::BTreeMap<String, StorageNode>>>;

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
}

impl From<Posture> for NodeOptions {
    fn from(posture: Posture) -> Self {
        Self {
            posture,
            epoch_gc: false,
            extras: Extras::default(),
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
}

impl Extras {
    const NAMES: [&'static str; 1] = ["lost-record"];

    fn set(&mut self, name: &str) {
        match name {
            "lost-record" => self.lost_record = true,
            other => panic!("no extra {other}; there are {:?}", Self::NAMES),
        }
    }

    /// The names of the extras that are on.
    pub(super) fn names(&self) -> Vec<&'static str> {
        let on = [self.lost_record];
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
    let (actor, host, manager, follower) = sim.block_on(&domain, async move {
        let host = SimCellHost::start(
            std::path::Path::new("/data"),
            &store,
            &disk,
            options.epoch_gc,
        )
        .expect("the cell host starts");
        let bucket = crate::conformance_sim_store::bucket(&store, "");
        // The probe key doubles as the lease generation, so each process
        // draws its own, as a restarted node does.
        let generation = crate::machine::random_process_generation();
        let ownership = Arc::new(
            crate::ownership_store::BucketOwnership::new(
                bucket.clone(),
                bucket.clone(),
                node.clone(),
                generation.clone(),
            )
            .with_lease_ttl_ms(10_000),
        );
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
            Arc::new(super::peers::SimLogTransport { directory: peers }),
            crate::node_log::eviction_policy_from_env().expect("the default eviction policy"),
        ));
        *actor.node_log.lock().unwrap() = Some(manager.clone());
        (actor, host, manager, follower)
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
                    let mut durability = crate::node_log::DurabilityOwner::new(
                        manager,
                        options.posture == Posture::Fleet,
                    );
                    durability.start_background(Some(background));
                    asyncrt::select! {
                        code = fenced.recv() => format!("halted with code {code:?}"),
                        // A panic ends the actor's thread, and `main` exits
                        // when that thread is gone.
                        stopped = std::panic::AssertUnwindSafe(actor.run(inbox)).catch_unwind() => {
                            match stopped {
                                Ok(()) => "its actor stopped".to_string(),
                                Err(panic) => format!("{ACTOR_PANICKED}: {}", panic_message(&*panic)),
                            }
                        }
                    }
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
    }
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
        .run(async {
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
            )
            .await
        })
        .await;
    match completed.result {
        Ok(response) => {
            let epoch = response
                .headers
                .iter()
                .find(|(name, _)| name == crate::conformance_sim_cell_host::EPOCH_HEADER)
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
