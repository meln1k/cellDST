//! A celld node as a moonpool process.

use super::core_view::{CoreView, HeardPeer};
use super::options::{Mutation, NodeOptions, Posture};
use super::run::{Bundle, Config, Run};
use super::shutdown::{drain_and_seal, judge_stop, preserve_and_seal, Shutdown};
use crate::accept_backoff::AcceptBackoff;
use crate::actor::{
    Actor, ActorHostServices, ActorIdentity, ActorServices, AdmissionLimits, AppHandle,
    DrainPinRegistry, Ownership,
};
use crate::asyncrt::{self, Exec, ProcessGate, ProviderExec};
use crate::cell_host::CellHost;
use crate::sim::io::cell_host::SimCellHost;
use crate::sim::io::store::WorldLink;
use crate::sim::moonpool::clock::WorldWallClock;
use crate::sim::moonpool::wire::{self, Serving, Wire, WireHandoffTransport, WireLogTransport};
use async_trait::async_trait;
use moonpool_sim::Providers as _;
use moonpool_sim::{
    NetworkProvider as _, Process, RandomProvider as _, RebootKind, SimContext, SimulationResult,
    TcpListenerTrait, TimeProvider as _,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

/// Every node's lease TTL (`CELLD_TTL_MS`'s default), which the recovery
/// ladder also backs off by.
pub(super) const LEASE_TTL_MS: u64 = 10_000;

/// How often the waker ticks (`CELLD_WAKER_TICK_MS`, a minute by default):
/// a run lasts 100 s.
pub(super) const WAKER_TICK_MS: u64 = 5_000;

/// The wake scans of `main.rs`: once the node is healthy, the boot scan
/// hints every due entry the elected probe keeps, and then
/// `wake::run_periodic` runs the due scans, the elected waker with its
/// dead-node GC, and the wake-entry cleanup for the life of the process.
pub(super) async fn waker(app: AppHandle, shutdown: Shutdown, node: String) {
    while !app.healthy().await {
        asyncrt::sleep(std::time::Duration::from_millis(10)).await;
    }
    crate::node_boot::boot_wake_scan(
        &shutdown.bucket,
        &shutdown.ownership,
        &node,
        &app.tx,
        WAKER_TICK_MS,
    )
    .await;
    crate::wake::run_periodic(
        shutdown.bucket,
        shutdown.ownership,
        node,
        app.tx,
        WAKER_TICK_MS,
    )
    .await;
}

/// One celld node. The runner boots it again after every kill, and its
/// supervisor, the restart wrapper in [`Process::run`], after every exit.
/// A process's core as the checks watch it: each fact its actor emits goes
/// to its view at the world's wall time, and each `hint!` that strikes it
/// to its coverage tally.
pub(super) struct Watch {
    core: CoreView,
    time: moonpool_sim::SimTimeProvider,
}

impl asyncrt::CoreObserver for Watch {
    fn facts(&self, facts: &[crate::core_audit::Fact]) {
        let at_ms = crate::sim::moonpool::clock::world_wall_ms(&self.time);
        for fact in facts {
            self.core.apply(fact, at_ms);
        }
    }

    fn hint(&self, label: &'static str) {
        self.core.tally.lock().unwrap().hint(label);
    }

    fn shell(&self, note: asyncrt::ShellNote) {
        let at_ms = crate::sim::moonpool::clock::world_wall_ms(&self.time);
        self.core.shell.lock().unwrap().push((at_ms, note));
    }
}

/// The lease TTL of `node` in a run of `options`: the mixed-ttl extra's
/// draw, or [`LEASE_TTL_MS`].
pub(super) fn ttl_of(options: &NodeOptions, node: &str) -> u64 {
    let index = node
        .strip_prefix('n')
        .and_then(|index| index.parse::<usize>().ok());
    index
        .and_then(|index| options.extras.ttl_ms.get(index).copied())
        .filter(|ttl| *ttl > 0)
        .unwrap_or(LEASE_TTL_MS)
}

pub(super) struct CelldNode {
    pub(super) config: Config,
}

#[async_trait]
impl Process<Bundle> for CelldNode {
    fn name(&self) -> &'static str {
        "celld"
    }

    async fn run(&mut self, ctx: &SimContext<Bundle>) -> SimulationResult<()> {
        // A process's shutdown token is a child of the run's. Cancelled at
        // boot, the run is ending (its workload returned, or a stall guard
        // tripped): no supervisor restarts a machine being torn down, so
        // the process does not start, and an exit below cannot loop.
        if ctx.shutdown().is_cancelled() {
            return Ok(());
        }
        let run = Run::shared(ctx.state(), &self.config);
        let ip = ctx.my_ip().to_string();
        // Process `k` of the group is machine `k`, whose node is `nk`. With
        // the scale extra a spawned process takes the next rank of a group a
        // retirement shrank, which can be a live node's: there the machine
        // is named by its host, `10.0.1.(k+1)`, which moonpool never reuses.
        let k = match ctx.my_ip().to_string().rsplit_once('.') {
            Some((_, host)) if self.config.options.extras.scale => {
                host.parse::<usize>().unwrap_or(1) - 1
            }
            _ => ctx.client_id(),
        };
        let bundle = ctx.providers().clone();
        let gate = Arc::new(ProcessGate::default());
        let world = moonpool_sim::SimTimeProvider::new(bundle.world.clone());
        let wall_ms = move || crate::sim::moonpool::clock::world_wall_ms(&world);
        let booted_ms = bundle.providers.time().now().as_millis() as u64;
        let fresh_names = self.config.fresh_names;
        let (core, clock) = run.boot(k, fresh_names, &ip, booted_ms, &gate, wall_ms());
        let node = core.node.clone();
        let process = core.process.clone();
        let disk = crate::node_disk::NodeDisk::new(bundle.providers.storage().clone());
        let services = Arc::new(crate::host_services::HostServices::scripted());
        // SQLite's generator (WAL salts, temporary file names) belongs to
        // the process and seeds itself once from the OS. Each booting node
        // reseeds it from the run's stream, so a run draws the same values
        // on replay. Every node of the run shares it, as do other tests
        // running in this process; celld lets no value it draws decide
        // anything (it calls no SQL `random()`).
        // Never 0, which unseeds it, so the OS would seed it again.
        let prng_seed: std::os::raw::c_int = bundle.providers.random().random::<i32>() | 1;
        // SAFETY: a test control with no connection; it only reseeds.
        unsafe {
            rusqlite::ffi::sqlite3_test_control(
                rusqlite::ffi::SQLITE_TESTCTRL_PRNG_SEED,
                prng_seed,
                std::ptr::null_mut::<rusqlite::ffi::sqlite3>(),
            );
        }
        let exec = ProviderExec::simulated(
            bundle.providers.clone(),
            Arc::new(WorldWallClock::new(bundle.world.clone(), clock)),
            disk.filesystem(),
            services.clone(),
            bundle.providers.random().random::<u64>(),
            gate.clone(),
            Arc::new(Watch {
                core: core.clone(),
                time: moonpool_sim::SimTimeProvider::new(bundle.world.clone()),
            }),
        );
        let dyn_exec: Arc<dyn Exec> = exec.clone();
        services.bind_domain(asyncrt::DomainToken::new(&dyn_exec));
        let wire = Wire {
            net: bundle.providers.network().clone(),
            time: bundle.providers.time().clone(),
        };
        let life = Life {
            trace: ctx.observability().clone(),
            sigterm: ctx.shutdown().clone(),
            options: self.config.options,
            run: run.clone(),
            node: node.clone(),
            ip,
            bundle,
            disk,
            wire,
            core,
        };
        let exited = asyncrt::InDomain::new(dyn_exec.clone(), life.live());
        let over = run.over();
        let reason = asyncrt::select_biased! {
            "an exit that ties the run's end is still the process's exit";
            reason = exited => reason,
            () = over.cancelled() => return Ok(()),
        };
        let delay = ctx.providers().providers.random().random_range(500..3_000);
        let why = if ctx.shutdown().is_cancelled() {
            "on SIGTERM"
        } else {
            "unasked"
        };
        run.note(format!(
            "{process} exited {why}: {reason}; the supervisor restarts it in {delay} ms"
        ));
        run.exited(&process, &node, wall_ms(), &reason);
        run.tally_fault(if why == "unasked" {
            "exit-unasked"
        } else {
            "exit-on-sigterm"
        });
        // `main` exits, and the machine's supervisor starts it again. A
        // process moonpool reboots gracefully would otherwise keep its
        // tasks, its listener among them, until the grace runs out; an exit
        // ends them at once. Dead from here: moonpool drops the rest of its
        // tasks in no order.
        gate.die();
        ctx.crash_self(
            RebootKind::KillKeepCache,
            Some(Duration::from_millis(delay)),
        )?;
        std::future::pending::<()>().await;
        Ok(())
    }
}

/// One process's life, from boot to its exit.
struct Life {
    /// moonpool's timeline, which the core's audit events go to.
    trace: moonpool_sim::SimulationLayerHandle,
    /// The process's SIGTERM, which moonpool's graceful reboot sends.
    sigterm: tokio_util::sync::CancellationToken,
    options: NodeOptions,
    run: Run,
    node: String,
    ip: String,
    bundle: Bundle,
    disk: crate::node_disk::NodeDisk,
    wire: Wire,
    /// What the checks read of this process's core.
    core: CoreView,
}

impl Life {
    /// Boot as `main` does, serve, and return why the process exited.
    async fn live(self) -> String {
        let Self {
            trace,
            sigterm,
            options,
            run,
            node,
            ip,
            bundle,
            disk,
            wire,
            core,
        } = self;
        let store = run.store();
        let client = store.client(WorldLink::new(bundle.world.clone(), &node));
        let bucket = crate::sim::io::store::bucket(&client, "");
        let vfs = disk.vfs_name().to_string();
        let world = moonpool_sim::SimTimeProvider::new(bundle.world.clone());
        let world_ms: crate::sim::io::cell_host::WorldClock =
            Arc::new(move || crate::sim::moonpool::clock::world_wall_ms(&world));
        let clock = run.clock(&node);
        let node_seen_ms: crate::sim::io::cell_host::WorldClock = Arc::new(move || clock.seen_ms());
        let (messages, inbox) = mpsc::unbounded_channel();
        let host = {
            let (client, node, world_ms) = (client.clone(), node.clone(), world_ms.clone());
            let observer = crate::actor::CellObserver::new(messages.clone());
            asyncrt::on_disk(move || {
                SimCellHost::start(
                    std::path::Path::new(super::DATA_DIR),
                    Arc::new(client),
                    &vfs,
                    options.epoch_gc,
                    options.extras.bundles,
                    options.extras.compaction,
                    &node,
                    world_ms.clone(),
                    node_seen_ms,
                    observer,
                )
            })
            .await
            .expect("the cell host starts")
        };
        host.set_wait_until(options.extras.drain_grace_ms > 0);
        host.set_ack_before_proof(options.planted(Mutation::EarlyAck));
        host.set_stuck_proof(options.planted(Mutation::StuckProof));
        if let Some(bug) = options.planted.and_then(Mutation::l0_gc) {
            host.ltx().plant_l0_gc(bug);
        }
        if options.extras.alarms {
            host.set_alarms(true);
            host.set_silent_alarm(options.planted(Mutation::SilentAlarm));
            host.set_unconsumed_alarm(options.planted(Mutation::UnconsumedAlarm));
            // `main.rs` installs the arm gate beside the bucket client.
            let flusher = crate::wake::WakeFlusher::new();
            (flusher.inclusive_retire).store(
                options.planted(Mutation::InclusiveWakeRetire),
                Ordering::SeqCst,
            );
            crate::wake::COLLECTOR_EXACT_ONLY.set(options.planted(Mutation::CollectorExactOnly));
            crate::wake_entry::set_arm_gate(crate::wake_entry::ArmGate {
                bucket: bucket.clone(),
                flusher: Arc::new(flusher),
            });
        }
        run.hosted(&node, &host);
        // The planted bugs that live in the shell's thread-local flags:
        // each boot sets every one, so no run inherits another's.
        crate::node_log::OWN_LOG_LATER_SEQ.set(options.planted(Mutation::OwnLogLaterSeq));
        crate::node_log::MEMBER_NEVER_LONG_DEAD.set(options.planted(Mutation::MemberNeverLongDead));
        crate::node_log::CREDIT_ANY_MEMBER.set(options.planted(Mutation::CreditAnyMember));
        crate::node_log::OWN_PREDECESSOR_LIVE.set(options.planted(Mutation::OwnPredecessorLive));
        crate::node_log::STALE_RECOVERY_CLAIM.set(options.planted(Mutation::StaleRecoveryClaim));
        crate::storage::IGNORE_LOST_FRAMES.set(options.planted(Mutation::IgnoreLostFrames));
        crate::peer_auth::NARROW_CLOCK_WINDOW.set(options.planted(Mutation::NarrowClockWindow));
        let ttl_ms = ttl_of(&options, &node);
        // `main` reads the clean-reload marker its predecessor's preserve
        // left before it builds the actor; only the preserve extra writes
        // one, and a run without it reads nothing.
        let resume_generation = if options.extras.preserve {
            let node = node.clone();
            let resume = asyncrt::on_disk(move || {
                crate::runtime::take_clean_reload_generation(std::path::Path::new("/data"), &node)
            })
            .await;
            run.resumed(&core.process, resume.is_some());
            resume
        } else {
            None
        };
        let generation = crate::machine::random_process_generation();
        let mut ownership = crate::ownership_store::BucketOwnership::new(
            bucket.clone(),
            bucket.clone(),
            node.clone(),
            generation,
        )
        .with_lease_ttl_ms(ttl_ms);
        if options.planted(Mutation::UngappedRepair) {
            ownership = ownership.with_lost_record_epoch_gap(0);
        }
        let ownership = Arc::new(ownership);
        let advertise = format!("{ip}:{}", wire::PORT);
        let (fence, mut fenced) = mpsc::unbounded_channel();
        let peer_auth = Arc::new(crate::peer_auth::PeerAuth::new([0; 32], &node).unwrap());
        let drain_pins = DrainPinRegistry::default();
        let mut actor = Actor::from_environment_with_services(
            AdmissionLimits {
                resident: 4,
                activations: 2,
                evictions: 2,
                releases: 2,
                placement_weight: 1,
            },
            false,
            fence,
            ActorHostServices {
                host: Some(CellHost::Hosted(Arc::new(host.clone()))),
                handoff: Arc::new(WireHandoffTransport { wire: wire.clone() }),
                shared: ActorServices {
                    drain_pins: drain_pins.clone(),
                    ownership: Some(Ownership::Bucket(ownership.clone())),
                    peer_auth: peer_auth.clone(),
                },
            },
            ActorIdentity {
                node: node.clone(),
                advertise: advertise.clone(),
                region: "sim".into(),
            },
            resume_generation,
        )
        .await
        .expect("the actor builds");
        // `CELLD_TTL_MS` is the process's environment, which every node of
        // a run shares: the mixed-ttl extra sets each node's here.
        actor.lease_spec.ttl_ms = ttl_ms;
        let actor_generation = actor.lease_spec.generation.clone();
        let shutdown = Shutdown {
            bucket: bucket.clone(),
            ownership,
            durability: Arc::default(),
            drain_grace_ms: options.extras.drain_grace_ms,
            keep_token: options.planted(Mutation::KeepDrainToken),
            grace_from_hand_off: options.planted(Mutation::GraceFromHandOff),
        };
        let recovered = Arc::new(AtomicBool::new(false));
        let serving = Serving {
            recovering: false,
            eager_handoff_ack: options.planted(Mutation::EagerHandoffAck),
            no_recovery_seal_tail: options.planted(Mutation::NoRecoverySealTail),
            unmarked_stale_owner: options.planted(Mutation::UnmarkedStaleOwner),
        };
        let log = crate::node_boot::NodeLogSpec {
            ltx: host.ltx(),
            transport: Arc::new(WireLogTransport {
                wire,
                auth: peer_auth.clone(),
            }),
            nudge: messages.clone(),
            fleet: options.posture == Posture::Fleet,
            eviction_policy: crate::node_log::eviction_policy_from_env()
                .expect("the eviction policy parses"),
            reread_evicted_bundles: options.planted(Mutation::RereadEvictedBundles),
        };
        let booted = crate::node_boot::boot_node(
            actor,
            &node,
            super::DATA_DIR.into(),
            Some(log),
            |follower| AppHandle {
                tx: messages,
                runtime: None,
                hosted_cells: crate::actor::HostedCellsHandle(Some(Arc::new(host.clone()))),
                reload: crate::generation::reload_channel().0,
                // Only `main`'s routes send with it. Built without root
                // certificates, so a boot reads none from the host's disk.
                peer_http: reqwest::Client::builder()
                    .tls_built_in_root_certs(false)
                    .build()
                    .expect("an HTTP client without TLS roots builds"),
                peer_auth,
                advertise,
                websockets: mpsc::unbounded_channel().0,
                max_outbound_websockets: 0,
                draining: Arc::default(),
                fleet_ready: Arc::default(),
                public_in_flight: Arc::default(),
                drain_pins,
                follower,
                trust_forwarded_headers: false,
                max_request_body_bytes: 1 << 20,
                operation_deadline_ms: 30_000,
            },
            |app, recovery| async {
                // The listener comes up before recovery, as `main`'s
                // recovery listener does, serving only seal and tail until
                // the node recovers.
                let listener = (bundle.providers.network())
                    .bind(&format!("{ip}:{}", wire::PORT))
                    .await
                    .map_err(|error| anyhow::anyhow!("bind failed: {error}"))?;
                asyncrt::spawn(serve(
                    listener,
                    app,
                    serving,
                    recovered.clone(),
                    core.clone(),
                    world_ms.clone(),
                ))
                .detach();
                // `main` takes SIGTERM only once it has recovered its
                // predecessor's log; before that the signal ends the process.
                asyncrt::select! {
                    recovered = recovery => recovered,
                    () = sigterm.cancelled() => Err(anyhow::anyhow!("stopped before it recovered")),
                }
            },
        )
        .await;
        let crate::node_boot::BootedNode {
            actor,
            app,
            durability,
        } = match booted {
            Ok(booted) => booted,
            // Only a recovery fails a boot: a refusal, a bind or a SIGTERM.
            Err(error) => return format!("{error:#}"),
        };
        recovered.store(true, Ordering::SeqCst);
        *shutdown.durability.lock().unwrap() = durability;
        if options.extras.alarms {
            asyncrt::spawn(waker(app.clone(), shutdown.clone(), node.clone())).detach();
        }
        // SIGTERM drains the node while its core runs on, as `main` does.
        let stop = async {
            sigterm.cancelled().await;
            let sigterm_ms = world_ms();
            run.sigterm(
                &core.process,
                &node,
                sigterm_ms,
                options.extras.drain_grace_ms,
            );
            if run.take_preserve(&node) {
                let generation = actor_generation.clone();
                let preserved = preserve_and_seal(&app, &shutdown, &host, &node, &generation).await;
                let reason = format!("preserved: {:?}", preserved.marker);
                run.preserved(super::timeline::PreserveStop {
                    process: core.process.clone(),
                    node: node.clone(),
                    sigterm_ms,
                    exit_ms: world_ms(),
                    preserved,
                });
                return reason;
            }
            let stop = drain_and_seal(&app, &shutdown, &node).await;
            let now_ms = bundle.providers.time().now().as_millis() as u64;
            run.catch_up(&trace);
            let at = (sigterm_ms, world_ms());
            let (findings, left) = judge_stop(&run.store(), &node, &stop, &core, now_ms, at);
            for finding in findings {
                run.watch(finding);
            }
            left.into_iter().for_each(|left| run.left_record(left));
            stop.reason()
        };
        let reason = asyncrt::select! {
            code = fenced.recv() => format!("halted with code {code:?}"),
            // A panic ends the core, and `main` exits when the core does.
            stopped = crate::node_boot::run_core(actor, inbox) => stopped.to_string(),
            stopped = stop => stopped,
        };
        drop(shutdown.durability.lock().unwrap().take());
        reason
    }
}

/// Serve every connection to `listener` as `main`'s internal listener does,
/// answering only seal and tail until `recovered`, count each peer request
/// in `core`'s tally and keep each answer in its `heard`.
async fn serve(
    listener: impl TcpListenerTrait,
    app: AppHandle,
    serving: Serving,
    recovered: Arc<AtomicBool>,
    core: CoreView,
    world_ms: crate::sim::io::cell_host::WorldClock,
) {
    let mut backoff = AcceptBackoff::new("internal", "accept_failed");
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                backoff.failed(error);
                backoff.pause().await;
                continue;
            }
        };
        backoff.accepted();
        // A connection answers as the process stood when it accepted it,
        // so its exchanges are judged against that too.
        let recovered = recovered.load(Ordering::SeqCst);
        let serving = Serving {
            recovering: !recovered,
            ..serving
        };
        let (app, core) = (app.clone(), core.clone());
        let world_ms = world_ms.clone();
        asyncrt::spawn(async move {
            let seen = |path: &str| {
                if path.starts_with("/peer/") {
                    core.tally.lock().unwrap().peer_request(path);
                }
            };
            let heard = |heard: wire::Heard<'_>| {
                let heard = HeardPeer::of(&heard, world_ms(), recovered);
                core.heard.lock().unwrap().push(heard);
            };
            wire::serve_connection(&app, serving, &seen, &heard, stream).await;
        })
        .detach();
    }
}
