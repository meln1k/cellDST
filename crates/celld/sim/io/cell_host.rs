// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The scripted cell host, `crate::sim::io::cell_host`.
//!
//! The deterministic worlds drive the actor through `CellHost::Scripted`: a
//! host that runs cells without V8, over the real replicator and a simulated
//! bucket and disk. A cell is a SQLite database with celld's own schema,
//! opened through the node disk's VFS, and its handler is a script:
//!
//! - `POST` appends the request body to the cell's log and answers with the
//!   write position, which the shell holds behind the output gate.
//! - `GET` answers the whole log, comma-separated.
//!
//! Everything below the handler is the production path: `restore_cell`
//! activates the epoch through `LtxRepl`, the output gate waits on the
//! replicator's durability proof, and a stop evicts, rebases, closes or
//! discards the replica exactly as `RuntimeManager::stop_cell` does.
//!
//! With `set_alarms`, a `PUT` arms the cell's alarm through celld's own
//! alarm row, wake identity (`storage/wake_record.rs`) and arm-time
//! wake-entry gate, and the alarm handler appends a marker and consumes it.
//! Without it the host reports no alarm and refuses to fire.

//! Only the in-crate tests drive an actor through it.

use crate::engine_api::{HttpResponse, RuntimeFetch, StopMode};
use crate::ltx_repl::{CompactionConfig, LtxConfig, LtxRepl};
use crate::replication::ActivationOptions;
use anyhow::{anyhow, Context as _};
use rusqlite::OptionalExtension as _;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// The response header that names the epoch whose runtime answered.
pub const EPOCH_HEADER: &str = "x-sim-epoch";

/// How long an append's work runs on after its answer, with a drain grace,
/// mostly: shorter than the shortest grace, so a drain that waits its
/// grace out never cuts it.
const WAIT_UNTIL_MS: u64 = 1_000;

/// The longest an append's work runs on: one append in four draws its
/// length up to this, longer than the longest grace, so a drain's grace
/// can end with work running and the core cancels it
/// (`end_drain_grace`).
const LONG_WAIT_UNTIL_MS: u64 = 15_000;

/// One node's scripted cell host. Clones share the node.
#[derive(Clone)]
pub struct SimCellHost {
    inner: Arc<HostInner>,
}

struct HostInner {
    data_dir: PathBuf,
    vfs: String,
    ltx: Arc<LtxRepl>,
    cells: Mutex<BTreeMap<String, Resident>>,
    /// A planted bug: the output gate starts the durability proof and
    /// releases the answer without waiting for it.
    ack_before_proof: std::sync::atomic::AtomicBool,
    /// Whether cells keep alarms (`set_alarms`).
    alarms: std::sync::atomic::AtomicBool,
    /// A planted bug: an alarm handler consumes its alarm and writes nothing.
    silent_alarm: std::sync::atomic::AtomicBool,
    /// Each alarm handler this host ran.
    fired: Arc<Mutex<Vec<Fired>>>,
    /// A planted bug: an alarm handler appends its marker and leaves the
    /// alarm unconsumed.
    unconsumed_alarm: std::sync::atomic::AtomicBool,
    /// A planted bug: no durability proof of `do:c0` ever settles.
    stuck_proof: std::sync::atomic::AtomicBool,
    /// When each cell's runtime stopped and each `waitUntil` ran
    /// (`Lifecycle`), for the grace check.
    lifecycle: Arc<Mutex<Lifecycle>>,
    world_ms: WorldClock,
    /// The highest reading the node's own clock has given.
    node_seen_ms: WorldClock,
    /// The node's services, whose wake-entry gate decides coverage; held
    /// so the actor can ask outside the node's tasks, as a drop does.
    services: Arc<crate::host_services::HostServices>,
    /// Whether an append leaves work running after its answer
    /// (`set_wait_until`).
    wait_until: std::sync::atomic::AtomicBool,
    /// Where the host reports what a turn learns of a cell, as `main`
    /// gives the runtime its observer: an alarm a cell starts with or a
    /// turn moves (only with alarms on), and a database that failed an I/O
    /// call.
    observer: crate::actor::CellObserver,
}

/// One alarm handler the host ran.
#[derive(Clone, Debug)]
pub struct Fired {
    pub cell: String,
    /// The value of the write that armed it.
    pub token: String,
    pub at_ms: i64,
    /// The simulation's wall clock when it ran, which no step moves.
    pub world_ms: i64,
    /// The highest reading the node's own wall clock had given by then,
    /// the one its core fired the alarm on among them. A step back after
    /// that reading does not lower it.
    pub node_ms: i64,
}

/// When a host's cells stopped and its `waitUntil` work ran, on the
/// simulation's wall clock.
#[derive(Clone, Debug, Default)]
pub struct Lifecycle {
    /// Each `waitUntil`: its cell, the epoch of the runtime it ran on,
    /// when it began, and when it settles.
    pub work: Vec<(String, Option<u64>, i64, i64)>,
    /// Each runtime stop: its cell, its epoch and when it began.
    pub stops: Vec<(String, u64, i64)>,
    /// Each runtime start that served a read: its cell, its epoch, when it
    /// started and the log its database held as it opened ([`Opened`]).
    pub starts: Vec<(String, u64, i64, Vec<String>)>,
}

/// What a runtime appended since it started, until its first read gives
/// the log it opened on: that read's log less those appends. A read in the
/// step that opens the database would take storage calls of its own and
/// move the run's trace; the first read takes them anyway.
#[derive(Debug, Default)]
struct Opened {
    started_ms: i64,
    appended: Vec<String>,
    /// The first read came, or the appends went astray of it.
    done: bool,
}

/// A [`SimCellHost`] as a run's checks see it ([`SimCellHost::view`]).
#[derive(Clone)]
pub struct HostView {
    fired: Arc<Mutex<Vec<Fired>>>,
    lifecycle: Arc<Mutex<Lifecycle>>,
    host: std::sync::Weak<HostInner>,
}

impl HostView {
    /// Each alarm handler the host ran, in order.
    pub fn fired(&self) -> Vec<Fired> {
        self.fired.lock().unwrap().clone()
    }

    /// When the host's cells stopped and its `waitUntil` work ran.
    pub fn lifecycle(&self) -> Lifecycle {
        self.lifecycle.lock().unwrap().clone()
    }

    /// Whether the host's process still runs.
    pub fn alive(&self) -> bool {
        self.host.strong_count() > 0
    }

    /// Whether the host lives and runs a cell now.
    pub fn runs_cells(&self) -> bool {
        (self.host.upgrade()).is_some_and(|host| !host.cells.lock().unwrap().is_empty())
    }
}

/// A started cell: its open database, and whether requests may reach it.
#[derive(Clone)]
struct Resident {
    epoch: u64,
    published: bool,
    /// The cell's database. A job on it runs through `asyncrt::on_disk`
    /// with the lock taken first, because a storage job must not wait for
    /// a lock another suspended job holds.
    connection: Database,
    /// The cell's alarm as its database last held it, refreshed after each
    /// write, as the engine's registry holds it: the actor reads it
    /// synchronously, where no storage call may run.
    alarm: Arc<Mutex<celld_logic::wake::AlarmSnapshot>>,
    /// What the runtime opened on, until its first read ([`Opened`]).
    opened: Arc<Mutex<Opened>>,
}

type Database = Arc<tokio::sync::Mutex<Open>>;

/// An open SQLite connection. Closing one checkpoints and syncs, which are
/// storage calls, so a live node closes it in a storage job ([`Open::close`]);
/// a dead process's remains drop it as a crash cuts it off
/// (`disk_bridge::crashed`).
struct Open(Option<rusqlite::Connection>);

impl Open {
    /// Close the connection here, in the storage job that runs this.
    fn close(&mut self) {
        drop(self.0.take());
    }
}

/// Take `cell`'s database for a job. A stop that took the lock first has
/// closed it, so the job fails as the engine fails a request whose runtime
/// stopped under it.
async fn lock_open(
    connection: Database,
    cell: &str,
) -> anyhow::Result<tokio::sync::OwnedMutexGuard<Open>> {
    let open = connection.lock_owned().await;
    anyhow::ensure!(open.0.is_some(), "cell runtime stopped: {cell}");
    Ok(open)
}

impl std::ops::Deref for Open {
    type Target = rusqlite::Connection;

    fn deref(&self) -> &rusqlite::Connection {
        self.0.as_ref().expect("a closed cell database is not used")
    }
}

impl std::ops::DerefMut for Open {
    fn deref_mut(&mut self) -> &mut rusqlite::Connection {
        self.0.as_mut().expect("a closed cell database is not used")
    }
}

/// The bundle loop's interval (`CELLD_LOG_FLUSH_MS`, 2 s by default) with
/// the fleet's **bundles** extra: a session passes the 512 bundles its row
/// index holds within a minute. Without it no bundle is written.
const BUNDLE_FLUSH_MS: u64 = 100;

/// The world's wall clock, for what the checks time.
pub type WorldClock = Arc<dyn Fn() -> i64 + Send + Sync>;

impl SimCellHost {
    /// Start a node's host over its bucket client `store` and its disk's
    /// SQLite VFS `vfs`, keeping cells under `data_dir`, tiering writes into
    /// bundles with `bundles`, compacting L1 objects with `compaction`, and
    /// reporting to `observer`. Runs in the node's domain, which the replicator's loops
    /// belong to.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        data_dir: &Path,
        store: Arc<dyn object_store::ObjectStore>,
        vfs: &str,
        epoch_gc: bool,
        bundles: bool,
        compaction: bool,
        node: &str,
        world_ms: WorldClock,
        node_seen_ms: WorldClock,
        observer: crate::actor::CellObserver,
    ) -> anyhow::Result<Self> {
        crate::asyncrt::fs()
            .create_dir_all(data_dir)
            .with_context(|| format!("create {}", data_dir.display()))?;
        let ltx = LtxRepl::start_with_store_on_vfs(
            data_dir,
            store,
            // Additive L1 compaction, with production's trigger scaled to a
            // short run's histories, as the core simulator scales it.
            compaction.then_some(CompactionConfig {
                min_txids: 4,
                min_bytes: 64 << 20,
                concurrency: 2,
            }),
            if bundles { BUNDLE_FLUSH_MS } else { 0 },
            vfs,
            LtxConfig {
                // A paged restore needs a chain far larger than any
                // scripted cell writes.
                paged_restore: false,
                // With no grace, an owner deletes a superseded epoch as
                // soon as its plan allows, which a short run can reach.
                epoch_gc_grace_ms: epoch_gc.then_some(0),
                // With no grace, L0 GC deletes the L0 objects an L1 covers
                // on the first maintenance tick after the fold.
                l0_gc_grace_ms: Some(0),
                ..LtxConfig::from_env()
            },
            node,
        );
        // As `Replication::start` does, before the core reads the disk.
        ltx.prune_superseded_at_boot();
        Ok(Self {
            inner: Arc::new(HostInner {
                data_dir: data_dir.to_path_buf(),
                vfs: vfs.to_string(),
                ltx: Arc::new(ltx),
                cells: Mutex::new(BTreeMap::new()),
                ack_before_proof: Default::default(),
                alarms: Default::default(),
                silent_alarm: Default::default(),
                fired: Default::default(),
                unconsumed_alarm: Default::default(),
                stuck_proof: Default::default(),
                lifecycle: Default::default(),
                world_ms,
                node_seen_ms,
                services: crate::asyncrt::services(),
                wait_until: Default::default(),
                observer,
            }),
        })
    }

    /// Plant the stuck-proof bug; see `HostInner`.
    pub fn set_stuck_proof(&self, stuck: bool) {
        self.inner
            .stuck_proof
            .store(stuck, std::sync::atomic::Ordering::SeqCst);
    }

    /// Plant the unconsumed-alarm bug; see `HostInner`.
    pub fn set_unconsumed_alarm(&self, unconsumed: bool) {
        self.inner
            .unconsumed_alarm
            .store(unconsumed, std::sync::atomic::Ordering::SeqCst);
    }

    /// Plant the early-acknowledgement bug; see `HostInner`.
    pub fn set_ack_before_proof(&self, early: bool) {
        self.inner
            .ack_before_proof
            .store(early, std::sync::atomic::Ordering::SeqCst);
    }

    /// Give cells alarms. A `PUT` of `<value>@<at_ms>` appends `value` and
    /// arms the cell's alarm for `at_ms` in one transaction, as
    /// `storage.setAlarm` writes it, and answers once the arm-time
    /// wake-entry gate (`wake_entry.rs`) has published its entry. The alarm
    /// handler appends `<value>!` and consumes the alarm. Off, a host
    /// behaves as it did before alarms existed, down to the bytes it writes.
    pub fn set_alarms(&self, on: bool) {
        self.inner
            .alarms
            .store(on, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether an append leaves work running after its answer, as a
    /// `waitUntil` does. The `grace` extra turns it on, so a drain or a
    /// move has work to wait for.
    pub fn set_wait_until(&self, on: bool) {
        self.inner
            .wait_until
            .store(on, std::sync::atomic::Ordering::SeqCst);
    }

    fn alarms(&self) -> bool {
        self.inner.alarms.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Where alarms go, as the engine reports them apart from the
    /// observation an activity's end carries: the one a cell starts with,
    /// and each one a turn moves to another time (`runtime.rs`,
    /// `turn_reporter`). A host without alarms reports none.
    fn alarm_observer(&self) -> Option<crate::actor::CellObserver> {
        self.alarms().then(|| self.inner.observer.clone())
    }

    /// What a job on a cell's database calls after its last call: if that
    /// call failed an I/O call, mark the database failed and report it, as
    /// the engine's turn reporter does when the turn ends
    /// (`storage::note_io_failure`, `runtime.rs`'s `turn_reporter`).
    fn io_note(&self, cell: &str, epoch: u64) -> impl FnOnce(&rusqlite::Connection) + Send {
        let (ltx, observer) = (self.inner.ltx.clone(), self.inner.observer.clone());
        let cell = cell.to_string();
        move |connection| {
            if crate::storage::failed_io(connection) {
                ltx.mark_failed(&cell, epoch);
                observer.storage_failed(cell, epoch);
            }
        }
    }

    /// Plant the silent-alarm bug; see `HostInner`.
    pub fn set_silent_alarm(&self, silent: bool) {
        self.inner
            .silent_alarm
            .store(silent, std::sync::atomic::Ordering::SeqCst);
    }

    /// Each alarm handler this host ran, in order.
    pub fn fired(&self) -> Vec<Fired> {
        self.inner.fired.lock().unwrap().clone()
    }

    /// What a run's checks keep of this host: its fired alarms, and its
    /// resident cells while the host lives. It holds nothing of the host.
    pub fn view(&self) -> HostView {
        HostView {
            fired: self.inner.fired.clone(),
            lifecycle: self.inner.lifecycle.clone(),
            host: Arc::downgrade(&self.inner),
        }
    }

    /// The node's replicator, which its node log ships and recovers through.
    pub fn ltx(&self) -> Arc<LtxRepl> {
        self.inner.ltx.clone()
    }

    /// The cells running here now.
    pub fn resident_cells(&self) -> Vec<String> {
        self.inner.cells.lock().unwrap().keys().cloned().collect()
    }

    fn db_path(&self, cell: &str, epoch: u64) -> PathBuf {
        self.inner
            .data_dir
            .join(cell)
            .join("ltx")
            .join(format!("e{epoch}"))
            .join("db.sqlite")
    }

    /// The published runtime of `cell`: its database and its epoch.
    fn published(&self, cell: &str) -> anyhow::Result<Resident> {
        let cells = self.inner.cells.lock().unwrap();
        cells
            .get(cell)
            .filter(|resident| resident.published)
            .cloned()
            .ok_or_else(|| anyhow!("cell runtime is not published: {cell}"))
    }

    /// The first read of `cell`'s runtime at `epoch` answered `log`: note
    /// the log the runtime opened on, unless its appends since are not the
    /// read's tail, which a write that failed after its commit leaves.
    fn opened_on(&self, cell: &str, epoch: u64, opened: &Mutex<Opened>, log: &str) {
        let mut opened = opened.lock().unwrap();
        if std::mem::replace(&mut opened.done, true) {
            return;
        }
        let log: Vec<String> = (log.split(',').filter(|value| !value.is_empty()))
            .map(str::to_string)
            .collect();
        let Some(before) = log.len().checked_sub(opened.appended.len()) else {
            return;
        };
        if log[before..] != opened.appended[..] {
            return;
        }
        (self.inner.lifecycle.lock().unwrap().starts).push((
            cell.to_string(),
            epoch,
            opened.started_ms,
            log[..before].to_vec(),
        ));
    }

    /// Remove the runtime of `cell` at `epoch` and close its database, once
    /// the jobs already on it finish. A caller that stops waiting before
    /// the lock leaves the runtime in place; after it, the close runs on.
    async fn take_runtime(&self, cell: &str, epoch: u64) {
        let connection = (self.inner.cells.lock().unwrap().get(cell))
            .filter(|resident| resident.epoch == epoch)
            .map(|resident| resident.connection.clone());
        let Some(connection) = connection else {
            return;
        };
        let mut open = connection.clone().lock_owned().await;
        {
            let mut cells = self.inner.cells.lock().unwrap();
            if (cells.get(cell))
                .is_some_and(|resident| Arc::ptr_eq(&resident.connection, &connection))
            {
                cells.remove(cell);
            }
        }
        crate::asyncrt::on_disk(move || open.close()).await;
    }

    pub(crate) async fn fetch_cell_for_world(
        &self,
        cell: String,
        _name: Option<String>,
        request: crate::engine_api::RuntimeFetch,
        _cancel: Option<tokio::sync::oneshot::Receiver<()>>,
        settled: crate::js::EventSettled,
    ) -> anyhow::Result<crate::engine_api::HttpResponse> {
        // With the `grace` extra, an append leaves work running after its
        // answer, as a `waitUntil` does, so a drain or a move has work to
        // wait for: mostly shorter than the shortest grace, sometimes longer
        // than the longest. Without the extra no task is spawned and no
        // length drawn, and the run's trace does not change.
        if request.method == "POST"
            && self
                .inner
                .wait_until
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            let began_ms = (self.inner.world_ms)();
            let wait_ms = match moonpool_sim::sim_random_range_or_default(0..4_u64) {
                0 => moonpool_sim::sim_random_range_or_default(WAIT_UNTIL_MS..LONG_WAIT_UNTIL_MS),
                _ => WAIT_UNTIL_MS,
            };
            let epoch = self.published(&cell).ok().map(|resident| resident.epoch);
            (self.inner.lifecycle.lock().unwrap().work).push((
                cell.clone(),
                epoch,
                began_ms,
                began_ms + wait_ms as i64,
            ));
            crate::asyncrt::spawn(async move {
                crate::asyncrt::sleep(std::time::Duration::from_millis(wait_ms)).await;
                drop(settled);
            })
            .detach();
        }
        let resident = self.published(&cell)?;
        let RuntimeFetch { method, body, .. } = request;
        if method == "PUT" && self.alarms() {
            return self.arm(&cell, resident, body.bytes()).await;
        }
        let Resident {
            epoch,
            connection,
            alarm,
            opened,
            ..
        } = resident;
        let note_io = self.io_note(&cell, epoch);
        let connection = lock_open(connection, &cell).await?;
        let alarms = self.alarms();
        let body = body.bytes().to_vec();
        let appended = (method == "POST").then(|| String::from_utf8_lossy(&body).into_owned());
        let of = cell.clone();
        let (body, write_position, observed_position) = crate::asyncrt::on_disk(move || {
            let answered = answer(
                &connection,
                &cell,
                &method,
                &body,
                alarms.then_some(&*alarm),
            );
            note_io(&connection);
            answered
        })
        .await?;
        match appended {
            Some(value) => opened.lock().unwrap().appended.push(value),
            None => self.opened_on(&of, epoch, &opened, &String::from_utf8_lossy(&body)),
        }
        Ok(HttpResponse {
            status: 200,
            body,
            stream: None,
            // The epoch that ran the handler, for the checks: a world reads
            // it to hold an answer against the owner record.
            headers: vec![(EPOCH_HEADER.to_string(), epoch.to_string())],
            websocket: None,
            write_position,
            observed_position,
        })
    }
    /// The `PUT` handler: append and arm in one transaction, then hold the
    /// answer until the wake entry that covers the alarm has landed.
    async fn arm(
        &self,
        cell: &str,
        resident: Resident,
        body: &[u8],
    ) -> anyhow::Result<HttpResponse> {
        let Resident {
            epoch,
            connection,
            alarm,
            opened,
            ..
        } = resident;
        let note_io = self.io_note(cell, epoch);
        let body = String::from_utf8_lossy(body).into_owned();
        let (value, at_ms) = body
            .rsplit_once('@')
            .and_then(|(value, at_ms)| Some((value.to_string(), at_ms.parse::<i64>().ok()?)))
            .ok_or_else(|| anyhow!("a PUT body is <value>@<at_ms>: {body}"))?;
        let appended = value.clone();
        let connection = lock_open(connection, cell).await?;
        let scope = cell.to_string();
        let generation = crate::storage::alarm_generation();
        let observe = self.alarm_observer();
        let (snapshot, position) = crate::asyncrt::on_disk(move || {
            let armed = (|| {
                crate::storage::atomically(&connection, |c| {
                    append_log(c, &value)?;
                    crate::storage::arm_alarm(c, &scope, at_ms, generation)?;
                    c.prepare_cached("DELETE FROM sim_alarm")?.execute([])?;
                    c.prepare_cached("INSERT INTO sim_alarm(token) VALUES (?1)")?
                        .execute([&value])?;
                    Ok(())
                })?;
                let position = write_position(&connection)?;
                let snapshot =
                    crate::storage::wake_record::snapshot(&connection, &scope, position)?;
                moved(&alarm, snapshot, observe.as_ref(), &scope);
                anyhow::Ok((snapshot, position))
            })();
            note_io(&connection);
            armed
        })
        .await?;
        opened.lock().unwrap().appended.push(appended);
        // `setAlarm` resolves on the committed write; the response edge
        // waits for the wake entry (`spawn_arm_gate` in `js.rs`). A failed
        // gate fails the answer, but the write stays committed, so the error
        // carries its position as the engine's does (`fail_in_turn_error`):
        // the output gate must prove it before a reader reveals it.
        if let Some(gate) = crate::wake_entry::launch_arm_gate(cell, snapshot) {
            let failure = match gate.await {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(anyhow!("{error}")),
                Err(_) => Some(anyhow!("the wake entry PUT was dropped")),
            };
            if let Some(error) = failure {
                return Err(crate::engine_api::fail_in_turn_error(
                    error,
                    (Some(position), None),
                ));
            }
        }
        Ok(HttpResponse {
            status: 200,
            body: b"armed".to_vec(),
            stream: None,
            headers: vec![(EPOCH_HEADER.to_string(), epoch.to_string())],
            websocket: None,
            write_position: Some(position),
            observed_position: None,
        })
    }

    /// The cell's alarm as its database last held it, with the identity of
    /// the installation; none when the cell is not running here.
    fn snapshot(&self, cell: &str) -> celld_logic::wake::AlarmSnapshot {
        let cells = self.inner.cells.lock().unwrap();
        let Some(resident) = cells.get(cell) else {
            return celld_logic::wake::AlarmSnapshot::without_wake(None);
        };
        let alarm = *resident.alarm.lock().unwrap();
        alarm
    }

    /// Whether a wake entry covers `alarm`, as `CellRuntime::alarm_covered`
    /// decides it.
    fn covered(&self, cell: &str, alarm: celld_logic::wake::AlarmSnapshot) -> bool {
        if alarm.at_ms().is_none() {
            return true;
        }
        let gate = self.inner.services.wake_entry().gate.get();
        gate.is_some_and(|gate| gate.flusher.covered(cell, alarm))
    }

    pub(crate) fn local_reload_cells(&self) -> anyhow::Result<Vec<celld_logic::LocalCell>> {
        Ok(self.inner.ltx.local_cells())
    }

    pub(crate) async fn restore_cell(
        &self,
        cell: &str,
        spec: &celld_logic::RestoreSpec,
    ) -> anyhow::Result<celld_logic::RestoreOutcome> {
        let activated = self
            .inner
            .ltx
            .activate_with(
                ActivationOptions {
                    cell,
                    epoch: spec.epoch,
                    fresh: spec.fresh,
                    took_over: spec.took_over,
                    resume_local: spec.resume_local,
                    prior: spec.prior.clone(),
                },
                false,
            )
            .await?;
        let expected = self.db_path(cell, spec.epoch);
        anyhow::ensure!(
            activated.path == expected,
            "replication restored {} instead of {}",
            activated.path.display(),
            expected.display()
        );
        // `RuntimeManager::restored_alarm`: the armed alarm the restored
        // database holds, read by path before the runtime opens it.
        let persisted = match self.alarms() {
            true => {
                let (path, scope) = (expected.to_string_lossy().into_owned(), cell.to_string());
                let vfs = self.inner.vfs.clone();
                crate::asyncrt::on_disk(move || {
                    crate::storage::persisted_alarm(&path, &scope, Some(&vfs))
                })
                .await
            }
            false => None,
        };
        let alarm = if self.alarms() {
            persisted
                .filter(|(at_ms, ..)| *at_ms >= 0)
                .map(|(at_ms, ..)| celld_logic::RestoredAlarm {
                    at_ms,
                    covered: self.covered(
                        cell,
                        celld_logic::wake::AlarmSnapshot::without_wake(Some(at_ms)),
                    ),
                })
        } else {
            None
        };
        Ok(celld_logic::RestoreOutcome {
            restored: activated.restored,
            alarm,
        })
    }

    pub(crate) async fn start_cell(
        &self,
        cell: String,
        epoch: u64,
        _fresh: bool,
    ) -> anyhow::Result<celld_logic::isolate::HeapId> {
        anyhow::ensure!(
            !self.inner.cells.lock().unwrap().contains_key(&cell),
            "cell runtime already exists: {cell}"
        );
        let path = self.db_path(&cell, epoch);
        let (vfs, alarms, scope) = (self.inner.vfs.clone(), self.alarms(), cell.clone());
        let (connection, alarm) = crate::asyncrt::on_disk(move || {
            let connection = rusqlite::Connection::open_with_flags_and_vfs(
                &path,
                rusqlite::OpenFlags::default(),
                &vfs,
            )
            .with_context(|| format!("open {}", path.display()))?;
            crate::storage::schema(&connection)?;
            connection.execute_batch("CREATE TABLE IF NOT EXISTS sim_log(v TEXT NOT NULL)")?;
            if alarms {
                // The writer identity the epoch's alarm installations carry,
                // as the engine installs it when it opens a cell.
                crate::storage::wake_record::initialize(&connection, &scope, epoch)?;
                connection
                    .execute_batch("CREATE TABLE IF NOT EXISTS sim_alarm(token TEXT NOT NULL)")?;
            }
            let alarm = read_alarm(&connection, &scope);
            anyhow::Ok((connection, alarm))
        })
        .await?;
        let mut connection = Open(Some(connection));
        if self.inner.cells.lock().unwrap().contains_key(&cell) {
            crate::asyncrt::on_disk(move || connection.close()).await;
            anyhow::bail!("cell runtime already exists: {cell}");
        }
        let opened = Opened {
            started_ms: (self.inner.world_ms)(),
            ..Default::default()
        };
        if let Some(observer) = self.alarm_observer() {
            observer.alarm_moved(cell.clone(), alarm);
        }
        let mut cells = self.inner.cells.lock().unwrap();
        cells.insert(
            cell,
            Resident {
                epoch,
                published: false,
                connection: Arc::new(tokio::sync::Mutex::new(connection)),
                alarm: Arc::new(Mutex::new(alarm)),
                opened: Arc::new(Mutex::new(opened)),
            },
        );
        // One isolate holds every scripted cell.
        Ok(celld_logic::isolate::HeapId::new(1))
    }

    pub(crate) async fn swap_out_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        self.take_runtime(cell, epoch).await;
        Ok(())
    }

    pub(crate) fn publish_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        let mut cells = self.inner.cells.lock().unwrap();
        match cells.get_mut(cell) {
            Some(resident) if resident.epoch == epoch && !resident.published => {
                resident.published = true;
                Ok(())
            }
            _ => Err(anyhow!("no started cell runtime for {cell} epoch {epoch}")),
        }
    }

    pub(crate) async fn ensure_durable(
        &self,
        cell: &str,
        epoch: u64,
        revocable: bool,
    ) -> anyhow::Result<()> {
        self.inner.ltx.handoff_gate(cell, epoch, revocable).await
    }

    pub(crate) async fn await_durable(
        &self,
        cell: &str,
        epoch: u64,
        position: u64,
    ) -> anyhow::Result<(u64, celld_logic::ProofSource)> {
        if self
            .inner
            .ack_before_proof
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            let (ltx, cell) = (self.inner.ltx.clone(), cell.to_string());
            crate::asyncrt::spawn(async move {
                let _ = ltx.await_durable(&cell, epoch, position).await;
            })
            .detach();
            return Ok((position, celld_logic::ProofSource::Bucket));
        }
        if cell == "do:c0" && (self.inner.stuck_proof).load(std::sync::atomic::Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.inner.ltx.await_durable(cell, epoch, position).await
    }

    pub(crate) async fn stop_cell(
        &self,
        cell: &str,
        epoch: u64,
        mode: StopMode,
    ) -> anyhow::Result<()> {
        let at_ms = (self.inner.world_ms)();
        (self.inner.lifecycle.lock().unwrap().stops).push((cell.to_string(), epoch, at_ms));
        self.take_runtime(cell, epoch).await;
        let ltx = &self.inner.ltx;
        match mode {
            StopMode::Evict {
                preserve_local,
                abandon,
            } => ltx
                .evict(cell, epoch, preserve_local, abandon.as_deref())
                .await
                .map(|_| ()),
            StopMode::Rebase => ltx.release(cell, epoch).await,
            StopMode::CloseInPlace => ltx.close_in_place(cell, epoch).await,
            StopMode::Discard => {
                ltx.discard(cell, epoch).await;
                Ok(())
            }
        }
    }

    /// Call `f` with the cell's alarm and whether a wake entry covers it,
    /// under the alarm's cache lock, which a turn reports under (`moved`),
    /// as `CellRuntime::with_alarm_snapshot` holds the engine's registry
    /// lock: an activity's end sent from `f` cannot overtake a newer report.
    pub(crate) fn with_alarm<T>(
        &self,
        cell: &str,
        f: impl FnOnce(celld_logic::wake::AlarmSnapshot, bool) -> T,
    ) -> T {
        let none = celld_logic::wake::AlarmSnapshot::without_wake(None);
        let cache = (self.alarms())
            .then(|| {
                self.inner
                    .cells
                    .lock()
                    .unwrap()
                    .get(cell)
                    .map(|r| r.alarm.clone())
            })
            .flatten();
        let Some(cache) = cache else {
            return f(none, true);
        };
        let alarm = cache.lock().unwrap();
        f(*alarm, self.covered(cell, *alarm))
    }

    /// The alarm handler: it runs if the cell's alarm is due by
    /// `scheduled_ms` or now, appends `<value>!` for the write that armed
    /// it, and consumes the alarm, as `finish_alarm_handler` does for a
    /// handler that succeeded. Returns the alarm that stands after it,
    /// whether a wake entry covers that, and the position of the write.
    pub(crate) async fn fire_alarm(
        &self,
        _op: celld_logic::OpId,
        cell: String,
        scheduled_ms: i64,
    ) -> anyhow::Result<(celld_logic::wake::AlarmSnapshot, bool, Option<u64>)> {
        anyhow::ensure!(self.alarms(), "the scripted host runs no alarms: {cell}");
        let Resident {
            epoch,
            connection,
            alarm,
            opened,
            ..
        } = self.published(&cell)?;
        let note_io = self.io_note(&cell, epoch);
        let due_by = scheduled_ms.max(crate::asyncrt::wall_ms());
        let (node_ms, world_ms) = ((self.inner.node_seen_ms)(), (self.inner.world_ms)());
        let silent = (self.inner.silent_alarm).load(std::sync::atomic::Ordering::SeqCst);
        let unconsumed = (self.inner.unconsumed_alarm).load(std::sync::atomic::Ordering::SeqCst);
        let observe = self.alarm_observer();
        let connection = lock_open(connection, &cell).await?;
        let (scope, cached) = (cell.clone(), alarm.clone());
        let (wrote, fired) = crate::asyncrt::on_disk(move || {
            let fired = (|| {
                let due: Option<(i64, String)> = connection
                    .prepare_cached(
                        "SELECT a.at_ms, t.token FROM _cf_ALARM a, sim_alarm t \
                     WHERE a.scope=?1 AND a.at_ms<=?2",
                    )?
                    .query_row(rusqlite::params![scope, due_by], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })
                    .optional()?;
                let Some((at_ms, token)) = due else {
                    return anyhow::Ok((None, None));
                };
                crate::storage::atomically(&connection, |c| {
                    if !silent {
                        append_log(c, &format!("{token}!"))?;
                    }
                    if unconsumed {
                        return Ok(());
                    }
                    Ok(crate::storage::consume_alarm(c, &scope, at_ms)?)
                })?;
                moved(
                    &cached,
                    read_alarm(&connection, &scope),
                    observe.as_ref(),
                    &scope,
                );
                let fired = Fired {
                    cell: scope,
                    token,
                    at_ms,
                    world_ms,
                    node_ms,
                };
                anyhow::Ok((Some(write_position(&connection)?), Some(fired)))
            })();
            note_io(&connection);
            fired
        })
        .await?;
        if let Some(fired) = fired {
            if !silent {
                (opened.lock().unwrap().appended).push(format!("{}!", fired.token));
            }
            self.inner.fired.lock().unwrap().push(fired);
        }
        let alarm = self.snapshot(&cell);
        Ok((alarm, self.covered(&cell, alarm), wrote))
    }
}

/// Cache a cell's alarm after a turn, and report it if it moved to another
/// time, under the cache's lock as the engine's turn reporter does, so a
/// report never lands after a fresher one.
fn moved(
    cache: &Mutex<celld_logic::wake::AlarmSnapshot>,
    alarm: celld_logic::wake::AlarmSnapshot,
    observe: Option<&crate::actor::CellObserver>,
    cell: &str,
) {
    let mut cached = cache.lock().unwrap();
    let changed = cached.at_ms() != alarm.at_ms();
    *cached = alarm;
    if let Some(observer) = observe.filter(|_| changed) {
        observer.alarm_moved(cell.to_string(), alarm);
    }
}

/// A cell's alarm as its database holds it now; none when it cannot be read.
fn read_alarm(connection: &rusqlite::Connection, cell: &str) -> celld_logic::wake::AlarmSnapshot {
    write_position(connection)
        .and_then(|position| crate::storage::wake_record::snapshot(connection, cell, position))
        .unwrap_or(celld_logic::wake::AlarmSnapshot::without_wake(None))
}

/// The `POST` and `GET` handlers, on the cell's database: the answer's
/// body, the position of its write and the position it observed. With
/// alarms, `alarm` is the cached snapshot a write refreshes.
fn answer(
    connection: &rusqlite::Connection,
    cell: &str,
    method: &str,
    body: &[u8],
    alarm: Option<&Mutex<celld_logic::wake::AlarmSnapshot>>,
) -> anyhow::Result<(Vec<u8>, Option<u64>, Option<u64>)> {
    match method {
        "POST" => {
            let value = String::from_utf8_lossy(body).into_owned();
            append_log(connection, &value)?;
            let position = write_position(connection)?;
            if let Some(alarm) = alarm {
                *alarm.lock().unwrap() = read_alarm(connection, cell);
            }
            Ok((b"appended".to_vec(), Some(position), None))
        }
        "GET" => {
            let values: Vec<String> = connection
                .prepare_cached("SELECT v FROM sim_log ORDER BY rowid")?
                .query_map([], |row| row.get(0))?
                .collect::<Result<_, _>>()?;
            // A write commits before its answer names it to the output gate:
            // its ticket reaches the core only after the commit's storage
            // calls return, and an arming `PUT` waits for its wake entry
            // too. A read in that window sees the write, so it carries what
            // it observed, as the engine's read-only ticket does
            // (`storage::observed_position`), and trails that write's proof.
            let observed = write_position(connection)?;
            Ok((values.join(",").into_bytes(), None, Some(observed)))
        }
        other => anyhow::bail!("the scripted cell has no {other} handler"),
    }
}

/// The committed-write position of `connection`, as the engine samples it:
/// every change this connection made, plus every commit another connection
/// made, plus the schema version.
fn write_position(connection: &rusqlite::Connection) -> anyhow::Result<u64> {
    let sample = |sql: &str| {
        connection
            .prepare_cached(sql)
            .and_then(|mut statement| statement.query_row([], |row| row.get::<_, i64>(0)))
    };
    let position = sample("SELECT total_changes()")?
        + sample("PRAGMA data_version")?
        + sample("PRAGMA schema_version")?;
    Ok(position as u64)
}

fn append_log(connection: &rusqlite::Connection, value: &str) -> rusqlite::Result<usize> {
    connection
        .prepare_cached("INSERT INTO sim_log(v) VALUES (?1)")?
        .execute([value])
}

/// The scripted host behind the Actor's cell boundary. Inherent methods
/// take precedence in the calls below, so each forwards to its namesake.
#[async_trait::async_trait]
impl crate::cell_host::HostedCells for SimCellHost {
    async fn fetch_cell(
        &self,
        cell: String,
        name: Option<String>,
        request: RuntimeFetch,
        cancel: Option<tokio::sync::oneshot::Receiver<()>>,
        settled: crate::js::EventSettled,
    ) -> anyhow::Result<HttpResponse> {
        self.fetch_cell_for_world(cell, name, request, cancel, settled)
            .await
    }

    fn local_reload_cells(&self) -> anyhow::Result<Vec<celld_logic::LocalCell>> {
        SimCellHost::local_reload_cells(self)
    }

    async fn restore_cell(
        &self,
        cell: &str,
        spec: &celld_logic::RestoreSpec,
    ) -> anyhow::Result<celld_logic::RestoreOutcome> {
        SimCellHost::restore_cell(self, cell, spec).await
    }

    /// The scripted host maps its deterministic isolate pool to heap
    /// identities on the generation a node boots with; no simulated node
    /// adopts another.
    async fn start_cell(
        &self,
        cell: String,
        epoch: u64,
        fresh: bool,
    ) -> anyhow::Result<(
        celld_logic::isolate::HeapId,
        crate::generation::GenerationId,
    )> {
        SimCellHost::start_cell(self, cell, epoch, fresh)
            .await
            .map(|isolate| (isolate, crate::generation::FIRST_GENERATION))
    }

    async fn swap_out_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        SimCellHost::swap_out_cell(self, cell, epoch).await
    }

    fn publish_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        SimCellHost::publish_cell(self, cell, epoch)
    }

    async fn ensure_durable(&self, cell: &str, epoch: u64, revocable: bool) -> anyhow::Result<()> {
        SimCellHost::ensure_durable(self, cell, epoch, revocable).await
    }

    async fn await_durable(
        &self,
        cell: &str,
        epoch: u64,
        position: u64,
    ) -> anyhow::Result<(u64, celld_logic::ProofSource)> {
        SimCellHost::await_durable(self, cell, epoch, position).await
    }

    async fn stop_cell(&self, cell: &str, epoch: u64, mode: StopMode) -> anyhow::Result<()> {
        SimCellHost::stop_cell(self, cell, epoch, mode).await
    }

    fn with_alarm(
        &self,
        cell: &str,
        f: Box<dyn FnOnce(celld_logic::wake::AlarmSnapshot, bool) + '_>,
    ) {
        SimCellHost::with_alarm(self, cell, f)
    }

    fn alarm_observer(&self) -> Option<crate::actor::CellObserver> {
        SimCellHost::alarm_observer(self)
    }

    async fn fire_alarm(
        &self,
        op: celld_logic::OpId,
        cell: String,
        scheduled_ms: i64,
    ) -> anyhow::Result<(celld_logic::wake::AlarmSnapshot, bool, Option<u64>)> {
        SimCellHost::fire_alarm(self, op, cell, scheduled_ms).await
    }
}
