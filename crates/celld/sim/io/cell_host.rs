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
use crate::ltx_repl::{LtxConfig, LtxRepl};
use crate::replication::ActivationOptions;
use anyhow::{anyhow, Context as _};
use rusqlite::OptionalExtension as _;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// The response header that names the epoch whose runtime answered.
pub const EPOCH_HEADER: &str = "x-sim-epoch";

/// How long an append's work runs on after its answer, with a drain grace.
const WAIT_UNTIL_MS: u64 = 1_000;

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
    fired: Mutex<Vec<Fired>>,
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
    /// The node's own wall clock then, which steps move.
    pub node_ms: i64,
}

/// A started cell: its open database, and whether requests may reach it.
struct Resident {
    epoch: u64,
    published: bool,
    connection: Arc<Mutex<rusqlite::Connection>>,
}

impl SimCellHost {
    /// Start a node's host over `store` and `disk`, keeping cells under
    /// `data_dir`. Runs in the node's domain, which the replicator's loops
    /// belong to.
    pub fn start(
        data_dir: &Path,
        store: &crate::sim::io::store::SimStore,
        disk: &crate::sim::io::disk::SimDisk,
        epoch_gc: bool,
        node: &str,
    ) -> anyhow::Result<Self> {
        crate::asyncrt::fs()
            .create_dir_all(data_dir)
            .with_context(|| format!("create {}", data_dir.display()))?;
        let ltx = LtxRepl::start_with_store_on_vfs(
            data_dir,
            Arc::new(store.clone()),
            None,
            0,
            disk.vfs_name(),
            LtxConfig {
                // A paged restore needs a chain far larger than any
                // scripted cell writes.
                paged_restore: false,
                // With no grace, an owner deletes a superseded epoch as
                // soon as its plan allows, which a short run can reach.
                epoch_gc_grace_ms: epoch_gc.then_some(0),
                ..LtxConfig::from_env()
            },
            node,
        );
        Ok(Self {
            inner: Arc::new(HostInner {
                data_dir: data_dir.to_path_buf(),
                vfs: disk.vfs_name().to_string(),
                ltx: Arc::new(ltx),
                cells: Mutex::new(BTreeMap::new()),
                ack_before_proof: Default::default(),
                alarms: Default::default(),
                silent_alarm: Default::default(),
                fired: Default::default(),
            }),
        })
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

    fn alarms(&self) -> bool {
        self.inner.alarms.load(std::sync::atomic::Ordering::SeqCst)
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
    fn published(&self, cell: &str) -> anyhow::Result<(Arc<Mutex<rusqlite::Connection>>, u64)> {
        let cells = self.inner.cells.lock().unwrap();
        cells
            .get(cell)
            .filter(|resident| resident.published)
            .map(|resident| (resident.connection.clone(), resident.epoch))
            .ok_or_else(|| anyhow!("cell runtime is not published: {cell}"))
    }

    /// Remove the runtime of `cell` at `epoch`, closing its database.
    fn take_runtime(&self, cell: &str, epoch: u64) {
        let mut cells = self.inner.cells.lock().unwrap();
        if cells
            .get(cell)
            .is_some_and(|resident| resident.epoch == epoch)
        {
            cells.remove(cell);
        }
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
        // wait for. Shorter than the shortest grace, so a drain that waits
        // its grace out never cuts it. Without the extra no task is
        // spawned, and the run's trace does not change.
        if request.method == "POST"
            && crate::env_vars::drain_grace_ms_for_sim().is_some_and(|grace| grace > 0)
        {
            crate::asyncrt::spawn(async move {
                crate::asyncrt::sleep(std::time::Duration::from_millis(WAIT_UNTIL_MS)).await;
                drop(settled);
            })
            .detach();
        }
        let (connection, epoch) = self.published(&cell)?;
        let RuntimeFetch { method, body, .. } = request;
        if method == "PUT" && self.alarms() {
            return self.arm(&cell, epoch, &connection, body.bytes()).await;
        }
        let connection = connection.lock().unwrap();
        let (body, write_position, observed_position) = match method.as_str() {
            "POST" => {
                let value = String::from_utf8_lossy(body.bytes()).into_owned();
                connection.execute("INSERT INTO sim_log(v) VALUES (?1)", [&value])?;
                (
                    b"appended".to_vec(),
                    Some(write_position(&connection)?),
                    None,
                )
            }
            "GET" => {
                let values: Vec<String> = connection
                    .prepare("SELECT v FROM sim_log ORDER BY rowid")?
                    .query_map([], |row| row.get(0))?
                    .collect::<Result<_, _>>()?;
                // An arming `PUT` commits, then waits for its wake entry
                // before its answer names the write to the output gate. A
                // read in that window sees the write, so it carries what it
                // observed, as the engine's read-only ticket does, and trails
                // that write's proof. Without alarms a write names its
                // position as it commits, and no such window opens.
                let observed = match self.alarms() {
                    true => Some(write_position(&connection)?),
                    false => None,
                };
                (values.join(",").into_bytes(), None, observed)
            }
            other => anyhow::bail!("the scripted cell has no {other} handler"),
        };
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
        epoch: u64,
        connection: &Mutex<rusqlite::Connection>,
        body: &[u8],
    ) -> anyhow::Result<HttpResponse> {
        let body = String::from_utf8_lossy(body).into_owned();
        let (value, at_ms) = body
            .rsplit_once('@')
            .and_then(|(value, at_ms)| Some((value.to_string(), at_ms.parse::<i64>().ok()?)))
            .ok_or_else(|| anyhow!("a PUT body is <value>@<at_ms>: {body}"))?;
        let (snapshot, position) = {
            let mut connection = connection.lock().unwrap();
            let transaction = connection.transaction()?;
            transaction.execute("INSERT INTO sim_log(v) VALUES (?1)", [&value])?;
            transaction.execute(
                "INSERT INTO _cf_ALARM(scope,at_ms,retry,counted_retry,generation) \
                 VALUES(?1,?2,0,0,random()) \
                 ON CONFLICT(scope) DO UPDATE SET \
                   at_ms=excluded.at_ms, retry=0, counted_retry=0, generation=random()",
                rusqlite::params![cell, at_ms],
            )?;
            transaction.execute("DELETE FROM sim_alarm", [])?;
            transaction.execute("INSERT INTO sim_alarm(token) VALUES (?1)", [&value])?;
            transaction.commit()?;
            let position = write_position(&connection)?;
            let snapshot = crate::storage::wake_record::snapshot(&connection, cell, position)?;
            (snapshot, position)
        };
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

    /// The cell's alarm as its database holds it, with the identity of the
    /// installation; none when the cell is not running here.
    fn snapshot(&self, cell: &str) -> celld_logic::wake::AlarmSnapshot {
        let none = celld_logic::wake::AlarmSnapshot::without_wake(None);
        let connection = {
            let cells = self.inner.cells.lock().unwrap();
            match cells.get(cell) {
                Some(resident) => resident.connection.clone(),
                None => return none,
            }
        };
        let connection = connection.lock().unwrap();
        write_position(&connection)
            .and_then(|position| crate::storage::wake_record::snapshot(&connection, cell, position))
            .unwrap_or(none)
    }

    /// Whether a wake entry covers `alarm`, as `CellRuntime::alarm_covered`
    /// decides it.
    fn covered(&self, cell: &str, alarm: celld_logic::wake::AlarmSnapshot) -> bool {
        if alarm.at_ms().is_none() {
            return true;
        }
        let services = crate::asyncrt::services();
        let gate = services.wake_entry().gate.get();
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
        let alarm = if self.alarms() {
            crate::storage::persisted_alarm(
                &expected.to_string_lossy(),
                cell,
                Some(&self.inner.vfs),
            )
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
        let path = self.db_path(&cell, epoch);
        let connection = rusqlite::Connection::open_with_flags_and_vfs(
            &path,
            rusqlite::OpenFlags::default(),
            &self.inner.vfs,
        )
        .with_context(|| format!("open {}", path.display()))?;
        crate::storage::schema(&connection)?;
        connection.execute_batch("CREATE TABLE IF NOT EXISTS sim_log(v TEXT NOT NULL)")?;
        if self.alarms() {
            // The writer identity the epoch's alarm installations carry, as
            // the engine installs it when it opens a cell.
            crate::storage::wake_record::initialize(&connection, &cell, epoch)?;
            connection
                .execute_batch("CREATE TABLE IF NOT EXISTS sim_alarm(token TEXT NOT NULL)")?;
        }
        let mut cells = self.inner.cells.lock().unwrap();
        anyhow::ensure!(
            !cells.contains_key(&cell),
            "cell runtime already exists: {cell}"
        );
        cells.insert(
            cell,
            Resident {
                epoch,
                published: false,
                connection: Arc::new(Mutex::new(connection)),
            },
        );
        // One isolate holds every scripted cell.
        Ok(celld_logic::isolate::HeapId::new(1))
    }

    pub(crate) async fn swap_out_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        self.take_runtime(cell, epoch);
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
        self.inner.ltx.await_durable(cell, epoch, position).await
    }

    pub(crate) async fn stop_cell(
        &self,
        cell: &str,
        epoch: u64,
        mode: StopMode,
    ) -> anyhow::Result<()> {
        self.take_runtime(cell, epoch);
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
                ltx.discard(cell, epoch);
                Ok(())
            }
        }
    }

    pub(crate) fn with_alarm<T>(
        &self,
        cell: &str,
        f: impl FnOnce(celld_logic::wake::AlarmSnapshot, bool) -> T,
    ) -> T {
        if !self.alarms() {
            return f(celld_logic::wake::AlarmSnapshot::without_wake(None), true);
        }
        let alarm = self.snapshot(cell);
        f(alarm, self.covered(cell, alarm))
    }

    pub(crate) fn observes_activity_alarms(&self) -> bool {
        self.alarms()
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
        let (connection, _) = self.published(&cell)?;
        let due_by = scheduled_ms.max(crate::asyncrt::wall_ms());
        let wrote = {
            let mut connection = connection.lock().unwrap();
            let due: Option<(i64, String)> = connection
                .query_row(
                    "SELECT a.at_ms, t.token FROM _cf_ALARM a, sim_alarm t \
                     WHERE a.scope=?1 AND a.at_ms<=?2",
                    rusqlite::params![cell, due_by],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            match due {
                None => None,
                Some((at_ms, token)) => {
                    let transaction = connection.transaction()?;
                    if !self
                        .inner
                        .silent_alarm
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        transaction
                            .execute("INSERT INTO sim_log(v) VALUES (?1)", [format!("{token}!")])?;
                    }
                    transaction.execute(
                        "DELETE FROM _cf_ALARM WHERE scope=?1 AND at_ms=?2",
                        rusqlite::params![cell, at_ms],
                    )?;
                    transaction.commit()?;
                    self.inner.fired.lock().unwrap().push(Fired {
                        cell: cell.clone(),
                        token,
                        at_ms,
                        world_ms: crate::asyncrt::sim::world_wall_ms(),
                        node_ms: crate::asyncrt::wall_ms(),
                    });
                    Some(write_position(&connection)?)
                }
            }
        };
        let alarm = self.snapshot(&cell);
        Ok((alarm, self.covered(&cell, alarm), wrote))
    }
}

/// The committed-write position of `connection`, as the engine samples it:
/// every change this connection made, plus every commit another connection
/// made, plus the schema version.
fn write_position(connection: &rusqlite::Connection) -> anyhow::Result<u64> {
    let sample = |sql: &str| connection.query_row(sql, [], |row| row.get::<_, i64>(0));
    let position = sample("SELECT total_changes()")?
        + sample("PRAGMA data_version")?
        + sample("PRAGMA schema_version")?;
    Ok(position as u64)
}
