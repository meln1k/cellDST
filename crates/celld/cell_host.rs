// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The Actor's one boundary to whichever engine runs cells.

use crate::engine_api::StopMode;
use crate::generation::GenerationId;
use crate::runtime::RuntimeManager;

/// The Actor's cell-runtime boundary: the engine's runtime, or another
/// host of cells behind [`HostedCells`], such as the scripted host the
/// system simulator drives in place of V8.
#[derive(Clone)]
pub(crate) enum CellHost {
    Engine(RuntimeManager),
    Hosted(std::sync::Arc<dyn HostedCells>),
}

/// A host of cells other than the engine: what the Actor needs of one.
/// Each method answers as the engine's method of the same name does.
#[async_trait::async_trait]
pub(crate) trait HostedCells: Send + Sync + 'static {
    async fn fetch_cell(
        &self,
        cell: String,
        name: Option<String>,
        request: crate::engine_api::RuntimeFetch,
        cancel: Option<tokio::sync::oneshot::Receiver<()>>,
        settled: crate::js::EventSettled,
    ) -> anyhow::Result<crate::engine_api::HttpResponse>;
    fn local_reload_cells(&self) -> anyhow::Result<Vec<celld_logic::LocalCell>>;
    fn discard_local(&self, cell: &str, epoch: u64);
    async fn restore_cell(
        &self,
        cell: &str,
        spec: &celld_logic::RestoreSpec,
    ) -> anyhow::Result<celld_logic::RestoreOutcome>;
    async fn start_cell(
        &self,
        cell: String,
        epoch: u64,
        fresh: bool,
    ) -> anyhow::Result<(celld_logic::isolate::HeapId, GenerationId)>;
    async fn swap_out_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()>;
    fn publish_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()>;
    async fn ensure_durable(&self, cell: &str, epoch: u64, revocable: bool) -> anyhow::Result<()>;
    async fn await_durable(
        &self,
        cell: &str,
        epoch: u64,
        position: u64,
    ) -> anyhow::Result<(u64, celld_logic::ProofSource)>;
    async fn stop_cell(&self, cell: &str, epoch: u64, mode: StopMode) -> anyhow::Result<()>;
    /// Call `f` with the cell's alarm and whether a wake entry covers it,
    /// under the lock the host reports alarms under.
    fn with_alarm(
        &self,
        cell: &str,
        f: Box<dyn FnOnce(celld_logic::wake::AlarmSnapshot, bool) + '_>,
    );
    /// Where the host reports alarms outside an activity's end, if it runs
    /// alarms. A host that runs none reports none through the activity path
    /// either.
    fn alarm_observer(&self) -> Option<crate::actor::CellObserver>;
    async fn fire_alarm(
        &self,
        op: celld_logic::OpId,
        cell: String,
        scheduled_ms: i64,
    ) -> anyhow::Result<(celld_logic::wake::AlarmSnapshot, bool, Option<u64>)>;
}

impl From<RuntimeManager> for CellHost {
    fn from(runtime: RuntimeManager) -> Self {
        Self::Engine(runtime)
    }
}

impl CellHost {
    /// The condemned V8 heaps that still hold a cell (`Event::HeapsCondemned`).
    pub(crate) fn condemned_heaps(&self) -> Vec<celld_logic::isolate::HeapId> {
        match self {
            Self::Engine(runtime) => runtime.condemned_heaps(),
            // A hosted engine condemns no heaps.
            Self::Hosted(_) => Vec::new(),
        }
    }

    pub(crate) async fn fetch_cell(
        &self,
        cell: String,
        name: Option<String>,
        request: crate::engine_api::RuntimeFetch,
        cancel: Option<tokio::sync::oneshot::Receiver<()>>,
        settled: crate::js::EventSettled,
    ) -> anyhow::Result<crate::engine_api::HttpResponse> {
        match self {
            Self::Engine(runtime) => {
                (runtime.fetch_cell(cell, name, request, cancel, settled)).await
            }
            Self::Hosted(host) => host.fetch_cell(cell, name, request, cancel, settled).await,
        }
    }

    pub(crate) fn local_reload_cells(&self) -> anyhow::Result<Vec<celld_logic::LocalCell>> {
        match self {
            Self::Engine(runtime) => runtime.local_reload_cells(),
            Self::Hosted(host) => host.local_reload_cells(),
        }
    }

    pub(crate) fn discard_local(&self, cell: &str, epoch: u64) {
        match self {
            Self::Engine(runtime) => runtime.discard_local(cell, epoch),
            Self::Hosted(host) => host.discard_local(cell, epoch),
        }
    }

    pub(crate) async fn restore_cell(
        &self,
        cell: &str,
        spec: &celld_logic::RestoreSpec,
    ) -> anyhow::Result<celld_logic::RestoreOutcome> {
        match self {
            Self::Engine(runtime) => runtime.restore_cell(cell, spec).await,
            Self::Hosted(host) => host.restore_cell(cell, spec).await,
        }
    }

    /// Start a cell's runtime, reporting the isolate that took its realm and
    /// the application generation that isolate belongs to.
    pub(crate) async fn start_cell(
        &self,
        cell: String,
        epoch: u64,
        fresh: bool,
    ) -> anyhow::Result<(celld_logic::isolate::HeapId, GenerationId)> {
        match self {
            Self::Engine(runtime) => runtime.start_cell(cell, epoch, fresh).await,
            Self::Hosted(host) => host.start_cell(cell, epoch, fresh).await,
        }
    }

    /// Take a cell out of its isolate for a generation swap: close its
    /// application database and give the placement back, and touch nothing
    /// else. Ownership, the epoch, the replica, and the wake entry all stay.
    pub(crate) async fn swap_out_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        match self {
            Self::Engine(runtime) => runtime.swap_out_cell(cell, epoch).await,
            Self::Hosted(host) => host.swap_out_cell(cell, epoch).await,
        }
    }

    pub(crate) fn publish_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        match self {
            Self::Engine(runtime) => runtime.publish_cell(cell, epoch),
            Self::Hosted(host) => host.publish_cell(cell, epoch),
        }
    }

    pub(crate) async fn ensure_durable(
        &self,
        cell: &str,
        epoch: u64,
        revocable: bool,
    ) -> anyhow::Result<()> {
        match self {
            Self::Engine(runtime) => runtime.ensure_durable(cell, epoch, revocable).await,
            // A hosted engine owns a real replicator, so it takes the same
            // gate. Letting the simulator's host skip it made the gate
            // unreachable from the deterministic worlds, which is why no case
            // noticed when the pre-close check was removed.
            Self::Hosted(host) => host.ensure_durable(cell, epoch, revocable).await,
        }
    }

    pub(crate) async fn await_durable(
        &self,
        cell: &str,
        epoch: u64,
        position: u64,
    ) -> anyhow::Result<(u64, celld_logic::ProofSource)> {
        match self {
            Self::Engine(runtime) => runtime.await_durable(cell, epoch, position).await,
            Self::Hosted(host) => host.await_durable(cell, epoch, position).await,
        }
    }

    pub(crate) async fn stop_cell(
        &self,
        cell: &str,
        epoch: u64,
        mode: StopMode,
    ) -> anyhow::Result<()> {
        match self {
            Self::Engine(runtime) => runtime.stop_cell(cell, epoch, mode).await,
            Self::Hosted(host) => host.stop_cell(cell, epoch, mode).await,
        }
    }

    pub(crate) fn abort_activity(&self, request_id: crate::js::RequestId) {
        match self {
            Self::Engine(_) => crate::js::abort_request_for_shutdown(request_id),
            Self::Hosted(_) => {}
        }
    }

    /// Keep the snapshot and its consumer under the host's reporter lock.
    /// An activity completion sent after a newer report can otherwise erase it.
    pub(crate) fn with_alarm<T>(
        &self,
        cell: &str,
        f: impl FnOnce(celld_logic::wake::AlarmSnapshot, bool) -> T,
    ) -> T {
        match self {
            Self::Engine(runtime) => runtime
                .with_alarm_snapshot(cell, |alarm| f(alarm, runtime.alarm_covered(cell, alarm))),
            Self::Hosted(host) => {
                let mut out = None;
                host.with_alarm(
                    cell,
                    Box::new(|alarm, covered| out = Some(f(alarm, covered))),
                );
                out.expect("a host calls `f` once")
            }
        }
    }

    /// Legacy scripted drivers supply their own observations. A host connected
    /// to the activity path supplies them through the same boundary as an engine.
    pub(crate) fn alarm_observation(
        &self,
        cell: &str,
    ) -> Option<(celld_logic::wake::AlarmSnapshot, bool)> {
        match self {
            Self::Engine(_) => Some(self.with_alarm(cell, |alarm, covered| (alarm, covered))),
            Self::Hosted(host) => host
                .alarm_observer()
                .is_some()
                .then(|| self.with_alarm(cell, |alarm, covered| (alarm, covered))),
        }
    }

    /// Where the host reports alarms outside an activity's end, if it runs
    /// alarms.
    pub(crate) fn alarm_observer(&self) -> Option<crate::actor::CellObserver> {
        match self {
            Self::Engine(runtime) => Some(runtime.observer.clone()),
            Self::Hosted(host) => host.alarm_observer(),
        }
    }

    /// Make an armed alarm discoverable before a graceful handoff continues.
    /// The runtime cache and the wake flusher share the reporter ordering, so
    /// re-reading after the awaited reconcile gives the core one observation
    /// that cannot overtake the bucket operation it describes.
    pub(crate) async fn refresh_handoff_alarm_coverage(
        &self,
        cell: &str,
        alarm: celld_logic::wake::AlarmSnapshot,
    ) -> Option<(celld_logic::wake::AlarmSnapshot, bool)> {
        if matches!(self, Self::Hosted(host) if host.alarm_observer().is_none()) {
            return None;
        }
        if crate::js::publish_observed_wake_entry(cell, alarm)
            .await
            .is_err()
        {
            return None;
        }
        self.alarm_observation(cell)
    }

    pub(crate) async fn fire_alarm(
        &self,
        op: celld_logic::OpId,
        cell: String,
        scheduled_ms: i64,
    ) -> anyhow::Result<(celld_logic::wake::AlarmSnapshot, bool, Option<u64>)> {
        match self {
            Self::Engine(runtime) => runtime.fire_alarm(op, cell, scheduled_ms).await,
            Self::Hosted(host) => host.fire_alarm(op, cell, scheduled_ms).await,
        }
    }

    pub(crate) fn abort_alarm(&self, cell: &str, op: celld_logic::OpId) {
        match self {
            Self::Engine(runtime) => runtime.abort_alarm(cell, op),
            Self::Hosted(_) => {}
        }
    }
}
