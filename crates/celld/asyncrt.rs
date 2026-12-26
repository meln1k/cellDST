// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// This module owns the ambient production primitives which the boundary lint
// prohibits elsewhere.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

//! The execution facade for celld.
//!
//! Every task, timer, clock, random draw and filesystem handle the shell uses
//! comes from here. The free functions answer from the [`Exec`] of the code
//! running now: the one a backend installed around the task being polled, or
//! the process's own, which `main` installs with [`set_host_handle`]. One
//! implementation of everything above `Exec` serves every backend.

use crate::host_services::HostServices;
use rand::{CryptoRng, RngCore};
use std::fmt;
use std::future::Future;
use std::panic::{AssertUnwindSafe, Location};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::FutureExt as _;

/// One task as a backend runs it: the future that settles its handle.
pub(crate) type BoxTask = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What one execution domain provides: the per-node part of the runtime.
///
/// Production has one, over Tokio and the host. A simulation has one per
/// node, and installs it with [`enter`] around every poll of that node's
/// tasks, so code that asks the facade reaches its own node.
pub(crate) trait Exec: Send + Sync + 'static {
    /// Run `task` as a task of this domain.
    fn spawn(&self, root: Option<&str>, caller: &'static Location<'static>, task: BoxTask);
    /// Run `operation` where it may block without stalling other tasks.
    fn blocking(&self, caller: &'static Location<'static>, operation: Box<dyn FnOnce() + Send>);
    fn mono_ms(&self) -> u64;
    fn mono_us(&self) -> u64;
    fn wall_ms(&self) -> i64;
    /// A sleep until the domain's monotonic clock reads `deadline_ms`.
    fn sleep_until(&self, deadline_ms: u64) -> Sleep;
    fn rng(&self) -> Box<dyn RngCore + Send>;
    fn select_start(&self, branches: u32) -> u32;
    fn fs(&self) -> Arc<dyn celld_ltx::FileSystem>;
    /// A future that runs `job`, which reads or writes this domain's disk
    /// synchronously: in place in production, through `disk_bridge::run` on
    /// a simulated node.
    fn on_disk(&self, job: Box<dyn FnOnce() + Send>) -> BoxTask;
    /// What its process's signals do to this domain's tasks.
    #[cfg(celld_internal_tests)]
    fn gate(&self) -> &ProcessGate;
    /// The simulation's direct core-audit sink, when this domain has one.
    #[cfg(celld_internal_tests)]
    fn audit_hook(&self) -> Option<&AuditHook>;
    /// The simulation's direct hint-coverage sink, when this domain has one.
    #[cfg(celld_internal_tests)]
    fn hint_hook(&self) -> Option<&HintHook>;
    fn services(&self) -> Arc<HostServices>;
    fn process_tag(&self) -> u64;
    /// The Tokio runtime under this domain, where there is one: the V8 arm
    /// and `block_on` need it.
    fn tokio_handle(&self) -> Option<tokio::runtime::Handle>;
}

static PROCESS_EXEC: OnceLock<Arc<HostExec>> = OnceLock::new();
/// The host's services: the process domain's, and what production answers
/// with before `main` installs that domain.
static HOST_SERVICES: OnceLock<Arc<HostServices>> = OnceLock::new();
// Exempt from the hash-map ban: tokio's runtime `Id` has no order, and the
// map is only looked up and pruned, never iterated into an effect.
static RUNTIME_SERVICES: OnceLock<
    Mutex<std::collections::HashMap<tokio::runtime::Id, Weak<HostServices>>>,
> = OnceLock::new();

fn host_services() -> &'static Arc<HostServices> {
    HOST_SERVICES.get_or_init(|| Arc::new(HostServices::production()))
}

/// Run `f` on the domain of the code running now, if there is one.
///
/// Production has one domain, the process's, read without touching a
/// refcount. A simulated build has only the domain its executor installed
/// around the task being polled; it never falls back to the host, whose
/// time and entropy would break replay.
fn with_domain<R>(f: impl FnOnce(Option<&dyn Exec>) -> R) -> R {
    #[cfg(celld_internal_tests)]
    {
        // Cloned, not borrowed: `f` may enter another domain.
        let exec = current_domain();
        f(exec.as_deref())
    }
    #[cfg(not(celld_internal_tests))]
    {
        f(PROCESS_EXEC.get().map(|exec| &**exec as &dyn Exec))
    }
}

/// Run `f` on the domain of the code running now. No lazy initialization: a
/// first call from a thread whose current runtime is not the shared one,
/// such as the core's, would bind every later spawn to that runtime and
/// silently put effect work back on the lease timer thread.
#[track_caller]
fn with_current<R>(what: &str, f: impl FnOnce(&dyn Exec) -> R) -> R {
    with_domain(|exec| match exec {
        Some(exec) => f(exec),
        None => panic!(
            "asyncrt::{what} ran outside an execution domain: asyncrt::set_host_handle must run \
             first, or the call must run on a domain's task"
        ),
    })
}

/// Run `f` on the current domain, or, in production before `main` installs
/// the process domain, answer with `host`. A simulated build panics instead.
#[track_caller]
fn with_current_or_host<R>(
    what: &str,
    f: impl FnOnce(&dyn Exec) -> R,
    host: impl FnOnce() -> R,
) -> R {
    if cfg!(celld_internal_tests) {
        with_current(what, f)
    } else {
        with_domain(|exec| exec.map_or_else(host, f))
    }
}

/// A cloneable capability for scheduling work on one execution domain.
#[derive(Clone)]
pub(crate) struct DomainToken {
    inner: Weak<dyn Exec>,
}

/// The execution domain no longer accepts work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DomainClosed;

impl fmt::Display for DomainClosed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("execution domain is closed")
    }
}

impl std::error::Error for DomainClosed {}

impl DomainToken {
    pub(crate) fn new(exec: &Arc<dyn Exec>) -> Self {
        Self {
            inner: Arc::downgrade(exec),
        }
    }

    fn owner(&self) -> Result<Arc<dyn Exec>, DomainClosed> {
        self.inner.upgrade().ok_or(DomainClosed)
    }

    pub(crate) fn same_owner(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn mono_ms(&self) -> Result<u64, DomainClosed> {
        Ok(self.owner()?.mono_ms())
    }

    pub(crate) fn sleep_until(&self, deadline_ms: u64) -> Result<Sleep, DomainClosed> {
        Ok(self.owner()?.sleep_until(deadline_ms))
    }

    #[track_caller]
    pub(crate) fn spawn_detached<T, F>(
        &self,
        root: &str,
        future: F,
    ) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let exec = self.owner()?;
        let (handle, task) = joinable(future);
        // A domain spawns only while it is current (`ProviderExec::spawn`).
        #[cfg(celld_internal_tests)]
        let _entered = enter(exec.clone());
        exec.spawn(Some(root), Location::caller(), task);
        Ok(handle)
    }
}

/// A normalized task panic returned by a typed task handle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskPanic {
    pub message: String,
}

impl fmt::Display for TaskPanic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for TaskPanic {}

struct JoinSlot<T> {
    output: Option<Result<T, TaskPanic>>,
    waker: Option<Waker>,
}

/// A typed join handle for one task. Dropping it detaches the task; a task
/// dropped unfinished, as when its domain ends, settles it as cancelled.
pub struct TaskHandle<T> {
    slot: Arc<Mutex<JoinSlot<T>>>,
}

impl<T> Unpin for TaskHandle<T> {}

impl<T> TaskHandle<T> {
    /// Detach the task from its join handle.
    pub fn detach(self) {}
}

impl<T> Future for TaskHandle<T> {
    type Output = Result<T, TaskPanic>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let mut slot = self.slot.lock().unwrap();
        match slot.output.take() {
            Some(output) => Poll::Ready(output),
            None => {
                slot.waker = Some(context.waker().clone());
                Poll::Pending
            }
        }
    }
}

fn new_slot<T>() -> Arc<Mutex<JoinSlot<T>>> {
    Arc::new(Mutex::new(JoinSlot {
        output: None,
        waker: None,
    }))
}

/// The handle and the task that settles it.
pub(crate) fn joinable<T, F>(future: F) -> (TaskHandle<T>, BoxTask)
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let slot = new_slot();
    let mut guard = Cancelled(Some(slot.clone()));
    let task = Box::pin(async move {
        let output = AssertUnwindSafe(future).catch_unwind().await;
        let output = output.map_err(|panic| TaskPanic {
            message: panic_message(&panic),
        });
        if let Some(slot) = guard.0.take() {
            finish(&slot, output);
        }
    });
    (TaskHandle { slot }, task)
}

/// Settles the handle as cancelled when the task is dropped unfinished.
struct Cancelled<T>(Option<Arc<Mutex<JoinSlot<T>>>>);

impl<T> Drop for Cancelled<T> {
    fn drop(&mut self) {
        if let Some(slot) = self.0.take() {
            finish(
                &slot,
                Err(TaskPanic {
                    message: "task was cancelled".into(),
                }),
            );
        }
    }
}

fn finish<T>(slot: &Mutex<JoinSlot<T>>, output: Result<T, TaskPanic>) {
    let waker = {
        let mut slot = slot.lock().unwrap();
        slot.output = Some(output);
        slot.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
}

fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "task panicked".into())
}

// ── the production domain ───────────────────────────────────────────────────

mod job_mutex;
mod ops;
#[cfg(celld_internal_tests)]
mod process;
mod provider_exec;
mod timer;
pub(crate) use job_mutex::JobMutex;
pub use ops::{
    attribute_spawns, drain_spawns, enqueue, enqueue_on_own_task, spawn_count, OpFuture,
    OpLifetime, OpOut,
};
pub(crate) use ops::{enqueue_io_context, enqueue_unrefed};
#[cfg(celld_internal_tests)]
pub(crate) type AuditHook = Arc<dyn Fn(&[crate::core_audit::Fact]) + Send + Sync>;

#[cfg(celld_internal_tests)]
pub(crate) type HintHook = Arc<dyn Fn(&'static str) + Send + Sync>;

#[cfg(celld_internal_tests)]
pub(crate) fn forward_audit(facts: &[crate::core_audit::Fact]) -> bool {
    process::with_audit_hook(|hook| match hook {
        Some(hook) => {
            hook(facts);
            true
        }
        None => false,
    })
}

/// moonpool's `hint!` at a point where a crash is worth trying, with its hit
/// also counted for the system DST's coverage report (`sim/fleet/coverage.rs`).
/// Await the result as `moonpool_buggify::hint!`'s.
macro_rules! hint {
    ($label:literal) => {{
        let hint = moonpool_buggify::hint!($label);
        #[cfg(celld_internal_tests)]
        $crate::asyncrt::record_hint($label, hint.strike());
        hint
    }};
}
pub(crate) use hint;

#[cfg(celld_internal_tests)]
pub(crate) fn record_hint(label: &'static str, strike: moonpool_buggify::hint::Strike) {
    if strike == moonpool_buggify::hint::Strike::Killed {
        process::with_hint_hook(|hook| {
            if let Some(hook) = hook {
                hook(label);
            }
        });
    }
}

#[cfg(celld_internal_tests)]
pub(crate) use process::{
    current_domain, direct_audit_active, enter, try_wall_ms, InDomain, ProcessGate,
};
pub(crate) use provider_exec::ProviderExec;
#[cfg(all(test, celld_internal_tests))]
pub(crate) use provider_exec::SimHooks;
pub use timer::{
    delay_queue, interval, interval_at, sleep, sleep_until, timeout, timeout_at, DelayQueue,
    Elapsed, Interval, MissedTickBehavior, Sleep,
};

type HostExec = ProviderExec<moonpool_core::TokioProviders>;

/// A node's wall clock: the host's in production. A simulation reads world
/// time plus the node's offset, which a fault steps, as an NTP step or an
/// operator's `date -s` does.
pub(crate) trait WallClock: Send + Sync + 'static {
    fn wall_ms(&self) -> i64;
}

/// The host's wall clock.
pub(crate) struct HostWallClock;

impl WallClock for HostWallClock {
    fn wall_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
    }
}

/// A production domain over `handle`, with `services`.
fn tokio_domain(handle: tokio::runtime::Handle, services: Arc<HostServices>) -> Arc<HostExec> {
    let providers = {
        let _entered = handle.enter();
        moonpool_core::TokioProviders::new()
    };
    let exec = ProviderExec::new(
        providers,
        handle,
        Arc::new(HostWallClock),
        Arc::new(celld_ltx::DirectFileSystem),
        services,
        u64::from(std::process::id()),
    );
    let dyn_exec: Arc<dyn Exec> = exec.clone();
    exec.services_ref().bind_domain(DomainToken::new(&dyn_exec));
    exec
}

/// Install the process runtime handle, exactly once. A second call would
/// otherwise be ignored and leave the first runtime in place. A simulated
/// build has no process domain: each node's domain comes from its executor.
pub fn set_host_handle(handle: tokio::runtime::Handle) {
    #[cfg(celld_internal_tests)]
    panic!("asyncrt::set_host_handle: a simulated build runs no host domain, not {handle:?}");
    #[cfg(not(celld_internal_tests))]
    assert!(
        PROCESS_EXEC
            .set(tokio_domain(handle, host_services().clone()))
            .is_ok(),
        "asyncrt::set_host_handle must run exactly once"
    );
}

#[cfg(all(test, not(celld_internal_tests)))]
pub(crate) fn test_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        set_host_handle(runtime.handle().clone());
        runtime
    })
}

/// Return the Tokio handle for the V8 arm.
#[track_caller]
pub fn op_handle() -> tokio::runtime::Handle {
    with_current("op_handle", |exec| exec.tokio_handle())
        .expect("asyncrt::op_handle: this domain runs no engine")
}

#[track_caller]
pub fn spawn<T, F>(future: F) -> TaskHandle<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let caller = Location::caller();
    let (handle, task) = joinable(future);
    with_current("spawn", |exec| exec.spawn(None, caller, task));
    handle
}

#[track_caller]
pub fn blocking<T, F>(operation: F) -> TaskHandle<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let caller = Location::caller();
    let slot = new_slot();
    let mut guard = Cancelled(Some(slot.clone()));
    let operation: Box<dyn FnOnce() + Send> = Box::new(move || {
        let output =
            std::panic::catch_unwind(AssertUnwindSafe(operation)).map_err(|panic| TaskPanic {
                message: panic_message(&panic),
            });
        if let Some(slot) = guard.0.take() {
            finish(&slot, output);
        }
    });
    with_current("blocking", |exec| exec.blocking(caller, operation));
    TaskHandle { slot }
}

#[track_caller]
pub fn block_on<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    with_current("block_on", |exec| exec.tokio_handle())
        .expect("asyncrt::block_on: drive a simulation through its own driver instead")
        .block_on(future)
}

/// Run `job`, which reads or writes the node's storage synchronously, from
/// async code, and return its answer. A synchronous storage step of an async
/// task goes through here, so a simulated node can carry its file calls out
/// as simulated operations (`disk_bridge`). Production runs the job in place,
/// on the task's own thread. A panic in `job` resumes here.
pub async fn on_disk<T, F>(job: F) -> T
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let slot = Arc::new(Mutex::new(None));
    let output = slot.clone();
    let job: Box<dyn FnOnce() + Send> = Box::new(move || {
        *output.lock().expect("on_disk slot") = Some(job());
    });
    let run = with_domain(move |exec| match exec {
        Some(exec) => exec.on_disk(job),
        // Production before `main` installs the process domain, as in a
        // CLI command: the job runs in place, as it would on the domain.
        None if cfg!(not(celld_internal_tests)) => {
            job();
            Box::pin(std::future::ready(()))
        }
        None => panic!("asyncrt::on_disk ran outside an execution domain"),
    });
    run.await;
    let output = slot.lock().expect("on_disk slot").take();
    output.expect("an on_disk job leaves its answer")
}

/// Return the local filesystem for the current domain.
pub fn fs() -> Arc<dyn celld_ltx::FileSystem> {
    with_current("fs", |exec| exec.fs())
}

/// Return the maximum component length for the filesystem at `path`.
pub fn filesystem_name_max(path: &std::path::Path) -> std::io::Result<Option<i64>> {
    let directory = std::fs::File::open(path)?;
    nix::unistd::fpathconf(&directory, nix::unistd::PathconfVar::NAME_MAX).map_err(Into::into)
}

/// The current domain's wall clock.
pub fn wall_ms() -> i64 {
    with_current_or_host("wall_ms", |exec| exec.wall_ms(), || HostWallClock.wall_ms())
}

pub fn mono_ms() -> u64 {
    with_current("mono_ms", |exec| exec.mono_ms())
}

/// Return monotonic domain time in microseconds for timing instrumentation.
pub fn mono_us() -> u64 {
    with_current("mono_us", |exec| exec.mono_us())
}

/// The domain's random stream: the host's entropy in production, the
/// simulation's one seeded stream in a simulation.
pub fn rng() -> rng::Stream {
    rng::Stream(with_current_or_host(
        "rng",
        |exec| exec.rng(),
        || Box::new(rand::rngs::OsRng),
    ))
}

/// Return the first branch index for one unbiased select poll.
pub fn select_start(branches: u32) -> u32 {
    debug_assert!(branches > 0);
    with_current_or_host(
        "select_start",
        |exec| exec.select_start(branches),
        // A select can run before the process installs its runtime.
        || {
            moonpool_core::RandomProvider::random_range(
                &moonpool_core::TokioRandomProvider::new(),
                0..branches,
            )
        },
    )
}

pub fn process_tag() -> u64 {
    with_current("process_tag", |exec| exec.process_tag())
}

pub fn next_core_request() -> u64 {
    services().next_core_request()
}

pub fn services() -> Arc<HostServices> {
    with_current_or_host(
        "services",
        |exec| exec.services(),
        || host_services().clone(),
    )
}

/// Return services bound to the current runtime without installing a process domain.
pub(crate) fn runtime_services() -> Arc<HostServices> {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return services();
    };
    if cfg!(celld_internal_tests) || PROCESS_EXEC.get().is_some() {
        return services();
    }
    let mut runtimes = RUNTIME_SERVICES
        .get_or_init(|| Mutex::new(std::collections::HashMap::new()))
        .lock()
        .unwrap();
    // The map owns each runtime ID even after its weak service expires. A
    // caller can also retain a service after its runtime anchor closes, which
    // leaves a live Arc with a dead owner token. Prune both states before an ID
    // can resolve to services from an earlier runtime.
    runtimes.retain(|_, services| {
        services.upgrade().is_some_and(|services| {
            services
                .domain_token()
                .is_some_and(|domain| domain.mono_ms().is_ok())
        })
    });
    if let Some(services) = runtimes.get(&handle.id()).and_then(Weak::upgrade) {
        return services;
    }
    let exec = tokio_domain(handle.clone(), Arc::new(HostServices::production()));
    let services = exec.services_ref().clone();
    let anchor_services = services.clone();
    handle.spawn(async move {
        std::future::pending::<()>().await;
        drop((anchor_services, exec));
    });
    runtimes.insert(handle.id(), Arc::downgrade(&services));
    services
}

pub use crate::__celld_domain_select as select;
pub use crate::__celld_domain_select_biased as select_biased;

pub mod rng {
    use super::*;

    /// The domain's random stream (`asyncrt::rng`).
    pub struct Stream(pub(super) Box<dyn RngCore + Send>);

    impl RngCore for Stream {
        fn next_u32(&mut self) -> u32 {
            self.0.next_u32()
        }

        fn next_u64(&mut self) -> u64 {
            self.0.next_u64()
        }

        fn fill_bytes(&mut self, destination: &mut [u8]) {
            self.0.fill_bytes(destination);
        }

        fn try_fill_bytes(&mut self, destination: &mut [u8]) -> Result<(), rand::Error> {
            self.0.try_fill_bytes(destination)
        }
    }

    // Production draws from the host's entropy; a simulation needs
    // reproducible streams, not secret ones.
    impl CryptoRng for Stream {}
}

#[cfg(all(test, not(celld_internal_tests)))]
#[path = "asyncrt/tests.rs"]
mod tests;
