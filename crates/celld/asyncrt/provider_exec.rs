//! The one [`Exec`]: a node's runtime from a moonpool [`Providers`] bundle.
//!
//! Shipped code spawns, sleeps and reads its monotonic clock through the
//! providers. Production builds it from `TokioProviders` on a Tokio runtime;
//! the system simulator builds it from a moonpool process's bundle, with no
//! Tokio runtime under it.

#[cfg(celld_internal_tests)]
use super::{AuditHook, HintHook};

/// The simulation's direct observation sinks for a process.
#[cfg(all(test, celld_internal_tests))]
pub(crate) struct SimHooks {
    pub(crate) audit: Option<AuditHook>,
    pub(crate) hint: Option<HintHook>,
}
use super::{BoxTask, Exec, Sleep, WallClock};
use crate::host_services::HostServices;
use moonpool_core::TimeProvider as _;
use moonpool_core::{Detach as _, Providers, RandomProvider, TaskProvider as _};
use rand::RngCore;
use std::future::Future;
use std::panic::Location;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

/// A node's runtime over a [`Providers`] bundle.
pub(crate) struct ProviderExec<P: Providers> {
    providers: P,
    /// The Tokio runtime under the providers, in production. Spawns enter
    /// it, so they work from threads outside it, such as the core's and
    /// V8's. A simulated node has none: its blocking and storage jobs run
    /// through the storage bridge.
    tokio: Option<tokio::runtime::Handle>,
    /// What a simulated process's signals do to its tasks.
    #[cfg(celld_internal_tests)]
    gate: Arc<super::ProcessGate>,
    /// The simulation's direct core-audit sink for this process.
    #[cfg(celld_internal_tests)]
    audit_hook: Option<AuditHook>,
    /// The simulation's direct hint-coverage sink for this process.
    #[cfg(celld_internal_tests)]
    hint_hook: Option<HintHook>,
    wall: Arc<dyn WallClock>,
    filesystem: Arc<dyn celld_ltx::FileSystem>,
    services: Arc<HostServices>,
    process_tag: u64,
}

impl<P: Providers> ProviderExec<P> {
    /// A production domain on the Tokio runtime `tokio`.
    pub(crate) fn new(
        providers: P,
        tokio: tokio::runtime::Handle,
        wall: Arc<dyn WallClock>,
        filesystem: Arc<dyn celld_ltx::FileSystem>,
        services: Arc<HostServices>,
        process_tag: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            #[cfg(celld_internal_tests)]
            gate: Arc::default(),
            #[cfg(celld_internal_tests)]
            audit_hook: None,
            #[cfg(celld_internal_tests)]
            hint_hook: None,
            providers,
            tokio: Some(tokio),
            wall,
            filesystem,
            services,
            process_tag,
        })
    }

    /// A simulated node's domain: no Tokio runtime, and its tasks stop
    /// while `gate` holds them.
    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn simulated(
        providers: P,
        wall: Arc<dyn WallClock>,
        filesystem: Arc<dyn celld_ltx::FileSystem>,
        services: Arc<HostServices>,
        process_tag: u64,
        gate: Arc<super::ProcessGate>,
        hooks: SimHooks,
    ) -> Arc<Self> {
        Arc::new(Self {
            gate,
            audit_hook: hooks.audit,
            hint_hook: hooks.hint,
            providers,
            tokio: None,
            wall,
            filesystem,
            services,
            process_tag,
        })
    }

    pub(crate) fn services_ref(&self) -> &Arc<HostServices> {
        &self.services
    }

    fn now(&self) -> Duration {
        self.providers.time().now()
    }

    /// A job that touches storage synchronously, as a task: through the
    /// storage bridge on a simulated node, whose file calls are simulated
    /// operations. Only a simulated node has no Tokio runtime.
    fn bridged(&self, job: Box<dyn FnOnce() + Send>) -> BoxTask {
        #[cfg(celld_internal_tests)]
        return Box::pin(crate::disk_bridge::run(job));
        #[cfg(not(celld_internal_tests))]
        {
            drop(job);
            unreachable!("a production domain runs on Tokio")
        }
    }
}

/// A future whose first poll runs inside a Tokio runtime's context: Tokio
/// binds a timer to the runtime current when the timer is created, and the
/// provider creates it on that first poll.
struct InRuntime<F> {
    handle: Option<tokio::runtime::Handle>,
    future: Pin<Box<F>>,
}

impl<F: Future> Future for InRuntime<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let handle = self.handle.take();
        let _entered = handle.as_ref().map(tokio::runtime::Handle::enter);
        self.future.as_mut().poll(cx)
    }
}

impl<P: Providers> Exec for ProviderExec<P> {
    fn spawn(&self, root: Option<&str>, caller: &'static Location<'static>, task: BoxTask) {
        let _entered = self.tokio.as_ref().map(tokio::runtime::Handle::enter);
        #[cfg(celld_internal_tests)]
        let task: BoxTask = {
            // A domain spawns only while it is current, so the thread-local
            // holds the `Arc` its tasks keep.
            let this = super::current_domain()
                .filter(|current| std::ptr::addr_eq(Arc::as_ptr(current), self as *const Self))
                .expect("a domain spawns only while it is current");
            Box::pin(super::InDomain::new(this, task))
        };
        self.providers
            .task()
            .spawn_task(root.unwrap_or(caller.file()), task)
            .detach();
    }

    fn blocking(&self, caller: &'static Location<'static>, operation: Box<dyn FnOnce() + Send>) {
        match &self.tokio {
            Some(tokio) => drop(tokio.spawn_blocking(operation)),
            None => self.spawn(None, caller, self.bridged(operation)),
        }
    }

    #[cfg(celld_internal_tests)]
    fn gate(&self) -> &super::ProcessGate {
        &self.gate
    }

    #[cfg(celld_internal_tests)]
    fn audit_hook(&self) -> Option<&AuditHook> {
        self.audit_hook.as_ref()
    }

    #[cfg(celld_internal_tests)]
    fn hint_hook(&self) -> Option<&HintHook> {
        self.hint_hook.as_ref()
    }

    /// Production runs the job in place, on the task's own thread. On a
    /// simulated node the job runs as a task of its own, as a production
    /// job runs to its end on its thread: a caller that stops waiting leaves
    /// it running, and only the process's death abandons it. A panic in the
    /// job resumes in the caller, as it does in production.
    fn on_disk(&self, job: Box<dyn FnOnce() + Send>) -> BoxTask {
        if self.tokio.is_some() {
            job();
            return Box::pin(std::future::ready(()));
        }
        let (done, finished) = tokio::sync::oneshot::channel();
        let job = Box::new(move || {
            let _ = done.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)));
        });
        self.spawn(None, Location::caller(), self.bridged(job));
        Box::pin(async move {
            match finished.await {
                Ok(Ok(())) => {}
                Ok(Err(panic)) => std::panic::resume_unwind(panic),
                // The process died with the job: so did this caller.
                Err(_) => std::future::pending().await,
            }
        })
    }

    fn mono_ms(&self) -> u64 {
        self.now().as_millis() as u64
    }

    fn mono_us(&self) -> u64 {
        self.now().as_micros() as u64
    }

    fn wall_ms(&self) -> i64 {
        self.wall.wall_ms()
    }

    fn sleep_until(&self, deadline_ms: u64) -> Sleep {
        let time = self.providers.time().clone();
        Box::pin(InRuntime {
            handle: self.tokio.clone(),
            future: Box::pin(async move {
                // Measured when first polled, so the deadline holds however
                // long the sleep waited to be polled.
                let wait = Duration::from_millis(deadline_ms).saturating_sub(time.now());
                // A sleep fails only when the provider shuts down, which
                // ends the process's tasks anyway.
                let _ = time.sleep(wait).await;
            }),
        })
    }

    /// The bundle's generator. Peer keys and session tokens need a
    /// cryptographic one, and production's is rand's thread generator, a
    /// ChaCha stream seeded from the OS. A simulation's is the run's one
    /// stream.
    fn rng(&self) -> Box<dyn RngCore + Send> {
        Box::new(ProviderRng(self.providers.random().clone()))
    }

    fn select_start(&self, branches: u32) -> u32 {
        self.providers.random().random_range(0..branches)
    }

    fn fs(&self) -> Arc<dyn celld_ltx::FileSystem> {
        self.filesystem.clone()
    }

    fn services(&self) -> Arc<HostServices> {
        self.services.clone()
    }

    fn process_tag(&self) -> u64 {
        self.process_tag
    }

    fn tokio_handle(&self) -> Option<tokio::runtime::Handle> {
        self.tokio.clone()
    }
}

/// A [`RandomProvider`] as the `rand` generator the facade hands out.
struct ProviderRng<R>(R);

impl<R: RandomProvider> RngCore for ProviderRng<R> {
    fn next_u32(&mut self) -> u32 {
        self.0.random()
    }

    fn next_u64(&mut self) -> u64 {
        self.0.random()
    }

    fn fill_bytes(&mut self, dest: &mut [u8]) {
        for chunk in dest.chunks_mut(8) {
            let word: u64 = self.0.random();
            chunk.copy_from_slice(&word.to_le_bytes()[..chunk.len()]);
        }
    }

    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), rand::Error> {
        self.fill_bytes(dest);
        Ok(())
    }
}
