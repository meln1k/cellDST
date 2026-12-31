//! A simulated node's process, as its tasks see it: the domain current
//! while one of its tasks runs, the gate its signals (SIGSTOP, a kill)
//! close on them, and the observer the system DST watches its core through.
//! Only a simulated build has more than one process.

use super::{with_domain, Exec};
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

thread_local! {
    static CURRENT: RefCell<Option<Arc<dyn Exec>>> = const { RefCell::new(None) };
}

/// Restores the previously current domain when dropped.
pub(crate) struct Entered(Option<Arc<dyn Exec>>);

impl Drop for Entered {
    fn drop(&mut self) {
        let previous = self.0.take();
        CURRENT.with(|current| *current.borrow_mut() = previous);
    }
}

/// The current domain, owned.
pub(crate) fn current_domain() -> Option<Arc<dyn Exec>> {
    CURRENT.with(|current| current.borrow().clone())
}

/// What the system DST learns from a simulated process's core as it runs:
/// the facts of each event it applies (`core_audit`) and each `hint!` that
/// struck it.
pub(crate) trait CoreObserver: Send + Sync {
    fn facts(&self, facts: &[crate::core_audit::Fact]);
    fn hint(&self, label: &'static str);
    /// A decision the shell made outside the core ([`ShellNote`]).
    fn shell(&self, _note: ShellNote) {}
}

/// What the shell decided outside its core, for the system DST's checks:
/// each note says what happened, and draws nothing, so a note changes no
/// run.
#[derive(Clone, Debug)]
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "only the system DST reads the notes")
)]
pub(crate) enum ShellNote {
    /// The node-log maintenance ticker starts a pass.
    MaintenancePass,
    /// A maintenance phase returned after `took_ms`.
    MaintenancePhase { took_ms: u64 },
    /// A maintenance phase has not returned within its 60 s watchdog.
    MaintenanceStuck { phase: &'static str, stuck_ms: u64 },
    /// An `OwnLog::write` returned after `took_ms`: `None` once a lease
    /// write carried it, or its error.
    OwnLogWrite { took_ms: u64, error: Option<String> },
    /// A predecessor-recovery attempt of the boot ladder failed.
    BootRecoveryFailed { attempt: u32, error: String },
    /// The boot ladder ended after `attempts`, recovered or not.
    BootRecoveryEnded { attempts: u32, recovered: bool },
    /// A fresh follower store read `leader`'s fragment from its disk.
    FollowerLoaded {
        leader: String,
        fragment_epoch: u64,
        base: u64,
        end: u64,
    },
    /// A leader credited a fleet acknowledgement through `last` on the
    /// ensemble `members` of its log epoch `epoch`.
    FleetCredit {
        leader: String,
        epoch: u64,
        members: Vec<String>,
        last: u64,
    },
    /// `storage::is_io_failure` judged `error`.
    StorageJudged {
        failure: bool,
        lost_frames: bool,
        error: String,
    },
}

/// The current domain's observer, if the simulation watches it.
pub(crate) fn observer() -> Option<Arc<dyn CoreObserver>> {
    CURRENT.with(|current| (current.borrow().as_deref()?.observer()).cloned())
}

/// Tell the current domain's observer, if any, what the shell decided.
pub(crate) fn shell_note(note: impl FnOnce() -> ShellNote) {
    if let Some(observer) = observer() {
        observer.shell(note());
    }
}

/// Count a `hint!` that struck the current process (`asyncrt::hint!`).
pub(crate) fn record_hint(label: &'static str, strike: moonpool_buggify::hint::Strike) {
    if strike == moonpool_buggify::hint::Strike::Killed {
        if let Some(observer) = observer() {
            observer.hint(label);
        }
    }
}

/// Make `exec` the current domain until the guard drops. Only a simulated
/// backend has more than the process's one domain.
pub(crate) fn enter(exec: Arc<dyn Exec>) -> Entered {
    Entered(CURRENT.with(|current| current.borrow_mut().replace(exec)))
}

/// A task that runs in a domain: the domain is current while it polls and
/// while it drops. It keeps its domain alive, as a thread keeps its
/// process's address space until the last one is reaped: a dead process's
/// abandoned storage job still runs to its end, and reads its clocks.
///
/// asyncrt has no abort, so the executor drops a task unfinished only when
/// its process is killed (or the run ends). Whichever of a killed process's
/// tasks moonpool drops first marks the process dead, so every one of them
/// drops as its remains.
pub(crate) struct InDomain<F> {
    exec: Arc<dyn Exec>,
    /// `None` once the task has finished.
    future: Option<Pin<Box<F>>>,
}

impl<F> InDomain<F> {
    pub(crate) fn new(exec: Arc<dyn Exec>, future: F) -> Self {
        Self {
            exec,
            future: Some(Box::pin(future)),
        }
    }
}

impl<F: Future> Future for InDomain<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let exec = self.exec.clone();
        // A dead process runs nothing more, whatever moonpool drops when.
        let gate = exec.gate();
        if gate.is_dead() || gate.holds(context) {
            return Poll::Pending;
        }
        let _entered = enter(exec);
        let future = (self.future.as_mut()).expect("a finished InDomain task is not polled again");
        let output = std::task::ready!(future.as_mut().poll(context));
        // Finished: it drops here, in its domain, as a live task's does.
        self.future = None;
        Poll::Ready(output)
    }
}

impl<F> Drop for InDomain<F> {
    /// An unfinished task drops as its process's remains
    /// (`disk_bridge::crashed`): what it still holds is cut off.
    fn drop(&mut self) {
        let Some(future) = self.future.take() else {
            return;
        };
        self.exec.gate().die();
        let _entered = enter(self.exec.clone());
        crate::disk_bridge::crashed(|| drop(future));
    }
}

/// What a simulated process's signals do to its tasks. While it is paused,
/// as SIGSTOP stops a process, no task of the domain runs, and the
/// operations they started still complete in the world. Once the process
/// is dead, its tasks are remains: whatever they still hold is dropped as
/// a crash cuts it off ([`crate::disk_bridge::crashed`]).
#[derive(Default)]
pub(crate) struct ProcessGate {
    paused: std::sync::atomic::AtomicBool,
    dead: std::sync::atomic::AtomicBool,
    /// The tasks that found it paused, to wake on resume.
    held: Mutex<Vec<Waker>>,
}

impl ProcessGate {
    #[cfg(test)]
    pub(crate) fn set(&self, paused: bool) {
        self.paused
            .store(paused, std::sync::atomic::Ordering::SeqCst);
        if !paused {
            let held = std::mem::take(&mut *self.held.lock().unwrap());
            held.into_iter().for_each(Waker::wake);
        }
    }

    fn is_paused(&self) -> bool {
        self.paused.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The process died, as its killer decided: its tasks run no more, and
    /// whatever they hold drops as a crash's remains, in whatever order
    /// moonpool drops them.
    pub(crate) fn die(&self) {
        self.dead.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn is_dead(&self) -> bool {
        self.dead.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn holds(&self, context: &Context<'_>) -> bool {
        if !self.is_paused() {
            return false;
        }
        self.held.lock().unwrap().push(context.waker().clone());
        true
    }
}

/// The current domain's wall clock, or `None` outside every domain.
pub(crate) fn try_wall_ms() -> Option<i64> {
    with_domain(|exec| exec.map(Exec::wall_ms))
}
