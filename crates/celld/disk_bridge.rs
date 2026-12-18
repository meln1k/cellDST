//! Synchronous calls into an asynchronous [`StorageProvider`], for the
//! simulation.
//!
//! SQLite's VFS and ltx's `FileSystem` are synchronous: a job calls them and
//! waits for the answer. A simulated node's storage is moonpool's
//! `StorageProvider`, which is asynchronous, and the simulation has one
//! thread: a file call cannot block it, or time never advances.
//!
//! [`run`] runs a job as a stackful coroutine on the thread that polls it.
//! Each [`call`] the job makes suspends the coroutine and hands its
//! operation to the poller, which awaits it as an ordinary async operation
//! of the task that ran the job, then resumes the job with the answer.
//! Everything happens on the simulation thread: every waker, every
//! thread-local (the node's execution domain, the tracing subscriber) and
//! every drop, so a run replays.
//!
//! One rule follows: a job waits only through [`call`]. A job that blocks on
//! anything else, such as a `std::sync::Mutex` another suspended job holds,
//! blocks the simulation thread forever. Production never runs a job here:
//! its blocking jobs run on Tokio's blocking pool against the host's files.
//!
//! [`StorageProvider`]: moonpool_core::StorageProvider

use corosensei::stack::DefaultStack;
use corosensei::{Coroutine, CoroutineResult, Yielder};
use std::cell::Cell;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

type Operation = Pin<Box<dyn Future<Output = ()> + Send>>;

/// How the poller resumes a suspended job.
#[derive(Clone, Copy)]
enum Resume {
    /// The operation the job handed out finished; its answer is in its slot.
    Answered,
    /// The job's future was dropped: every call from now on fails.
    Abandoned,
}

type JobYielder = Yielder<Resume, Operation>;

thread_local! {
    /// The yielder of the job running on this thread right now, if any. It is
    /// cleared while the job is suspended, so the poller's own code never
    /// sees it.
    static JOB: Cell<*const JobYielder> = const { Cell::new(std::ptr::null()) };
    /// Whether this thread drops a dead process's remains now ([`crashed`]).
    static CRASHED: Cell<bool> = const { Cell::new(false) };
    /// Stacks of finished jobs, for the next jobs to reuse, instead of an
    /// 8 MiB mmap and munmap per job. A run starts with none
    /// ([`reset_stacks`]), so no job sees a stack an earlier run wrote.
    static STACKS: std::cell::RefCell<Vec<DefaultStack>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Whether a job runs on this thread now.
pub(crate) fn in_job() -> bool {
    JOB.with(|job| !job.get().is_null())
}

/// Run `teardown` as the remains of a dead process, such as the drop of
/// its tasks: every storage call it makes outside a job fails, as a dead
/// process's file calls never run, and a database it closes writes nothing
/// back. Only a dead domain's drop calls it (`asyncrt::InDomain`).
pub(crate) fn crashed<T>(teardown: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            CRASHED.with(|crashed| crashed.set(self.0));
        }
    }
    let _restore = Restore(CRASHED.with(|crashed| crashed.replace(true)));
    teardown()
}

/// The answer to a call whose job was abandoned: its process died.
pub(crate) fn abandoned() -> io::Error {
    io::Error::other("the storage job was abandoned")
}

/// Run `operation` from inside a job and wait for its answer. A call never
/// panics on an abandoned job, so SQLite's VFS callbacks can make one: every
/// call the job still makes gets [`abandoned`] back.
///
/// # Panics
///
/// Outside a job, unless [`crashed`]: a synchronous storage call from async
/// code would block the simulation thread, so the code that made it must go
/// through `asyncrt::on_disk` or `asyncrt::blocking`.
#[track_caller]
pub(crate) fn call<T, F>(operation: F) -> io::Result<T>
where
    T: Send + 'static,
    F: Future<Output = io::Result<T>> + Send + 'static,
{
    let yielder = JOB.with(Cell::get);
    if yielder.is_null() && CRASHED.with(Cell::get) {
        return Err(abandoned());
    }
    assert!(
        !yielder.is_null(),
        "a simulated storage call ran outside a storage job: wrap the synchronous \
         storage step in asyncrt::on_disk or asyncrt::blocking"
    );
    let slot = Arc::new(Mutex::new(None));
    let answer = slot.clone();
    let operation: Operation = Box::pin(async move {
        let result = operation.await;
        *answer.lock().expect("call slot") = Some(result);
    });
    JOB.with(|job| job.set(std::ptr::null()));
    // SAFETY: `yielder` belongs to the coroutine running this code: it was
    // installed by that coroutine's body, which outlives this call.
    let resume = unsafe { &*yielder }.suspend(operation);
    JOB.with(|job| job.set(yielder));
    match resume {
        Resume::Answered => slot
            .lock()
            .expect("call slot")
            .take()
            .unwrap_or_else(|| Err(abandoned())),
        Resume::Abandoned => Err(abandoned()),
    }
}

/// The stack of one job. SQLite, ltx and celld's storage code run on it.
const STACK_BYTES: usize = 8 << 20;

/// Free this thread's spare stacks. A simulation calls it before it starts,
/// so a seed's jobs run on fresh stacks, as they do when it is replayed
/// alone. The pool never holds more stacks than jobs ran at once.
#[cfg(test)]
pub(crate) fn reset_stacks() {
    STACKS.with(|stacks| stacks.borrow_mut().clear());
}

fn take_stack() -> DefaultStack {
    STACKS
        .with(|stacks| stacks.borrow_mut().pop())
        .unwrap_or_else(|| DefaultStack::new(STACK_BYTES).expect("allocate a storage job's stack"))
}

/// Keep a finished job's stack for the next job. A job that finishes while
/// the thread tears down its locals frees its stack instead.
fn give_back(stack: DefaultStack) {
    let _ = STACKS.try_with(|stacks| stacks.borrow_mut().push(stack));
}

/// Run `job` as a coroutine on the thread that polls the returned future,
/// carrying each [`call`] it makes out as an async operation of that future.
/// A panic in `job` resumes in the poller. Dropping the future abandons the
/// job: it runs to its end on the spot, and every call it still makes fails.
pub(crate) fn run<T, J>(job: J) -> Bridged<T>
where
    T: Send + 'static,
    J: FnOnce() -> T + Send + 'static,
{
    let coroutine =
        Coroutine::with_stack(take_stack(), move |yielder: &JobYielder, _first: Resume| {
            let outer = JOB.with(|current| current.replace(yielder));
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
            JOB.with(|current| current.set(outer));
            outcome
        });
    Bridged {
        coroutine: Some(coroutine),
        current: None,
        thread: std::thread::current().id(),
    }
}

/// A storage job, driven by whoever polls it.
pub(crate) struct Bridged<T> {
    coroutine: Option<Coroutine<Resume, Operation, std::thread::Result<T>, DefaultStack>>,
    /// The operation the suspended job waits for.
    current: Option<Operation>,
    /// The thread the job belongs to.
    thread: std::thread::ThreadId,
}

// SAFETY: a coroutine is `!Send` because its stack may hold thread-bound
// values. This one never runs on another thread: `poll` and `drop` assert
// that they run on the thread that created it, which a simulation's single
// thread guarantees. Its task's future must be `Send` only to satisfy the
// spawn signatures.
unsafe impl<T: Send> Send for Bridged<T> {}

impl<T> Bridged<T> {
    fn on_its_thread(&self) {
        assert_eq!(
            std::thread::current().id(),
            self.thread,
            "a storage job moved to another thread"
        );
    }

    /// Resume the job until it hands out an operation or finishes.
    fn resume(&mut self, how: Resume) -> Option<std::thread::Result<T>> {
        let coroutine = self
            .coroutine
            .as_mut()
            .expect("a finished storage job is not resumed");
        match coroutine.resume(how) {
            CoroutineResult::Yield(operation) => {
                self.current = Some(operation);
                None
            }
            CoroutineResult::Return(outcome) => {
                let done = self.coroutine.take().expect("the job just returned");
                give_back(done.into_stack());
                Some(outcome)
            }
        }
    }
}

impl<T> Future for Bridged<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        self.on_its_thread();
        loop {
            if let Some(operation) = self.current.as_mut() {
                if operation.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                self.current = None;
            }
            if let Some(outcome) = self.resume(Resume::Answered) {
                return Poll::Ready(
                    outcome.unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
                );
            }
        }
    }
}

impl<T> Drop for Bridged<T> {
    fn drop(&mut self) {
        // A suspended job sits inside SQLite's C frames, which an unwind must
        // not cross, so the job runs to its end with every call failing.
        self.current = None;
        if self.coroutine.as_ref().is_some_and(Coroutine::started) {
            self.on_its_thread();
            // A job runs as a task of its own (`asyncrt::on_disk`), so only
            // its process's death drops it unfinished.
            assert!(
                CRASHED.with(Cell::get) || std::thread::panicking(),
                "a live process abandoned a storage job"
            );
            while self.resume(Resume::Abandoned).is_none() {
                self.current = None;
            }
        }
    }
}

#[cfg(test)]
#[path = "disk_bridge/tests.rs"]
mod tests;
