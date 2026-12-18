//! The asynchronous operations of JavaScript ops: what an op enqueues for
//! its event's driver to poll.

use super::{services, spawn};
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;

thread_local! {
    static SPAWNS: RefCell<Vec<Spawn>> = const { RefCell::new(Vec::new()) };
}

/// The output of one asynchronous JavaScript operation.
pub enum OpOut {
    Str(String),
    Bytes(Vec<u8>),
}

impl From<String> for OpOut {
    fn from(value: String) -> Self {
        Self::Str(value)
    }
}

impl From<Vec<u8>> for OpOut {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value)
    }
}

pub type OpFuture = Pin<Box<dyn Future<Output = Result<OpOut, String>> + Send>>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OpLifetime {
    Handler,
    IoContext,
    Unrefed,
}

/// One enqueued operation, waiting for a driver to take it.
struct Spawn {
    id: u64,
    future: OpFuture,
    lifetime: OpLifetime,
    /// The `IoContext` of the continuation that enqueued it, when the op layer
    /// could read one. `None` for work with no event behind it, which the
    /// running turn owns as it always has.
    owner: Option<u64>,
}

fn enqueue_with_lifetime<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
    lifetime: OpLifetime,
) -> u64 {
    let id = services().next_async_op();
    let future: OpFuture = Box::pin(async move { future.await.map(Into::into) });
    SPAWNS.with(|spawns| {
        spawns.borrow_mut().push(Spawn {
            id,
            future,
            lifetime,
            owner: None,
        })
    });
    id
}

/// How many operations wait for the driver to take them.
///
/// The op layer reads this before and after one JavaScript op call, so it can
/// name the event that enqueued an operation without paying for that lookup on
/// every call that enqueues nothing.
pub fn spawn_count() -> usize {
    SPAWNS.with(|spawns| spawns.borrow().len())
}

/// Name the event that enqueued every operation added since `from`.
///
/// An operation belongs to its continuation's driver (its origin unless a
/// critical section installs another driver), not necessarily the running
/// turn: V8 runs a foreign continuation during another event's microtask
/// checkpoint. Without this the running turn adopts the operation and cancels
/// it when it retires, and the event that is really waiting never settles.
pub fn attribute_spawns(from: usize, owner: u64) {
    SPAWNS.with(|spawns| {
        for spawn in spawns.borrow_mut().iter_mut().skip(from) {
            // A native callback can invoke JS that enqueues under a nested
            // continuation context. Its inner wrapper already named the
            // driver; the outer wrapper must not overwrite that attribution.
            spawn.owner.get_or_insert(owner);
        }
    });
}

/// Register an asynchronous operation. The request driver polls the operation.
pub fn enqueue<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Handler)
}

/// Register an operation whose body runs on a task of its own, stopped when
/// the operation is dropped.
///
/// An operation is polled only by its event's driver, and only between that
/// driver's turns. A body that waits for a turn on an isolate needs this: on
/// the driver, the scheduler could grant it the turn while the driver waits
/// for a turn of its own, and nothing would poll it again
/// (`pool::TurnlessOp`). A panic in the body still panics the driver.
pub fn enqueue_on_own_task<T: Into<OpOut> + Send + 'static>(
    body: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue(async move {
        // The sender is dropped with the operation, which ends the body at
        // its next await point.
        let (_dropped, cancel) = tokio::sync::oneshot::channel::<()>();
        let task = spawn(async move {
            let body = std::pin::pin!(body);
            match futures_util::future::select(body, cancel).await {
                futures_util::future::Either::Left((result, _)) => Some(result),
                futures_util::future::Either::Right(_) => None,
            }
        });
        match task.await {
            Ok(Some(result)) => result,
            Ok(None) => Err("the operation's task ended: cancelled".into()),
            Err(panic) => panic!("{panic}"),
        }
    })
}

/// Register an operation that keeps its `IoContext` alive after the handler ends.
pub(crate) fn enqueue_io_context<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::IoContext)
}

/// Register an operation that runs with its event but cannot keep it alive.
///
/// A listener needs turns while the handler or `waitUntil` work is live, but
/// an idle listener is not pending application work. The request driver drops
/// this operation when no referenced work remains.
pub(crate) fn enqueue_unrefed<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Unrefed)
}

pub fn drain_spawns() -> Vec<(u64, OpFuture, OpLifetime, Option<u64>)> {
    SPAWNS.with(|spawns| {
        spawns
            .borrow_mut()
            .drain(..)
            .map(|spawn| (spawn.id, spawn.future, spawn.lifetime, spawn.owner))
            .collect()
    })
}
