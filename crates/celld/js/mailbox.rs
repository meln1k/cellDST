//! The ops one event's continuation enqueues during another event's turn.
//!
//! A turn adopts every op it enqueued, but a continuation of another event
//! can run in its microtask checkpoint. Its ops go to that event's mailbox,
//! and only that event's driver takes, polls and cancels them (`js::adopt`).
//! The mailbox closes when its event stops taking ops. From then on it
//! refuses every hand-off and returns the op, so the turn that made it keeps
//! it: the continuation is running, and background work of a Durable Object
//! goes on after its event ends.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use crate::asyncrt::{OpFuture, OpLifetime};

/// A handed op: its promise id, the work, and its lifetime classification.
pub(super) type HandedOp = (u64, OpFuture, OpLifetime);

pub(super) struct Mailbox {
    /// `None` once closed. A closed mailbox parks nothing: an op no driver
    /// will take would hold its `Global<PromiseResolver>` for the life of the
    /// isolate.
    queue: Mutex<Option<Vec<HandedOp>>>,
    /// How many ops `queue` holds, readable without its lock. A driver asks
    /// on every pass of its wake loop, and the answer is almost always no.
    len: AtomicUsize,
}

impl Mailbox {
    pub(super) fn new() -> Self {
        Self {
            queue: Mutex::new(Some(Vec::new())),
            len: AtomicUsize::new(0),
        }
    }

    /// Leave an op for the driver, or return it when the mailbox is closed.
    pub(super) fn hand(
        &self,
        id: u64,
        future: OpFuture,
        lifetime: OpLifetime,
    ) -> Result<(), OpFuture> {
        let mut queue = self.queue.lock().unwrap();
        let Some(queue) = queue.as_mut() else {
            return Err(future);
        };
        queue.push((id, future, lifetime));
        // Published under the lock, so a reader that sees this count can take
        // the lock and find the op there.
        self.len.store(queue.len(), Ordering::Release);
        Ok(())
    }

    /// Whether an op waits, without locking.
    ///
    /// A `false` answer is authoritative for the driver that asks it. Only
    /// that driver empties the queue, so nothing it must see can appear and
    /// vanish behind this read; a hand-off that lands right after it wakes
    /// the driver instead (`IoContext::handed_ready`).
    pub(super) fn has_ops(&self) -> bool {
        self.len.load(Ordering::Acquire) != 0
    }

    pub(super) fn is_open(&self) -> bool {
        self.queue.lock().unwrap().is_some()
    }

    /// Everything waiting, for the driver to adopt.
    pub(super) fn take(&self) -> Vec<HandedOp> {
        let mut queue = self.queue.lock().unwrap();
        self.len.store(0, Ordering::Release);
        queue.as_mut().map(std::mem::take).unwrap_or_default()
    }

    /// Close unless an op waits, and report whether the mailbox is closed.
    ///
    /// A driver that has run out of work calls this as its last look before
    /// it stops polling. The look and the close share the lock `hand` takes,
    /// so a hand-off either lands first, and this answers false so the
    /// driver adopts it, or lands after, and is returned to its sender.
    /// Looking and closing in two steps let a hand-off land between them,
    /// and the op was then dropped with its resolver (denoland/celld#309).
    pub(super) fn close_if_empty(&self) -> bool {
        let mut queue = self.queue.lock().unwrap();
        if queue.as_ref().is_some_and(|queue| !queue.is_empty()) {
            return false;
        }
        *queue = None;
        true
    }

    /// Close and return whatever no driver took, for the caller to drop
    /// with its resolvers.
    #[must_use]
    pub(super) fn close(&self) -> Vec<HandedOp> {
        let mut queue = self.queue.lock().unwrap();
        self.len.store(0, Ordering::Release);
        queue.take().unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::{HandedOp, Mailbox};
    use crate::asyncrt::{OpFuture, OpLifetime};

    fn op() -> OpFuture {
        Box::pin(std::future::pending())
    }

    fn ids(ops: Vec<HandedOp>) -> Vec<u64> {
        ops.into_iter().map(|(id, _, _)| id).collect()
    }

    /// The last look never closes over a waiting op, and once it closes, a
    /// hand-off goes back to its sender.
    #[test]
    fn the_last_look_closes_only_an_empty_mailbox() {
        let mailbox = Mailbox::new();
        assert!(mailbox.hand(1, op(), OpLifetime::Handler).is_ok());
        assert!(mailbox.has_ops());
        assert!(!mailbox.close_if_empty());
        assert!(mailbox.is_open());
        assert_eq!(ids(mailbox.take()), [1]);
        assert!(!mailbox.has_ops());
        assert!(mailbox.close_if_empty());
        assert!(!mailbox.is_open());
        assert!(mailbox.hand(2, op(), OpLifetime::Handler).is_err());
        assert!(!mailbox.has_ops());
        assert!(mailbox.take().is_empty());
    }

    /// Closing yields what no driver took and refuses every later hand-off.
    #[test]
    fn closing_yields_what_no_driver_took() {
        let mailbox = Mailbox::new();
        assert!(mailbox.hand(1, op(), OpLifetime::Handler).is_ok());
        assert!(mailbox.hand(2, op(), OpLifetime::Unrefed).is_ok());
        assert_eq!(ids(mailbox.close()), [1, 2]);
        assert!(!mailbox.has_ops());
        assert!(mailbox.hand(3, op(), OpLifetime::Handler).is_err());
        assert!(mailbox.close().is_empty());
    }
}
