//! [`JobMutex`]: a mutex that storage jobs hold across their file work.

use std::sync::{LockResult, Mutex, MutexGuard, PoisonError};

/// A mutex a storage job may hold across storage calls, as a capture holds
/// a cell's replica across its sync. In production it is a
/// `std::sync::Mutex`: each job runs on a blocking thread of its own and
/// blocks on the lock as on any other.
///
/// A simulated node's storage jobs share the simulation's one thread, and
/// a job suspends at each storage call (`disk_bridge`). A job that blocked
/// on a lock a suspended job holds would stop that thread for good, so
/// there it waits for the holder's release instead. Take the lock in a
/// storage job (`asyncrt::on_disk`, `asyncrt::blocking`) wherever another
/// job may hold it.
pub(crate) struct JobMutex<T> {
    lock: Mutex<T>,
    /// Wakes the jobs waiting for the lock at each release.
    #[cfg(celld_internal_tests)]
    released: std::sync::Arc<tokio::sync::Notify>,
}

/// A held [`JobMutex`].
pub(crate) struct JobMutexGuard<'a, T> {
    guard: MutexGuard<'a, T>,
    #[cfg(celld_internal_tests)]
    released: &'a tokio::sync::Notify,
}

impl<T> JobMutex<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            lock: Mutex::new(value),
            #[cfg(celld_internal_tests)]
            released: Default::default(),
        }
    }

    fn held<'a>(&'a self, guard: MutexGuard<'a, T>) -> JobMutexGuard<'a, T> {
        JobMutexGuard {
            guard,
            #[cfg(celld_internal_tests)]
            released: &self.released,
        }
    }

    /// Take the lock, as `std::sync::Mutex::lock` does.
    ///
    /// # Panics
    ///
    /// In a simulated storage job abandoned while it waits, with an unwind
    /// that ends the job: its holder may be a job abandoned too, which never
    /// releases the lock. So the lock must not be taken in a callback from
    /// C, such as SQLite's VFS, which an unwind must not cross. And in a
    /// simulation outside a job, where waiting would stop its one thread.
    pub(crate) fn lock(&self) -> LockResult<JobMutexGuard<'_, T>> {
        #[cfg(celld_internal_tests)]
        if let Some(locked) = self.lock_simulated() {
            return locked;
        }
        match self.lock.lock() {
            Ok(guard) => Ok(self.held(guard)),
            Err(poisoned) => Err(PoisonError::new(self.held(poisoned.into_inner()))),
        }
    }
}

/// The unwind that ends a job abandoned while it waits for a lock.
#[cfg(celld_internal_tests)]
struct AbandonedWhileLocking;

#[cfg(celld_internal_tests)]
impl<T> JobMutex<T> {
    /// [`Self::lock`] where a wait could stop the simulation's thread: in a
    /// storage job, wait through the bridge, so the job suspends and the
    /// holder runs on; outside one, with no Tokio runtime under it, refuse
    /// to wait. `None` where the lock can block as in production.
    fn lock_simulated(&self) -> Option<LockResult<JobMutexGuard<'_, T>>> {
        use std::sync::TryLockError;
        let in_job = crate::disk_bridge::in_job();
        if !in_job && tokio::runtime::Handle::try_current().is_ok() {
            return None;
        }
        loop {
            match self.lock.try_lock() {
                Ok(guard) => return Some(Ok(self.held(guard))),
                Err(TryLockError::Poisoned(poisoned)) => {
                    return Some(Err(PoisonError::new(self.held(poisoned.into_inner()))));
                }
                Err(TryLockError::WouldBlock) => assert!(
                    in_job,
                    "a simulated lock was taken outside a storage job while a suspended job \
                     holds it: take it in asyncrt::on_disk or asyncrt::blocking"
                ),
            }
            // The simulation has one thread: nothing releases the lock
            // before this wait is polled, which is when it registers.
            let released = self.released.clone();
            let woken = crate::disk_bridge::call(async move {
                released.notified().await;
                Ok(())
            });
            if woken.is_err() {
                std::panic::resume_unwind(Box::new(AbandonedWhileLocking));
            }
        }
    }
}

impl<T> std::ops::Deref for JobMutexGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T> std::ops::DerefMut for JobMutexGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

/// A release wakes the waiting jobs; a woken job runs only after this drop
/// has released the lock, as the simulation has one thread.
#[cfg(celld_internal_tests)]
impl<T> Drop for JobMutexGuard<'_, T> {
    fn drop(&mut self) {
        self.released.notify_waiters();
    }
}
