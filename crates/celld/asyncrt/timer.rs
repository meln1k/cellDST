//! Sleeps, timeouts, intervals and the actor's timer queue, all on the
//! current domain's monotonic clock.

use super::{mono_ms, with_current};
use std::fmt;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

pub type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Sleep until the current domain's monotonic clock reads `deadline_ms`.
pub fn sleep_until(deadline_ms: u64) -> Sleep {
    with_current("sleep_until", |exec| exec.sleep_until(deadline_ms))
}

pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(mono_ms().saturating_add(duration.as_millis() as u64))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed;

impl fmt::Display for Elapsed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("deadline elapsed")
    }
}

impl std::error::Error for Elapsed {}

pub async fn timeout_at<F>(deadline_ms: u64, future: F) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    let mut future = Box::pin(future);
    let mut deadline = sleep_until(deadline_ms);
    poll_fn(move |context| {
        if let Poll::Ready(output) = future.as_mut().poll(context) {
            return Poll::Ready(Ok(output));
        }
        if mono_ms() >= deadline_ms {
            return Poll::Ready(Err(Elapsed));
        }
        if deadline.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(Elapsed));
        }
        Poll::Pending
    })
    .await
}

pub async fn timeout<F>(duration: Duration, future: F) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    timeout_at(
        mono_ms().saturating_add(duration.as_millis() as u64),
        future,
    )
    .await
}

/// The names `tokio_util::time::delay_queue` gives.
pub mod delay_queue {
    /// One entry of a [`super::DelayQueue`]: its deadline on the domain's
    /// monotonic clock, then its insertion order.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct Key(pub(super) u64, pub(super) u64);

    /// A value whose delay ran out.
    pub struct Expired<T>(pub(super) T);

    impl<T> Expired<T> {
        pub fn into_inner(self) -> T {
            self.0
        }
    }
}

/// The timer queue of the Actor's run loop (`actor/production.rs`), on the
/// current domain's clock, with the part of `tokio_util`'s surface the loop
/// uses. Entries expire in deadline order, and in insertion order within one
/// millisecond, as a timer wheel yields them.
pub struct DelayQueue<T> {
    entries: std::collections::BTreeMap<delay_queue::Key, T>,
    inserted: u64,
    /// The sleep to the earliest deadline, and that deadline.
    armed: Option<(u64, Sleep)>,
}

impl<T> Default for DelayQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> DelayQueue<T> {
    pub fn new() -> Self {
        Self {
            entries: std::collections::BTreeMap::new(),
            inserted: 0,
            armed: None,
        }
    }

    pub fn insert(&mut self, value: T, delay: Duration) -> delay_queue::Key {
        let key = delay_queue::Key(
            mono_ms().saturating_add(delay.as_millis() as u64),
            self.inserted,
        );
        self.inserted += 1;
        self.entries.insert(key, value);
        key
    }

    /// Remove an entry that has not expired. Panics on a spent key, as
    /// `tokio_util`'s queue does.
    pub fn remove(&mut self, key: &delay_queue::Key) -> delay_queue::Expired<T> {
        delay_queue::Expired(
            self.entries
                .remove(key)
                .expect("the key is not in the delay queue"),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

impl<T> Unpin for DelayQueue<T> {}

impl<T> futures_util::Stream for DelayQueue<T> {
    type Item = delay_queue::Expired<T>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some((&key, _)) = this.entries.first_key_value() else {
            this.armed = None;
            return Poll::Ready(None);
        };
        if key.0 > mono_ms() {
            if this.armed.as_ref().map(|(deadline, _)| *deadline) != Some(key.0) {
                this.armed = Some((key.0, sleep_until(key.0)));
            }
            let (_, sleep) = this.armed.as_mut().expect("the sleep was just armed");
            if sleep.as_mut().poll(context).is_pending() {
                return Poll::Pending;
            }
        }
        this.armed = None;
        let value = this.entries.remove(&key).expect("the first entry exists");
        Poll::Ready(Some(delay_queue::Expired(value)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MissedTickBehavior {
    Burst,
    Delay,
    Skip,
}

pub struct Interval {
    next_ms: u64,
    period_ms: u64,
    behavior: MissedTickBehavior,
}

impl Interval {
    pub fn set_missed_tick_behavior(&mut self, behavior: MissedTickBehavior) {
        self.behavior = behavior;
    }

    pub async fn tick(&mut self) {
        sleep_until(self.next_ms).await;
        let now = mono_ms();
        self.next_ms = match self.behavior {
            MissedTickBehavior::Burst => self.next_ms.saturating_add(self.period_ms),
            MissedTickBehavior::Delay => now.saturating_add(self.period_ms),
            MissedTickBehavior::Skip => {
                let missed = now.saturating_sub(self.next_ms) / self.period_ms.max(1);
                self.next_ms
                    .saturating_add(missed.saturating_add(1).saturating_mul(self.period_ms))
            }
        };
    }
}

pub fn interval(period: Duration) -> Interval {
    Interval {
        next_ms: mono_ms(),
        period_ms: period.as_millis().max(1) as u64,
        behavior: MissedTickBehavior::Burst,
    }
}

pub fn interval_at(start_ms: u64, period: Duration) -> Interval {
    Interval {
        next_ms: start_ms,
        period_ms: period.as_millis().max(1) as u64,
        behavior: MissedTickBehavior::Burst,
    }
}
