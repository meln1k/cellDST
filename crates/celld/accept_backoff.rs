//! A listener's accept errors. An accept fails for reasons that pass, such
//! as a connection aborted in the backlog or a full descriptor table, so a
//! listener logs the error and pauses for a backoff instead of exiting.

use crate::asyncrt;
use std::time::Duration;

/// The first pause: quick enough to keep peer and health traffic available.
const INITIAL: Duration = Duration::from_millis(10);
/// The longest pause, which bounds the error work of a listener that stays
/// unavailable.
const MAX: Duration = Duration::from_secs(1);

/// One listener's backoff: each failure pauses it twice as long as the last,
/// up to [`MAX`], and an accept starts it over.
pub struct AcceptBackoff {
    /// The listener's name in the log, such as `public`.
    surface: &'static str,
    /// The `event` field of the failure's log line.
    event: &'static str,
    delay: Duration,
    /// When the paused listener accepts again; `None` while it accepts.
    paused_until_ms: Option<u64>,
}

impl AcceptBackoff {
    pub fn new(surface: &'static str, event: &'static str) -> Self {
        Self {
            surface,
            event,
            delay: INITIAL,
            paused_until_ms: None,
        }
    }

    pub fn accepting(&self) -> bool {
        self.paused_until_ms.is_none()
    }

    /// An accept succeeded: the next failure pauses for [`INITIAL`] again.
    pub fn accepted(&mut self) {
        self.delay = INITIAL;
    }

    /// An accept failed: log it and pause the listener.
    pub fn failed(&mut self, error: std::io::Error) {
        tracing::warn!(
            event = self.event,
            surface = self.surface,
            retry_ms = self.delay.as_millis(),
            %error,
            "could not accept {} connection; retrying",
            self.surface
        );
        self.paused_until_ms =
            Some(asyncrt::mono_ms().saturating_add(self.delay.as_millis() as u64));
        self.delay = self.delay.saturating_mul(2).min(MAX);
    }

    /// The end of the pause, as a future that borrows nothing, so a select
    /// can wait on it beside the accept that ends one.
    pub fn resumed(&self) -> asyncrt::Sleep {
        asyncrt::sleep_until(self.paused_until_ms.unwrap_or_else(asyncrt::mono_ms))
    }

    pub fn resume(&mut self) {
        self.paused_until_ms = None;
    }

    /// Wait out the pause a failure began, and accept again.
    pub async fn pause(&mut self) {
        self.resumed().await;
        self.resume();
    }
}
