//! How long an outbound `fetch` may take, as three limits rather than one.
//!
//! A single deadline over the whole exchange cannot tell a host that never
//! answers from a model that is still streaming its answer: long enough for
//! the one, it is slow to notice the other, and a reasoning model's turn
//! outlasted 120 s mid-stream, an answer its user had already paid for. So:
//!
//! - **headers** (`CELLD_FETCH_TIMEOUT_S`, 300 s) bounds the wait for the
//!   response head. A non-streamed model call sends its head only once the
//!   whole answer is done, so this is as long as one such answer.
//! - **idle** (`CELLD_FETCH_IDLE_TIMEOUT_S`, 120 s) bounds the silence
//!   between body chunks while the body is read. A live stream sends a chunk
//!   every few seconds at most; a provider may think silently before its
//!   first token, hence two minutes.
//! - **total** (`CELLD_FETCH_TOTAL_TIMEOUT_S`, 1,800 s) bounds the whole
//!   exchange, a last resort for a stream that never ends.

use futures_util::StreamExt;

use crate::asyncrt;
use crate::engine_api::HttpChunkStream;

pub(crate) struct FetchLimits {
    headers_ms: u64,
    idle_ms: u64,
    total_ms: u64,
    /// When the request started, on `asyncrt::mono_ms`.
    started_ms: u64,
}

fn seconds(name: &str, default: u64) -> u64 {
    crate::env_vars::positive_or(name, default)
        .unwrap_or_else(|_| panic!("validated {name}"))
        .saturating_mul(1_000)
}

impl FetchLimits {
    /// The limits of a request that starts now.
    pub(crate) fn start() -> Self {
        Self {
            headers_ms: seconds("CELLD_FETCH_TIMEOUT_S", 300),
            idle_ms: seconds("CELLD_FETCH_IDLE_TIMEOUT_S", 120),
            total_ms: seconds("CELLD_FETCH_TOTAL_TIMEOUT_S", 1_800),
            started_ms: asyncrt::mono_ms(),
        }
    }

    fn total_deadline_ms(&self) -> u64 {
        self.started_ms.saturating_add(self.total_ms)
    }

    /// Wait for the response head, within the headers and total limits.
    pub(crate) async fn head<T>(
        &self,
        send: impl std::future::Future<Output = T>,
    ) -> Result<T, String> {
        let deadline =
            (self.started_ms.saturating_add(self.headers_ms)).min(self.total_deadline_ms());
        asyncrt::timeout_at(deadline, send).await.map_err(|_| {
            format!(
                "fetch: no response within {} s",
                self.headers_ms.min(self.total_ms) / 1_000
            )
        })
    }

    /// The response body, failing once it sends nothing for the idle limit
    /// or the exchange outlasts the total one. The idle clock runs only
    /// while a reader waits for a chunk, so a reader that pauses is not
    /// charged for its own pause.
    pub(crate) fn body(self, response: reqwest::Response) -> HttpChunkStream {
        let limits = self;
        let body = response.bytes_stream().map(|chunk| {
            chunk
                .map(|bytes| bytes.to_vec())
                .map_err(|error| format!("response stream: {error}"))
        });
        let body = Box::pin(body);
        Box::pin(futures_util::stream::unfold(
            Some((body, limits)),
            |state| async move {
                let (mut body, limits) = state?;
                let total = limits.total_deadline_ms();
                let idle = asyncrt::mono_ms().saturating_add(limits.idle_ms);
                match asyncrt::timeout_at(idle.min(total), body.next()).await {
                    Ok(Some(chunk)) => Some((chunk, Some((body, limits)))),
                    Ok(None) => None,
                    Err(_) => {
                        let error = if asyncrt::mono_ms() >= total {
                            format!(
                                "response stream: the exchange outlasted {} s",
                                limits.total_ms / 1_000
                            )
                        } else {
                            format!(
                                "response stream: nothing arrived for {} s",
                                limits.idle_ms / 1_000
                            )
                        };
                        // Dropping the body closes the connection.
                        Some((Err(error), None))
                    }
                }
            },
        ))
    }
}
