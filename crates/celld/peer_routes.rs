//! What a node does with a signed peer request: the log tier's follower
//! endpoints and the handoff endpoint.
//!
//! `main`'s HTTP router and the system simulator's wire both call
//! [`before_body`] before reading a body and [`serve`] once it is in hand,
//! so both refuse, limit, verify and dispatch alike. Only the ordered log
//! stream's upgrade (`/peer/log/stream`) stays in `main`, which gets the
//! follower to serve it from [`serve`].

use crate::actor::{AppHandle, HandoffAttempt, HandoffRequest, HandoffResponse};
use crate::node_log::FollowerStore;
use crate::peer_auth::{VerifyError, STALE_ROUTE_HEADER, STALE_ROUTE_VALUE};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use std::sync::Arc;

/// Peer fetches and RPC calls, and log appends, can carry the same
/// application data as public ingress. The frame needs room for its bounded
/// metadata in addition to the application body.
pub const MAX_PEER_FORWARD_BODY_BYTES: usize =
    crate::actor::DEFAULT_MAX_REQUEST_BODY_BYTES + (1 << 20);
/// Control messages contain identifiers and counters, not application data.
pub const MAX_PEER_CONTROL_BODY_BYTES: usize = 64 << 10;

/// The ordered append stream's route.
pub const LOG_STREAM_PATH: &str = "/peer/log/stream";

/// One peer request with its body in hand.
pub struct PeerRequest<'a> {
    pub method: &'a Method,
    pub path_and_query: &'a str,
    pub headers: &'a HeaderMap,
    pub body: &'a [u8],
    /// When the router took the request, before reading its body, on the
    /// node's monotonic clock in microseconds.
    pub entered_us: u64,
}

/// What [`serve`] made of a request.
pub enum Served {
    Answer(PeerAnswer),
    /// An admitted ordered-stream request: the caller upgrades the
    /// connection and serves the stream from this follower.
    Stream(Arc<FollowerStore>),
}

/// A peer route's answer.
pub struct PeerAnswer {
    pub status: StatusCode,
    pub body: Vec<u8>,
    /// It refuses a request signed for another node ([`refusal`]).
    pub stale_route: bool,
}

impl PeerAnswer {
    pub fn new(status: StatusCode, body: Vec<u8>) -> Self {
        Self {
            status,
            body,
            stale_route: false,
        }
    }

    /// The headers the answer carries: the stale-route mark, if it is one.
    pub fn headers(&self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if self.stale_route {
            headers.insert(
                STALE_ROUTE_HEADER,
                HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
        }
        headers
    }
}

fn text(status: StatusCode, body: impl Into<String>) -> PeerAnswer {
    PeerAnswer::new(status, body.into().into_bytes())
}

/// What a peer route refuses before reading the body, or the largest body
/// it reads. A draining node takes no handoff, and a node without a
/// follower store serves no log route.
pub fn before_body(app: &AppHandle, path: &str) -> Result<usize, PeerAnswer> {
    if path == "/peer/handoff" {
        if app.is_draining() {
            return Err(text(
                StatusCode::SERVICE_UNAVAILABLE,
                "{\"ok\":false,\"draining\":true}",
            ));
        }
        return Ok(MAX_PEER_CONTROL_BODY_BYTES);
    }
    if !path.starts_with("/peer/log/") {
        return Err(text(StatusCode::NOT_FOUND, "no such peer route"));
    }
    if app.follower.is_none() {
        return Err(text(StatusCode::NOT_FOUND, "no follower store"));
    }
    // An append includes the LTX bytes from an application transaction,
    // so it needs the same allowance as other application-data routes.
    Ok(if path == crate::node_log::APPEND_PATH {
        MAX_PEER_FORWARD_BODY_BYTES
    } else {
        MAX_PEER_CONTROL_BODY_BYTES
    })
}

/// The answer to a body over the limit [`before_body`] gave.
pub fn too_large() -> PeerAnswer {
    text(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")
}

/// Serve a request to `path` that [`before_body`] let through.
pub async fn serve(app: &AppHandle, path: &str, request: &PeerRequest<'_>) -> Served {
    if let Err(refused) = admit(app, request) {
        return Served::Answer(refused);
    }
    if path == "/peer/handoff" {
        return Served::Answer(match decode_handoff(request.body) {
            Ok(handoff) => serve_handoff(app, handoff).await,
            Err(refused) => refused,
        });
    }
    let Some(follower) = app.follower.clone() else {
        return Served::Answer(text(StatusCode::NOT_FOUND, "no follower store"));
    };
    if path == LOG_STREAM_PATH {
        return Served::Stream(follower);
    }
    Served::Answer(serve_log(&follower, path, request).await)
}

/// Verify a peer request's signature, and that it is a POST.
pub(crate) fn admit(app: &AppHandle, request: &PeerRequest<'_>) -> Result<(), PeerAnswer> {
    app.peer_auth
        .verify(
            request.method,
            request.path_and_query,
            request.headers,
            request.body,
            app.peer_auth.source(),
        )
        .map_err(|error| refusal(&error))?;
    if *request.method != Method::POST {
        return Err(text(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"));
    }
    Ok(())
}

/// The answer to a peer request that failed verification, on every route
/// with a peer-auth gate. One signed for another node is marked a stale
/// route: the caller holds a lease for this address whose node no longer
/// listens here, so it drops the route, or a recovery counts that node
/// gone, instead of retrying the same dead name. No other refusal is
/// marked: a replay, also a 409, proves nothing about the node.
pub fn refusal(error: &VerifyError) -> PeerAnswer {
    PeerAnswer {
        stale_route: matches!(error, VerifyError::WrongTarget),
        ..text(error.status(), error.message())
    }
}

/// The log tier's follower endpoints (`crate::node_log`): append fsyncs
/// entries and answers the ack-all vote, seal persists the fence mark
/// before replying, tail hands recovery the held fragment.
async fn serve_log(
    follower: &Arc<FollowerStore>,
    path: &str,
    request: &PeerRequest<'_>,
) -> PeerAnswer {
    let (body, entered) = (request.body, request.entered_us);
    let result: anyhow::Result<Vec<u8>> = match path {
        // The append body and the tail response are binary — the entries
        // dominate both — while every control message stays JSON.
        crate::node_log::APPEND_PATH => match crate::node_log::decode_append(body) {
            Ok(req) => {
                let collected = crate::asyncrt::mono_us();
                let resp = follower.append(req).await;
                tracing::info!(
                    event = "log_append_router",
                    collect_ms = collected.saturating_sub(entered) / 1000,
                    append_ms = (crate::asyncrt::mono_us() - collected) / 1000,
                    body_len = body.len(),
                    "append routed"
                );
                serde_json::to_vec(&resp).map_err(Into::into)
            }
            Err(error) => Err(error),
        },
        "/peer/log/seal" => match serde_json::from_slice::<crate::node_log::SealReq>(body) {
            Ok(req) => match follower.seal(&req).await {
                Ok(resp) => serde_json::to_vec(&resp).map_err(Into::into),
                Err(error) => Err(error),
            },
            Err(error) => Err(error.into()),
        },
        "/peer/log/tail" => match serde_json::from_slice::<crate::node_log::TailWireReq>(body) {
            Ok(req) => match follower.tail(&req.request).await {
                Ok(response) => req.encode_response(&response),
                Err(error) => Err(error),
            },
            Err(error) => Err(error.into()),
        },
        _ => Err(anyhow::anyhow!("unknown log endpoint")),
    };
    match result {
        Ok(body) => PeerAnswer::new(StatusCode::OK, body),
        Err(error) => text(StatusCode::BAD_REQUEST, format!("{error:#}")),
    }
}

/// A handoff request's body, or the answer that refuses it.
pub(crate) fn decode_handoff(body: &[u8]) -> Result<HandoffRequest, PeerAnswer> {
    match serde_json::from_slice::<HandoffRequest>(body) {
        Ok(request) if !request.cell.is_empty() && request.released_epoch > 0 => Ok(request),
        Ok(_) => Err(text(
            StatusCode::BAD_REQUEST,
            "invalid handoff cell or epoch",
        )),
        Err(error) => Err(text(
            StatusCode::BAD_REQUEST,
            format!("invalid handoff JSON: {error}"),
        )),
    }
}

/// A draining donor asks this node to adopt a cell it released.
async fn serve_handoff(app: &AppHandle, request: HandoffRequest) -> PeerAnswer {
    let mut attempt = app
        .accept_handoff(request.cell.clone(), request.released_epoch)
        .await;
    // Concurrent traffic commonly leaves this successor with a cached route
    // to the donor. The signed release says that exact generation is stale.
    // Retire it and resolve the owner record again; otherwise the successor
    // redirects the donor back to itself forever and no cell is adopted.
    if let Ok(HandoffAttempt::CurrentOwner(owner)) = &attempt {
        if owner.epoch <= request.released_epoch {
            app.invalidate_remote(request.cell.clone(), owner.node.clone(), owner.epoch)
                .await;
            attempt = app
                .accept_handoff(request.cell.clone(), request.released_epoch)
                .await;
        }
    }
    let (status, result) = match attempt {
        Ok(HandoffAttempt::Accepted(owner)) if owner.epoch > request.released_epoch => (
            StatusCode::OK,
            HandoffResponse {
                node: owner.node,
                addr: owner.addr,
                epoch: owner.epoch,
                peer_protocol: owner.peer_protocol,
                published: true,
            },
        ),
        Ok(HandoffAttempt::CurrentOwner(owner)) => (
            StatusCode::CONFLICT,
            HandoffResponse {
                node: owner.node,
                addr: owner.addr,
                epoch: owner.epoch,
                peer_protocol: owner.peer_protocol,
                published: false,
            },
        ),
        Ok(HandoffAttempt::Accepted(_)) | Ok(HandoffAttempt::Refused) | Err(_) => {
            return text(
                StatusCode::SERVICE_UNAVAILABLE,
                "handoff capacity unavailable",
            );
        }
    };
    match serde_json::to_vec(&result) {
        Ok(body) => PeerAnswer::new(status, body),
        Err(_) => text(StatusCode::INTERNAL_SERVER_ERROR, "encode handoff response"),
    }
}
