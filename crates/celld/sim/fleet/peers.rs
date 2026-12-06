// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The fleet log's peer traffic between simulated nodes.
//!
//! Production posts each append, seal and tail to a peer over signed HTTP
//! (`SignedPeerTransport`), and the peer's router hands the body to its
//! follower store (`internal_log` in `main.rs`). Here the request travels a
//! few simulated milliseconds, and [`route`], the same dispatch as the
//! router's, runs on the peer's own domain: it stops while the peer is
//! paused and dies with it. The codecs, the leader's lanes and the follower
//! store are the shipping ones. Peer authentication, body limits and the
//! ordered stream (`/peer/log/stream`) are not modelled, so the leader uses
//! its request-shaped path throughout.
//!
//! A draining node's handoff request (`/peer/handoff`) travels the same
//! way, in place of the donor's HTTP client ([`SimHandoffTransport`]). The
//! donor's search, its request and its reading of the answer are the
//! shipping ones, and so is the peer's acquisition (`accept_handoff`). The
//! peer's router is in `main.rs`, which this crate's tests cannot call, so
//! [`handoff`] is `internal_handoff` by hand, without its peer
//! authentication and body limit.

use super::node::DirectoryMap;
use crate::actor::{AppHandle, HandoffAttempt, HandoffRequest, HandoffResponse};
use crate::asyncrt;
use crate::node_log::{FollowerStore, LogTransport};
use rand::Rng as _;
use std::time::Duration;

/// What a request without a deadline of its own waits for a silent peer,
/// as the production client's timeout bounds it.
const SILENT_PEER: Duration = Duration::from_secs(15);

/// The log transport of one node: its peers are the nodes in `directory`,
/// held weakly for the reason [`SimHandoffTransport`] gives.
pub(super) struct SimLogTransport {
    pub(super) directory: std::sync::Weak<std::sync::Mutex<DirectoryMap>>,
}

/// What the peer's router does with one log request.
async fn route(follower: &FollowerStore, path: &str, body: &[u8]) -> anyhow::Result<Vec<u8>> {
    match path {
        "/peer/log/append" => {
            let request = crate::node_log::decode_append(body)?;
            Ok(serde_json::to_vec(&follower.append(request).await)?)
        }
        "/peer/log/seal" => {
            let request = serde_json::from_slice::<crate::node_log::SealReq>(body)?;
            Ok(serde_json::to_vec(&follower.seal(&request).await?)?)
        }
        "/peer/log/tail" => {
            let request = serde_json::from_slice::<crate::node_log::TailWireReq>(body)?;
            let response = follower.tail(&request.request).await?;
            request.encode_response(&response)
        }
        _ => anyhow::bail!("unknown log endpoint"),
    }
}

impl LogTransport for SimLogTransport {
    fn post<'a>(
        &'a self,
        node: &'a str,
        _addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let hop = || Duration::from_millis(asyncrt::rng("peer-network").gen_range(1..5));
            asyncrt::sleep(hop()).await;
            let directory = self.directory.upgrade();
            let peer = directory.and_then(|directory| directory.lock().unwrap().get(node).cloned());
            let Some(peer) = peer else {
                anyhow::bail!("peer {node} is unreachable");
            };
            peer.coverage.lock().unwrap().peer_request(path);
            let (follower, route_path) = (peer.follower.clone(), path.to_string());
            let served = peer
                .domain
                .spawn(async move { route(&follower, &route_path, &body).await });
            let served = asyncrt::timeout(deadline.unwrap_or(SILENT_PEER), served)
                .await
                .map_err(|_| anyhow::anyhow!("peer {node} did not answer {path} in time"))?;
            asyncrt::sleep(hop()).await;
            match served {
                Ok(Ok(body)) => Ok(body.into()),
                // The router answers a failed handler with 400.
                Ok(Err(error)) => Err(crate::node_log::peer_http_error_for_world(400)
                    .context(format!("peer {node} refused {path}: {error:#}"))),
                Err(_) => anyhow::bail!("peer {node} died serving {path}"),
            }
        })
    }
}

/// The handoff transport of one node: its peers are the nodes in
/// `directory`. The directory holds each node's actor, and the actor holds
/// this transport, so a strong reference would keep every run's fleet alive.
pub(super) struct SimHandoffTransport {
    pub(super) directory: std::sync::Weak<std::sync::Mutex<DirectoryMap>>,
    /// A planted bug: the peer acknowledges a cell it never acquired.
    pub(super) eager_ack: bool,
}

/// What the peer's router does with one handoff request: `internal_handoff`
/// in `main.rs`. Returns the status and the body.
async fn handoff(app: &AppHandle, body: &[u8], eager_ack: bool) -> (u16, Vec<u8>) {
    if app.is_draining() {
        return (503, br#"{"ok":false,"draining":true}"#.to_vec());
    }
    let request = match serde_json::from_slice::<HandoffRequest>(body) {
        Ok(request) if !request.cell.is_empty() && request.released_epoch > 0 => request,
        _ => return (400, b"invalid handoff request".to_vec()),
    };
    let answer = |status, owner: celld_logic::AdoptedCell, published| {
        let response = HandoffResponse {
            node: owner.node,
            addr: owner.addr,
            epoch: owner.epoch,
            peer_protocol: owner.peer_protocol,
            published,
        };
        (
            status,
            serde_json::to_vec(&response).expect("a handoff response encodes"),
        )
    };
    if eager_ack {
        let owner = celld_logic::AdoptedCell {
            node: app.peer_auth.source().to_string(),
            addr: app.advertise.clone(),
            epoch: request.released_epoch + 1,
            peer_protocol: crate::peer_auth::PROTOCOL_VERSION,
        };
        return answer(200, owner, true);
    }
    let mut attempt = app
        .accept_handoff(request.cell.clone(), request.released_epoch)
        .await;
    // "Concurrent traffic commonly leaves this successor with a cached
    // route to the donor. The signed release says that exact generation is
    // stale."
    if let Ok(HandoffAttempt::CurrentOwner(owner)) = &attempt {
        if owner.epoch <= request.released_epoch {
            app.invalidate_remote(request.cell.clone(), owner.node.clone(), owner.epoch)
                .await;
            attempt = app
                .accept_handoff(request.cell.clone(), request.released_epoch)
                .await;
        }
    }
    match attempt {
        Ok(HandoffAttempt::Accepted(owner)) if owner.epoch > request.released_epoch => {
            answer(200, owner, true)
        }
        Ok(HandoffAttempt::CurrentOwner(owner)) => answer(409, owner, false),
        Ok(HandoffAttempt::Accepted(_)) | Ok(HandoffAttempt::Refused) | Err(_) => {
            (503, b"handoff capacity unavailable".to_vec())
        }
    }
}

#[async_trait::async_trait]
impl crate::actor::HandoffTransportForTest for SimHandoffTransport {
    async fn send(&self, request: reqwest::Request) -> anyhow::Result<reqwest::Response> {
        // The donor addresses the peer by what its lease advertises,
        // `<node>:4000`.
        let node = request.url().host_str().unwrap_or_default().to_string();
        let body = (request.body().and_then(|body| body.as_bytes()))
            .unwrap_or_default()
            .to_vec();
        let hop = || Duration::from_millis(asyncrt::rng("peer-handoff").gen_range(1..5));
        asyncrt::sleep(hop()).await;
        let directory = self.directory.upgrade();
        let peer = directory.and_then(|directory| directory.lock().unwrap().get(&node).cloned());
        let Some(peer) = peer else {
            anyhow::bail!("peer {node} is unreachable");
        };
        peer.coverage.lock().unwrap().peer_request("/peer/handoff");
        let (app, eager_ack) = (peer.app.clone(), self.eager_ack);
        // The donor's client bounds the connect and nothing after it, so a
        // peer that took the request and stopped holds it until the peer
        // runs again or dies.
        let served = peer
            .domain
            .spawn(async move { handoff(&app, &body, eager_ack).await });
        let Ok((status, body)) = served.await else {
            anyhow::bail!("peer {node} died serving /peer/handoff");
        };
        asyncrt::sleep(hop()).await;
        let response = axum::http::Response::builder()
            .status(status)
            .header(
                crate::peer_auth::RESPONSE_VERSION_HEADER,
                crate::peer_auth::PROTOCOL_VERSION_TEXT,
            )
            .body(body)?;
        Ok(response.into())
    }
}
