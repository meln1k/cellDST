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

use super::storage::Directory;
use crate::asyncrt;
use crate::node_log::{FollowerStore, LogTransport};
use rand::Rng as _;
use std::sync::Arc;
use std::time::Duration;

/// What a request without a deadline of its own waits for a silent peer,
/// as the production client's timeout bounds it.
const SILENT_PEER: Duration = Duration::from_secs(15);

/// The log transport of one node: its peers are the nodes in `directory`.
pub(super) struct SimLogTransport {
    pub(super) directory: Directory,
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
            let Some(peer) = self.directory.lock().unwrap().get(node).cloned() else {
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
