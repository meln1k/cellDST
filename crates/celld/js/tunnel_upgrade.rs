//! Who owns the caller's half of a tunneled WebSocket 101.
//!
//! When a Durable Object on another node answers a `stub.fetch` upgrade, the
//! caller's node receives the owner's upgraded connection and parks it here.
//! The caller's script holds only the parked id, as `WsTarget::tunnel`. Each
//! request that receives the 101 holds the parked connection until a
//! returned 101 or an `accept()` takes it, or the request retires and drops
//! it, which closes the owner's socket as a client that hung up.
use super::*;

/// Each node's parked connections, by id.
static PARKED: std::sync::OnceLock<Mutex<BTreeMap<u64, hyper::upgrade::OnUpgrade>>> =
    std::sync::OnceLock::new();
/// The id crosses the caller's script. A counter would let a script count its
/// way to another request's parked connection.
static IDS: crate::opaque_id::OpaqueIds =
    crate::opaque_id::OpaqueIds::new(crate::opaque_id::IdKind::TunnelUpgrade);

pub fn park_tunnel_upgrade(upgrade: hyper::upgrade::OnUpgrade) -> u64 {
    let id = IDS.next();
    let parked = PARKED.get_or_init(Default::default);
    parked.lock().unwrap().insert(id, upgrade);
    id
}

/// Take the parked connection `id` names, once. Dropping it closes the
/// tunnel.
pub fn claim_tunnel_upgrade(id: u64) -> Option<hyper::upgrade::OnUpgrade> {
    let parked = PARKED.get_or_init(Default::default);
    parked.lock().unwrap().remove(&id)
}

/// Encode a subrequest's response for the script that made the call, and
/// hold a tunneled 101 in it for the calling request.
///
/// Every response that reaches a script from another isolate or node comes
/// through here, so each request that receives a tunneled 101 holds it, and
/// a service binding or a loaded Worker can forward it. A caller that already
/// retired drops it.
pub(super) fn encode_for_caller(
    caller: &std::sync::Weak<IoContext>,
    response: HttpResponse,
    stream_service: &Arc<HttpStreamService>,
) -> Result<String, String> {
    if let Some(HttpResponseWebSocket::Cell(WsTarget {
        tunnel: Some(parked),
        ..
    })) = &response.websocket
    {
        match caller.upgrade() {
            Some(caller) => caller.tunnels.lock().unwrap().push(*parked),
            None => drop(claim_tunnel_upgrade(*parked)),
        }
    }
    encode_http_response(response, stream_service)
}

/// Release `context`'s hold on `target`'s tunneled 101, as a returned 101
/// takes it over.
pub(super) fn release_hold(context: &IoContext, target: &WsTarget) {
    if let Some(parked) = target.tunnel {
        context
            .tunnels
            .lock()
            .unwrap()
            .retain(|held| *held != parked);
    }
}

/// Take `target`'s parked connection for an `accept()` in `context`.
pub(super) fn claim_held(context: &IoContext, parked: u64) -> Option<hyper::upgrade::OnUpgrade> {
    context
        .tunnels
        .lock()
        .unwrap()
        .retain(|held| *held != parked);
    claim_tunnel_upgrade(parked)
}

/// Drop every parked connection a retiring request still holds.
pub(super) fn drop_held(context: &IoContext) {
    let held: Vec<u64> = context.tunnels.lock().unwrap().drain(..).collect();
    for parked in held {
        drop(claim_tunnel_upgrade(parked));
    }
}
