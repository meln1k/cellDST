//! Joining a caller's client end to a socket that another isolate, or another
//! node, answered a subrequest's upgrade with.
//!
//! A same-isolate pair links its two ends directly and never involves the
//! host. These pairs cannot: the caller accepted a client end in its own
//! isolate, and the server end lives in a loaded Worker's isolate, in a
//! Durable Object's isolate, or on the node that owns the object. So the host
//! carries each direction, by the route an external client's frames take.

use super::*;
use celld::js::{WsBind, WsIn, WsOut, WsPull, WsPullSender};

/// Carry frames between the caller's client end `id` and `bound` until
/// either side closes.
///
/// `op_ws_bind_target` registered `id` and its pull queue on the JavaScript
/// thread, so a frame the caller sends right after `accept()` waits here.
/// This function registers the caller's frame channel once and unregisters
/// it on every exit. Nothing awaits `reply`: the socket is already open.
pub(super) async fn bind_websocket(
    app: AppHandle,
    id: u64,
    bound: WsBind,
    pull: Option<WsPullSender>,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<celld::js::OutboundWsOpen>>,
) -> anyhow::Result<()> {
    let Some(pull) = pull else {
        let _ = reply.send(Err(anyhow::anyhow!(
            "a bound WebSocket target needs an isolate queue"
        )));
        celld::js::ws_unregister(id);
        return Ok(());
    };
    let (caller_tx, from_caller) = mpsc::unbounded_channel();
    celld::js::ws_register(id, caller_tx);
    let _ = reply.send(Ok(celld::js::OutboundWsOpen {
        protocol: None,
        declined: None,
    }));
    match bound {
        WsBind::Worker(worker) => worker_pipe(worker, from_caller, pull).await,
        WsBind::Cell(target) => cell_pipe(&app, target, from_caller, pull).await,
        WsBind::Tunnel(upgrade) => tunnel_pipe(id, upgrade, from_caller, pull).await,
    }
    // The caller's pull queue stays: its reader forgets it after reading the
    // close a pipe queued, or the sender's drop that stands for one.
    celld::js::ws_unregister(id);
    Ok(())
}

/// A loaded Worker's socket. Both ends are isolate-polled, so each direction
/// moves a socket's output into the other's pull queue: the exchange
/// `worker_websocket_task` runs with an external client. The loaded socket
/// learns how it closed, as it does there; the caller learns of a close the
/// loaded Worker sent.
async fn worker_pipe(
    worker: celld::js::WorkerWebSocket,
    mut from_caller: mpsc::UnboundedReceiver<WsOut>,
    pull: WsPullSender,
) {
    let inbound = worker.inbound();
    // The registration flushes what the loaded Worker sent before the pipe
    // existed.
    let (loaded_tx, mut from_loaded) = mpsc::unbounded_channel();
    celld::js::ws_register(worker.id(), loaded_tx);
    // A side that ends without a close frame retired with its request.
    let mut close = (1006, String::new(), false);
    loop {
        celld::asyncrt::select! {
            frame = from_caller.recv() => match frame {
                Some(WsOut::Text(text)) => {
                    if inbound.send(WsPull::Text(text)).await.is_err() { break; }
                }
                Some(WsOut::Binary(bytes)) => {
                    if inbound.send(WsPull::Binary(bytes)).await.is_err() { break; }
                }
                Some(WsOut::Close(code, reason)) => {
                    close = (code, reason, true);
                    break;
                }
                None => break,
            },
            frame = from_loaded.recv() => match frame {
                Some(WsOut::Text(text)) => {
                    if pull.send(WsPull::Text(text)).await.is_err() { break; }
                }
                Some(WsOut::Binary(bytes)) => {
                    if pull.send(WsPull::Binary(bytes)).await.is_err() { break; }
                }
                Some(WsOut::Close(code, reason)) => {
                    let _ = pull.send_close(code, reason.clone(), true);
                    close = (code, reason, true);
                    break;
                }
                None => break,
            },
        }
    }
    let _ = inbound.send_close(close.0, close.1, close.2);
    // Dropping the loaded socket unregisters it.
    drop(worker);
}

/// A Durable Object's socket in this process. Each direction takes the route
/// an external client's frames take, `dispatch_ws_message` into the cell and
/// a pull queue out to the caller, which is also why a hibernatable server
/// end needs nothing special here.
async fn cell_pipe(
    app: &AppHandle,
    target: celld::js::WsTarget,
    mut from_caller: mpsc::UnboundedReceiver<WsOut>,
    pull: WsPullSender,
) {
    // The registration flushes what the cell queued before it had anywhere
    // to send: its greeting frame is queued while its own fetch handler
    // still runs.
    let socket = SocketRoute::of(&target);
    let (cell_tx, mut from_cell) = mpsc::unbounded_channel();
    celld::js::ws_register(target.id, cell_tx);
    // Set only by a close the caller sent. A close from the cell needs no
    // entry here: the isolate that sent it has already told the cell's own
    // handler, and telling it again would be a second `webSocketClose`.
    let mut caller_close: Option<(u16, String)> = None;
    loop {
        celld::asyncrt::select! {
            frame = from_caller.recv() => match frame {
                Some(WsOut::Text(text)) => {
                    if let Err(error) = dispatch_ws_message(
                        app, &socket, target.id, WsIn::Text(text),
                    ).await {
                        tracing::warn!(%error, scope = %target.scope, "kept WebSocket message failed");
                        break;
                    }
                }
                Some(WsOut::Binary(bytes)) => {
                    if let Err(error) = dispatch_ws_message(
                        app, &socket, target.id, WsIn::Binary(bytes),
                    ).await {
                        tracing::warn!(%error, scope = %target.scope, "kept WebSocket message failed");
                        break;
                    }
                }
                Some(WsOut::Close(code, reason)) => {
                    caller_close = Some((code, reason));
                    break;
                }
                // The caller's request retired and took its socket with it.
                None => break,
            },
            frame = from_cell.recv() => match frame {
                Some(WsOut::Text(text)) => {
                    if pull.send(WsPull::Text(text)).await.is_err() { break; }
                }
                Some(WsOut::Binary(bytes)) => {
                    if pull.send(WsPull::Binary(bytes)).await.is_err() { break; }
                }
                Some(WsOut::Close(code, reason)) => {
                    let _ = pull.send_close(code, reason, true);
                    break;
                }
                None => break,
            },
        }
    }
    if let Some((code, reason)) = caller_close {
        let _ = dispatch_ws_closed(app, &socket, target.id, code, reason, true).await;
    }
    app.websocket_closed(socket.cell().to_string(), target.id);
    celld::js::ws_unregister(target.id);
}

/// A Durable Object's socket on another node. The owner serves the tunneled
/// connection as it serves any client's socket, so this end is that client:
/// it speaks masked frames over the connection, as `new WebSocket()` does
/// over its own, and a close either side sends crosses as a close frame.
///
/// A connection that never upgrades closes the caller's socket abnormally
/// (1006), as does a tunnel that dies later. A returned 101 instead tells
/// its client 1012 (`peer_tunnel::splice`), because the splice copies bytes
/// and must write a whole close frame of its own.
async fn tunnel_pipe(
    id: u64,
    upgrade: hyper::upgrade::OnUpgrade,
    mut from_caller: mpsc::UnboundedReceiver<WsOut>,
    pull: WsPullSender,
) {
    let sink = OutboundWebSocketSink::Isolate(pull);
    match upgrade.await {
        Ok(upgraded) => {
            let socket = fastwebsockets::WebSocket::after_handshake(
                hyper_util::rt::TokioIo::new(upgraded),
                fastwebsockets::Role::Client,
            );
            sink.pump(id, socket, &mut from_caller).await;
        }
        Err(error) => {
            tracing::warn!(%error, "tunneled WebSocket did not open");
            let _ = sink.closed(id, 1006, String::new(), false).await;
        }
    }
}
