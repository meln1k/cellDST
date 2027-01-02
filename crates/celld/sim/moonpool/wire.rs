//! Peer and client requests over moonpool's simulated TCP.
//!
//! Production speaks HTTP through hyper and reqwest, which do not replay,
//! so the simulated wire carries the same request in a small frame: the
//! method, the path, the headers and the body, then the status, the
//! headers and the body back, one request per connection. What a
//! connection carries is what production signs and verifies: a node's log
//! and handoff requests are signed by its `PeerAuth`, and the peer refuses,
//! limits, verifies and dispatches them with `crate::peer_routes`, as
//! `main`'s router does. Partitions, clogs, resets and lost connections
//! from moonpool's network reach every request.
//!
//! The ordered log stream (`/peer/log/stream`) ships dark and is not
//! carried: a node's leader uses one-shot appends.

use crate::actor::AppHandle;
use crate::node_log::LogTransport;
use crate::peer_auth::PeerAuth;
use crate::peer_routes::{self, PeerAnswer, PeerRequest, MAX_PEER_FORWARD_BODY_BYTES};
use crate::sim::ingress::{self, Served};
use crate::sim::io::cell_host::EPOCH_HEADER;
use anyhow::Context as _;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use futures_util::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use moonpool_sim::{NetworkProvider as _, SimNetworkProvider, SimTimeProvider, TimeProvider as _};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/// The port every simulated node listens on, for peers and clients alike.
pub(crate) const PORT: u16 = 4000;

/// The largest request or answer head: hyper's default header budget is
/// far below it.
const HEAD_CAP: usize = 64 << 10;

/// What a log request without a deadline of its own waits for, as the
/// production client's whole-request timeout bounds it.
const PEER_TIMEOUT: Duration = Duration::from_secs(10);

/// A client marks the hops after its first with this header: they stand
/// for the node's forward to the owner, a peer request, which a draining
/// node still serves.
const FORWARDED: &str = "x-celld-sim-forwarded";

/// Where a client is sent instead: the owner's node name.
const OWNER: &str = "x-celld-sim-owner";

/// One request or answer: its first line (a method or a status), its path,
/// and its headers. Its body follows it as a part of its own.
#[derive(serde::Serialize, serde::Deserialize)]
struct Head {
    line: String,
    path: String,
    headers: Vec<(String, String)>,
}

fn to_pairs(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .filter_map(|(name, value)| Some((name.to_string(), value.to_str().ok()?.to_string())))
        .collect()
}

fn from_pairs(pairs: Vec<(String, String)>) -> anyhow::Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    for (name, value) in pairs {
        headers.append(
            HeaderName::from_bytes(name.as_bytes())?,
            HeaderValue::from_str(&value)?,
        );
    }
    Ok(headers)
}

async fn write_part(io: &mut (impl AsyncWrite + Unpin), part: &[u8]) -> anyhow::Result<()> {
    let len = u32::try_from(part.len()).context("a frame part over 4 GiB")?;
    io.write_all(&len.to_le_bytes()).await?;
    io.write_all(part).await?;
    Ok(())
}

/// Read one part of at most `cap` bytes, or `None` for a larger one,
/// whose bytes stay unread.
async fn read_part(
    io: &mut (impl AsyncRead + Unpin),
    cap: usize,
) -> anyhow::Result<Option<Vec<u8>>> {
    let mut len = [0_u8; 4];
    io.read_exact(&mut len).await?;
    let len = u32::from_le_bytes(len) as usize;
    if len > cap {
        return Ok(None);
    }
    let mut part = vec![0_u8; len];
    io.read_exact(&mut part).await?;
    Ok(Some(part))
}

async fn read_head(io: &mut (impl AsyncRead + Unpin)) -> anyhow::Result<Head> {
    let head = read_part(io, HEAD_CAP)
        .await?
        .context("a frame head over the cap")?;
    Ok(serde_json::from_slice(&head)?)
}

async fn write_message(
    io: &mut (impl AsyncWrite + Unpin),
    head: &Head,
    body: &[u8],
) -> anyhow::Result<()> {
    write_part(io, &serde_json::to_vec(head)?).await?;
    write_part(io, body).await?;
    io.flush().await?;
    Ok(())
}

/// A node's side of the wire: its network and its own clock.
#[derive(Clone)]
pub(crate) struct Wire {
    pub(crate) net: SimNetworkProvider,
    pub(crate) time: SimTimeProvider,
}

/// An answer: its status, its headers and its body.
pub(crate) type Answer = (StatusCode, HeaderMap, Vec<u8>);

/// How long one exchange may take: its connect, and the whole request.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Deadlines {
    pub(crate) connect: Option<Duration>,
    pub(crate) whole: Option<Duration>,
}

async fn within<T>(
    time: &SimTimeProvider,
    deadline: Option<Duration>,
    future: impl Future<Output = anyhow::Result<T>> + Send,
) -> anyhow::Result<T>
where
    T: Send,
{
    match deadline {
        Some(deadline) => match time.timeout(deadline, future).await {
            Ok(result) => result,
            Err(_) => anyhow::bail!("timed out after {deadline:?}"),
        },
        None => future.await,
    }
}

impl Wire {
    /// Send one request to `addr` and read its answer.
    pub(crate) async fn exchange(
        &self,
        addr: &str,
        method: &Method,
        path_and_query: &str,
        headers: &HeaderMap,
        body: &[u8],
        deadlines: Deadlines,
    ) -> anyhow::Result<Answer> {
        let head = Head {
            line: method.to_string(),
            path: path_and_query.to_string(),
            headers: to_pairs(headers),
        };
        let exchange = async {
            let connect = async { Ok(self.net.connect(addr).await?) };
            let mut stream = within(&self.time, deadlines.connect, connect).await?;
            write_message(&mut stream, &head, body).await?;
            let head = read_head(&mut stream).await?;
            let body = read_part(&mut stream, MAX_PEER_FORWARD_BODY_BYTES)
                .await?
                .context("an answer body over the cap")?;
            let status = StatusCode::from_u16(head.line.parse()?)?;
            anyhow::Ok((status, from_pairs(head.headers)?, body))
        };
        within(&self.time, deadlines.whole, exchange)
            .await
            .with_context(|| format!("{method} {addr}{path_and_query}"))
    }
}

/// The node log's peer transport: signed posts over the wire.
pub(crate) struct WireLogTransport {
    pub(crate) wire: Wire,
    pub(crate) auth: Arc<PeerAuth>,
}

impl LogTransport for WireLogTransport {
    fn post<'a>(
        &'a self,
        node: &'a str,
        addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        deadline: Option<Duration>,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>> {
        Box::pin(async move {
            let headers = self.auth.signed_headers("POST", path, &body, node)?;
            // `SignedPeerTransport`'s client sets no connect timeout.
            let deadlines = Deadlines {
                connect: None,
                whole: Some(deadline.unwrap_or(PEER_TIMEOUT)),
            };
            let (status, headers, body) = self
                .wire
                .exchange(addr, &Method::POST, path, &headers, &body, deadlines)
                .await?;
            crate::node_log::check_peer_answer(node, status, &headers)?;
            Ok(body.into())
        })
    }
}

/// The donor's handoff client: its signed request, carried over the wire.
pub(crate) struct WireHandoffTransport {
    pub(crate) wire: Wire,
}

#[async_trait::async_trait]
impl crate::actor::HandoffTransport for WireHandoffTransport {
    async fn send(&self, request: reqwest::Request) -> anyhow::Result<reqwest::Response> {
        let url = request.url();
        let host = url.host_str().context("a handoff URL without a host")?;
        let port = url.port().context("a handoff URL without a port")?;
        let path_and_query = match url.query() {
            Some(query) => format!("{}?{query}", url.path()),
            None => url.path().to_string(),
        };
        let body = match request.body() {
            None => Vec::new(),
            Some(body) => body.as_bytes().context("a streamed handoff body")?.to_vec(),
        };
        // The donor's client bounds the connect and nothing after it, so a
        // peer that took the request and stopped holds it until it runs
        // again or dies.
        let deadlines = Deadlines {
            connect: Some(crate::machine::PEER_CONNECT_TIMEOUT),
            whole: None,
        };
        let (status, headers, body) = self
            .wire
            .exchange(
                &format!("{host}:{port}"),
                request.method(),
                &path_and_query,
                request.headers(),
                &body,
                deadlines,
            )
            .await?;
        let mut response = axum::http::Response::builder().status(status);
        for (name, value) in &headers {
            response = response.header(name, value);
        }
        Ok(response.body(body)?.into())
    }
}

/// What a node's listener serves, and the planted bugs that live at a peer.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Serving {
    /// The listener `main` runs during predecessor recovery: only seal and
    /// tail, before the node holds a lease.
    pub(crate) recovering: bool,
    /// A planted bug: the peer acknowledges a handoff it never acquired.
    pub(crate) eager_handoff_ack: bool,
    /// A planted bug: the recovery listener refuses seal and tail too, as
    /// if it answered them only once recovered.
    pub(crate) no_recovery_seal_tail: bool,
    /// A planted bug: the peer refuses a request signed for another node
    /// without marking the route stale.
    pub(crate) unmarked_stale_owner: bool,
}

fn plain(status: StatusCode, body: impl Into<Vec<u8>>) -> Answer {
    (status, HeaderMap::new(), body.into())
}

/// Production adds the protocol version to every peer answer.
fn peer_answer(answer: PeerAnswer) -> Answer {
    let mut headers = answer.headers();
    headers.insert(
        HeaderName::from_static(crate::peer_auth::RESPONSE_VERSION_HEADER),
        HeaderValue::from_static(crate::peer_auth::PROTOCOL_VERSION_TEXT),
    );
    (answer.status, headers, answer.body)
}

/// One peer request a node answered, as its listener heard it: the path,
/// the request's body and the answer. The checks read follower append
/// confirmations and refusals from it.
pub(crate) struct Heard<'a> {
    pub(crate) path: &'a str,
    /// The node that signed the request, as its headers name it.
    pub(crate) source: Option<&'a str>,
    pub(crate) body: &'a [u8],
    pub(crate) status: StatusCode,
    pub(crate) answer: &'a [u8],
}

/// Read one request from `stream`, answer it, and close the connection.
/// `seen` hears the path of each request read, and `heard` each peer
/// request with its answer.
pub(crate) async fn serve_connection(
    app: &AppHandle,
    serving: Serving,
    seen: &(dyn Fn(&str) + Sync),
    heard: &(dyn Fn(Heard<'_>) + Sync),
    mut stream: impl AsyncRead + AsyncWrite + Unpin + Send,
) {
    let Ok(head) = read_head(&mut stream).await else {
        return;
    };
    seen(
        head.path
            .split_once('?')
            .map_or(head.path.as_str(), |(path, _)| path),
    );
    let entered_us = crate::asyncrt::mono_us();
    let routed = route(app, serving, head, &mut stream, entered_us, heard).await;
    let (status, headers, body) = match routed {
        Ok(answer) => answer,
        Err(error) => plain(StatusCode::BAD_REQUEST, format!("{error:#}")),
    };
    let head = Head {
        line: status.as_u16().to_string(),
        path: String::new(),
        headers: to_pairs(&headers),
    };
    // A client that went away hears nothing, as over a real socket.
    if write_message(&mut stream, &head, &body).await.is_ok() {
        let _ = stream.close().await;
    }
}

async fn route(
    app: &AppHandle,
    serving: Serving,
    head: Head,
    stream: &mut (impl AsyncRead + Unpin + Send),
    entered_us: u64,
    heard: &(dyn Fn(Heard<'_>) + Sync),
) -> anyhow::Result<Answer> {
    let method = Method::from_bytes(head.line.as_bytes())?;
    let headers = from_pairs(head.headers)?;
    let path_and_query = head.path;
    let path = path_and_query
        .split_once('?')
        .map_or(path_and_query.as_str(), |(path, _)| path);
    let recovery_route = matches!(path, "/peer/log/seal" | "/peer/log/tail");
    if serving.recovering && (serving.no_recovery_seal_tail || !recovery_route) {
        let answer = plain(
            StatusCode::SERVICE_UNAVAILABLE,
            "predecessor recovery in progress",
        );
        heard(Heard {
            path,
            source: headers
                .get("x-cells-peer-source")
                .and_then(|value| value.to_str().ok()),
            body: &[],
            status: answer.0,
            answer: &answer.2,
        });
        return Ok(answer);
    }
    if path == "/peer/handoff" || path.starts_with("/peer/log/") {
        let limit = match peer_routes::before_body(app, path) {
            Ok(limit) => limit,
            Err(refused) => return Ok(peer_answer(refused)),
        };
        let Some(body) = read_part(stream, limit).await? else {
            return Ok(peer_answer(peer_routes::too_large()));
        };
        let request = PeerRequest {
            method: &method,
            path_and_query: &path_and_query,
            headers: &headers,
            body: &body,
            entered_us,
        };
        if path == "/peer/handoff" && serving.eager_handoff_ack {
            return Ok(peer_answer(eager_handoff_ack(app, &request)));
        }
        let answer = match peer_routes::serve(app, path, &request).await {
            peer_routes::Served::Answer(mut answer) => {
                answer.stale_route &= !serving.unmarked_stale_owner;
                peer_answer(answer)
            }
            peer_routes::Served::Stream(_) => peer_answer(PeerAnswer::new(
                StatusCode::BAD_REQUEST,
                b"stream requires an upgradable connection".to_vec(),
            )),
        };
        heard(Heard {
            path,
            source: headers
                .get("x-cells-peer-source")
                .and_then(|value| value.to_str().ok()),
            body: &body,
            status: answer.0,
            answer: &answer.2,
        });
        return Ok(answer);
    }
    let Some(cell) = path.strip_prefix("/cell/") else {
        return Ok(plain(StatusCode::NOT_FOUND, "no such route"));
    };
    let Some(body) = read_part(stream, app.max_request_body_bytes).await? else {
        return Ok(plain(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request body too large",
        ));
    };
    Ok(serve_client(app, cell, &method, &headers, &body).await)
}

/// The planted bug's answer: everything the shipped route checks first,
/// then the next epoch, as if acquired.
fn eager_handoff_ack(app: &AppHandle, request: &PeerRequest<'_>) -> PeerAnswer {
    if let Err(refused) = peer_routes::admit(app, request) {
        return refused;
    }
    let handoff = match peer_routes::decode_handoff(request.body) {
        Ok(handoff) => handoff,
        Err(refused) => return refused,
    };
    let response = crate::actor::HandoffResponse {
        node: app.peer_auth.source().to_string(),
        addr: app.advertise.clone(),
        epoch: handoff.released_epoch + 1,
        peer_protocol: crate::peer_auth::PROTOCOL_VERSION,
        published: true,
    };
    let body = serde_json::to_vec(&response).expect("a handoff response encodes");
    PeerAnswer::new(StatusCode::OK, body)
}

/// A client's request to a cell. The first hop enters by the public
/// listener, which a draining node has closed.
async fn serve_client(
    app: &AppHandle,
    cell: &str,
    method: &Method,
    headers: &HeaderMap,
    body: &[u8],
) -> Answer {
    let _admitted = if headers.contains_key(FORWARDED) {
        None
    } else {
        match app.admit_public() {
            None => return plain(StatusCode::SERVICE_UNAVAILABLE, "draining"),
            admitted => admitted,
        }
    };
    match ingress::serve(app, cell, method.as_str(), &String::from_utf8_lossy(body)).await {
        Served::Answer(body, epoch) => {
            let mut headers = HeaderMap::new();
            headers.insert(EPOCH_HEADER, HeaderValue::from(epoch));
            (StatusCode::OK, headers, body.into_bytes())
        }
        Served::Elsewhere(owner) => {
            let mut headers = HeaderMap::new();
            headers.insert(OWNER, HeaderValue::from_str(&owner).expect("a node name"));
            (StatusCode::TEMPORARY_REDIRECT, headers, Vec::new())
        }
        Served::Failed(error) => plain(StatusCode::SERVICE_UNAVAILABLE, error),
    }
}

/// A client's request through the node `node` at `addr_of(node)`: follow
/// redirects to the owner, up to three hops. An answer comes with the node
/// and the epoch that gave it.
pub(crate) async fn call_cell(
    wire: &Wire,
    addr_of: impl Fn(&str) -> Option<String>,
    mut node: String,
    cell: &str,
    method: &Method,
    body: &str,
) -> Result<(String, String, u64), String> {
    let deadlines = Deadlines {
        connect: None,
        whole: Some(PEER_TIMEOUT),
    };
    for hop in 0..3 {
        let Some(addr) = addr_of(&node) else {
            return Err(format!("{node} is unknown"));
        };
        let mut headers = HeaderMap::new();
        if hop > 0 {
            headers.insert(FORWARDED, HeaderValue::from_static("1"));
        }
        let path = format!("/cell/{cell}");
        let (status, headers, body) = wire
            .exchange(&addr, method, &path, &headers, body.as_bytes(), deadlines)
            .await
            .map_err(|error| format!("{node}: {error:#}"))?;
        let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        match status {
            StatusCode::OK => {
                let epoch = header(EPOCH_HEADER)
                    .and_then(|epoch| epoch.parse().ok())
                    .ok_or_else(|| format!("{node} named no epoch"))?;
                return Ok((String::from_utf8_lossy(&body).into_owned(), node, epoch));
            }
            StatusCode::TEMPORARY_REDIRECT => match header(OWNER) {
                Some(owner) => node = owner.to_string(),
                None => return Err(format!("{node} redirected nowhere")),
            },
            _ => return Err(String::from_utf8_lossy(&body).into_owned()),
        }
    }
    Err("too many redirects".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use moonpool_sim::{SimWorld, TcpListenerTrait as _};
    use std::net::IpAddr;

    fn node(world: &SimWorld, host: u8) -> Wire {
        Wire {
            net: SimNetworkProvider::new(world.downgrade(), IpAddr::from([10, 0, 0, host])),
            time: SimTimeProvider::new(world.downgrade()),
        }
    }

    /// The method, path, headers and binary body arrive as sent, and the
    /// status, headers and body come back.
    #[test]
    fn a_request_and_its_answer_cross_the_wire() {
        let mut world = SimWorld::new();
        let (client, server) = (node(&world, 1), node(&world, 2));
        let (status, headers, body) = world.block_on(0, async move {
            let listener = server.net.bind("10.0.0.2:4000").await.unwrap();
            let served = moonpool_sim::executor::spawn("server", async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let head = read_head(&mut stream).await.unwrap();
                let body = read_part(&mut stream, 64).await.unwrap().unwrap();
                let reply = Head {
                    line: "201".into(),
                    path: String::new(),
                    headers: vec![("x-echo".into(), format!("{} {}", head.line, head.path))]
                        .into_iter()
                        .chain(head.headers)
                        .collect(),
                };
                write_message(&mut stream, &reply, &body).await.unwrap();
            });
            let mut headers = HeaderMap::new();
            headers.insert("x-signed", HeaderValue::from_static("yes"));
            let answer = client
                .exchange(
                    "10.0.0.2:4000",
                    &Method::POST,
                    "/peer/log/seal?x=1",
                    &headers,
                    b"\0\xffbody",
                    Deadlines {
                        connect: None,
                        whole: Some(Duration::from_secs(1)),
                    },
                )
                .await
                .unwrap();
            served.await.unwrap();
            answer
        });
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(headers["x-echo"], "POST /peer/log/seal?x=1");
        assert_eq!(headers["x-signed"], "yes");
        assert_eq!(body, b"\0\xffbody");
    }

    /// A part over its cap is refused before its bytes are read, so a
    /// receiver can answer 413 as production does.
    #[test]
    fn a_part_over_its_cap_is_refused_unread() {
        let mut framed = Vec::new();
        moonpool_sim::executor::Executor::new(0)
            .block_on(write_part(&mut framed, &[7; 10]))
            .unwrap();
        let mut over = futures_util::io::Cursor::new(framed.clone());
        let refused = moonpool_sim::executor::Executor::new(0)
            .block_on(read_part(&mut over, 9))
            .unwrap();
        assert!(refused.is_none());
        assert_eq!(over.position(), 4, "only the length was read");
        let mut within = futures_util::io::Cursor::new(framed);
        let read = moonpool_sim::executor::Executor::new(0)
            .block_on(read_part(&mut within, 10))
            .unwrap();
        assert_eq!(read, Some(vec![7; 10]));
    }

    /// A peer that takes the request and never answers fails it at its
    /// deadline, on the node's clock.
    #[test]
    fn a_silent_peer_fails_the_request_at_its_deadline() {
        let mut world = SimWorld::new();
        let (client, server) = (node(&world, 1), node(&world, 2));
        let failed = world.block_on(0, async move {
            let listener = server.net.bind("10.0.0.2:4000").await.unwrap();
            let _held = moonpool_sim::executor::spawn("silent", async move {
                let (stream, _) = listener.accept().await.unwrap();
                std::future::pending::<()>().await;
                drop(stream);
            });
            client
                .exchange(
                    "10.0.0.2:4000",
                    &Method::POST,
                    "/peer/log/tail",
                    &HeaderMap::new(),
                    b"",
                    Deadlines {
                        connect: None,
                        whole: Some(Duration::from_secs(3)),
                    },
                )
                .await
                .unwrap_err()
        });
        assert!(format!("{failed:#}").contains("timed out"), "{failed:#}");
        assert!(world.now() >= Duration::from_secs(3));
        assert!(world.now() < Duration::from_secs(4));
    }
}
