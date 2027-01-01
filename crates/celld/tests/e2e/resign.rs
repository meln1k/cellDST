//! A proxy in front of the S3 server that signs every request again at the
//! real time, for nodes whose clock libfaketime shifts: VersityGW refuses a
//! request signed more than 15 minutes from its own clock, and, being Go,
//! reads the time without libc, where libfaketime cannot shift it. It signs
//! with object_store's signer, the nodes' own, in this process's clock.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use object_store::aws::{AwsAuthorizer, AwsCredential};
use object_store::client::HttpRequestBody;

use crate::servers::Bucket;

/// Headers that describe the connection or the old signature, which the
/// proxy drops before it signs.
const DROPPED: [&str; 7] = [
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "authorization",
    "x-amz-date",
    "x-amz-content-sha256",
];

struct Signer {
    /// The S3 server, as `http://host:port`.
    upstream: String,
    credential: AwsCredential,
    region: String,
}

/// The proxy, serving until it is dropped.
pub struct Proxy {
    pub endpoint: String,
    _runtime: tokio::runtime::Runtime,
}

impl Proxy {
    /// Serve a proxy for `bucket`'s S3 server on a free loopback port.
    pub fn start(bucket: &Bucket) -> Self {
        let signer = Arc::new(Signer {
            upstream: bucket.var("S3_ENDPOINT").to_string(),
            credential: AwsCredential {
                key_id: bucket.var("AWS_ACCESS_KEY_ID").to_string(),
                secret_key: bucket.var("AWS_SECRET_ACCESS_KEY").to_string(),
                token: None,
            },
            region: bucket.var("AWS_REGION").to_string(),
        });
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(120))
            .build()
            .expect("an HTTP client");
        let router = axum::Router::new().fallback(move |request: Request<Body>| {
            let (signer, client) = (signer.clone(), client.clone());
            async move {
                forward(&signer, &client, request)
                    .await
                    .unwrap_or_else(|error| {
                        eprintln!("resigning proxy: {error}");
                        let mut response = Response::new(Body::from(error));
                        *response.status_mut() = StatusCode::BAD_GATEWAY;
                        response
                    })
            }
        });
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime");
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .expect("a loopback listener");
        let port = listener.local_addr().unwrap().port();
        runtime.spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            endpoint: format!("http://127.0.0.1:{port}"),
            _runtime: runtime,
        }
    }
}

async fn forward(
    signer: &Signer,
    client: &reqwest::Client,
    request: Request<Body>,
) -> Result<Response<Body>, String> {
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .map_err(|error| format!("the request body: {error}"))?;
    let path = parts.uri.path_and_query().map_or("/", |path| path.as_str());
    let mut signed = Request::builder()
        .method(parts.method)
        .uri(format!("{}{path}", signer.upstream))
        .body(HttpRequestBody::from(body.clone()))
        .map_err(|error| format!("the request: {error}"))?;
    for (name, value) in &parts.headers {
        if !DROPPED.contains(&name.as_str()) {
            signed.headers_mut().append(name, value.clone());
        }
    }
    AwsAuthorizer::new(&signer.credential, "s3", &signer.region).authorize(&mut signed, None);
    let upstream = client
        .request(signed.method().clone(), signed.uri().to_string())
        .headers(signed.headers().clone())
        .body(body)
        .send()
        .await
        .map_err(|error| format!("the S3 server: {error}"))?;
    let mut response = Response::builder().status(upstream.status());
    for (name, value) in upstream.headers() {
        if name != "transfer-encoding" && name != "connection" {
            response = response.header(name, value);
        }
    }
    let body =
        (upstream.bytes().await).map_err(|error| format!("the S3 server's body: {error}"))?;
    (response.body(Body::from(body))).map_err(|error| format!("the S3 server's response: {error}"))
}
