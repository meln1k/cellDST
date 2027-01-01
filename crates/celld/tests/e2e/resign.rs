//! A proxy in front of the S3 server that signs every request again at the
//! real time, for nodes whose clock libfaketime shifts: VersityGW refuses a
//! request signed more than 15 minutes from its own clock, and, being Go,
//! reads the time without libc, where libfaketime cannot shift it.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use hmac::{Hmac, Mac};
use percent_encoding::{percent_decode_str, percent_encode, AsciiSet, NON_ALPHANUMERIC};
use sha2::{Digest, Sha256};

/// SigV4's `UriEncode`: everything but `A-Za-z0-9-._~` is escaped.
const UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Headers that describe the connection, not the request, so the proxy
/// neither signs nor forwards them.
const HOP_BY_HOP: [&str; 4] = ["host", "content-length", "transfer-encoding", "connection"];

use crate::servers::Bucket;

struct Signer {
    /// The S3 server's `host:port`.
    upstream: String,
    access_key: String,
    secret_key: String,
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
        let endpoint = bucket.var("S3_ENDPOINT");
        let signer = std::sync::Arc::new(Signer {
            upstream: (endpoint.strip_prefix("http://"))
                .unwrap_or_else(|| panic!("a plain HTTP S3 endpoint: {endpoint}"))
                .to_string(),
            access_key: bucket.var("AWS_ACCESS_KEY_ID").to_string(),
            secret_key: bucket.var("AWS_SECRET_ACCESS_KEY").to_string(),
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
    let streaming = parts
        .headers
        .get("x-amz-content-sha256")
        .is_some_and(|value| value.as_bytes().starts_with(b"STREAMING-"));
    if streaming {
        return Err("an aws-chunked body, which the proxy cannot sign again".to_string());
    }
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .map_err(|error| format!("the request body: {error}"))?;
    let path = canonical_path(parts.uri.path());
    let query = canonical_query(parts.uri.query().unwrap_or(""));
    let mut headers = parts.headers;
    for name in HOP_BY_HOP
        .iter()
        .chain(&["authorization", "x-amz-date", "x-amz-content-sha256"])
    {
        headers.remove(*name);
    }
    sign(
        signer,
        parts.method.as_str(),
        &path,
        &query,
        &body,
        &mut headers,
    )?;
    let query = if query.is_empty() {
        query
    } else {
        format!("?{query}")
    };
    let upstream = client
        .request(
            parts.method,
            format!("http://{}{path}{query}", signer.upstream),
        )
        .headers(headers)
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
    Ok(response.body(Body::from(body)).unwrap())
}

/// Each path segment decoded and escaped once, as S3's SigV4 wants it.
fn canonical_path(path: &str) -> String {
    path.split('/').map(escape).collect::<Vec<_>>().join("/")
}

/// The query's pairs decoded, escaped once and sorted.
fn canonical_query(query: &str) -> String {
    let mut pairs: Vec<(String, String)> = query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (escape(key), escape(value))
        })
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn escape(part: &str) -> String {
    let decoded: Vec<u8> = percent_decode_str(part).collect();
    percent_encode(&decoded, UNRESERVED).to_string()
}

/// Sign the request now over `host` and every header it carries, adding
/// `x-amz-date`, `x-amz-content-sha256` and `authorization`.
fn sign(
    signer: &Signer,
    method: &str,
    path: &str,
    query: &str,
    body: &[u8],
    headers: &mut HeaderMap,
) -> Result<(), String> {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let stamp = chrono::DateTime::from_timestamp(seconds as i64, 0)
        .unwrap()
        .format("%Y%m%dT%H%M%SZ")
        .to_string();
    let date = &stamp[..8];
    let payload = to_hex(&Sha256::digest(body));
    headers.insert("x-amz-date", HeaderValue::from_str(&stamp).unwrap());
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&payload).unwrap(),
    );

    let mut signed: Vec<(String, String)> = vec![("host".to_string(), signer.upstream.clone())];
    for name in headers.keys() {
        let values = (headers.get_all(name).iter())
            .map(|value| value.to_str().map(str::trim))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| format!("a header {name} the proxy cannot sign: not ASCII"))?;
        signed.push((name.as_str().to_string(), values.join(",")));
    }
    signed.sort();
    let canonical_headers: String = signed
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
    let signed_names = (signed.iter().map(|(name, _)| name.as_str()))
        .collect::<Vec<_>>()
        .join(";");
    let canonical =
        format!("{method}\n{path}\n{query}\n{canonical_headers}\n{signed_names}\n{payload}");
    let scope = format!("{date}/{}/s3/aws4_request", signer.region);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
        to_hex(&Sha256::digest(canonical.as_bytes()))
    );
    let mut key = hmac(
        format!("AWS4{}", signer.secret_key).as_bytes(),
        date.as_bytes(),
    );
    for part in [signer.region.as_str(), "s3", "aws4_request"] {
        key = hmac(&key, part.as_bytes());
    }
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_names}, Signature={}",
        signer.access_key,
        to_hex(&hmac(&key, to_sign.as_bytes()))
    );
    headers.insert(
        "authorization",
        HeaderValue::from_str(&authorization).unwrap(),
    );
    Ok(())
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}
