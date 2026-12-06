// The test starts the built binary and a collector of its own on a socket.
#![allow(clippy::disallowed_methods)]

//! The OTLP resource carries the operator's `OTEL_RESOURCE_ATTRIBUTES`, with
//! `OTEL_SERVICE_NAME` winning for `service.name`, and reports celld's own
//! version as `celld.version`, so `service.version` is the application's.
//! celld used to ignore the variable and send its own version as
//! `service.version` (denoland/celld#314).
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test otlp_resource
//! ```

mod common;
use common::DevServer;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const WORKER: &str = r#"export default {
  fetch() {
    console.log("probe");
    return new Response("ok");
  },
};
"#;

/// One protobuf message's fields, with the bytes of each length-delimited
/// one; the resource has only those.
fn fields(mut data: &[u8]) -> Vec<(u64, Option<&[u8]>)> {
    fn varint(data: &mut &[u8]) -> u64 {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let byte = data[0];
            *data = &data[1..];
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                break;
            }
        }
        value
    }
    let mut out = Vec::new();
    while !data.is_empty() {
        let key = varint(&mut data);
        match key & 7 {
            0 => {
                varint(&mut data);
                out.push((key >> 3, None));
            }
            1 => {
                data = &data[8..];
                out.push((key >> 3, None));
            }
            2 => {
                let len = varint(&mut data) as usize;
                out.push((key >> 3, Some(&data[..len])));
                data = &data[len..];
            }
            wire => panic!("wire type {wire}"),
        }
    }
    out
}

fn field(data: &[u8], number: u64) -> &[u8] {
    fields(data)
        .into_iter()
        .find_map(|(n, value)| value.filter(|_| n == number))
        .unwrap_or_else(|| panic!("field {number} in {data:?}"))
}

/// Export{Traces,Logs}ServiceRequest.resource_*[0].resource.attributes.
fn resource(request: &[u8]) -> BTreeMap<String, String> {
    let resource = field(field(request, 1), 1);
    let mut attributes = BTreeMap::new();
    for (number, kv) in fields(resource) {
        assert_eq!(number, 1, "a Resource holds only attributes here");
        let kv = kv.expect("a KeyValue");
        let key = String::from_utf8(field(kv, 1).to_vec()).unwrap();
        let value = String::from_utf8(field(field(kv, 2), 1).to_vec()).unwrap();
        assert!(
            attributes.insert(key.clone(), value).is_none(),
            "{key} twice"
        );
    }
    attributes
}

/// An OTLP/HTTP request's path and resource attributes.
type Export = (String, BTreeMap<String, String>);

/// Accept OTLP/HTTP requests and send each one's path and resource.
fn collector() -> (u16, mpsc::Receiver<Export>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a collector port");
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let tx = tx.clone();
            std::thread::spawn(move || {
                let mut stream = BufReader::new(stream.expect("a connection"));
                loop {
                    let mut line = String::new();
                    if stream.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let path = line.split(' ').nth(1).unwrap_or_default().to_string();
                    let mut length = 0;
                    loop {
                        line.clear();
                        stream.read_line(&mut line).expect("a header line");
                        if line == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':') {
                            if name.eq_ignore_ascii_case("content-length") {
                                length = value.trim().parse().expect("a length");
                            }
                        }
                    }
                    let mut body = vec![0; length];
                    stream.read_exact(&mut body).expect("the body");
                    stream
                        .get_mut()
                        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                        .expect("the response");
                    if tx.send((path, resource(&body))).is_err() {
                        return;
                    }
                }
            });
        }
    });
    (port, rx)
}

#[test]
fn the_resource_carries_the_operators_attributes() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("worker.js"), WORKER).expect("the worker");
    std::fs::write(
        project.path().join("wrangler.jsonc"),
        r#"{ "name": "otlp-resource", "main": "worker.js", "compatibility_date": "2025-01-01" }"#,
    )
    .expect("the config");
    let (port, exports) = collector();
    let endpoint = format!("http://127.0.0.1:{port}");
    let server = DevServer::start(
        project.path(),
        128,
        &[
            ("CELLD_OTEL", &endpoint),
            ("CELLD_OTEL_FLUSH_MS", "200"),
            ("OTEL_SERVICE_NAME", "trace-probe"),
            (
                "OTEL_RESOURCE_ATTRIBUTES",
                "service.name=ignored,service.version=abc123,\
                 deployment.environment.name=play,team=a%2Cb%3Dc%20d",
            ),
        ],
    );
    let response = server
        .request("/", b"Connection: close\r\n")
        .expect("celld listens");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    let mut seen = BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while seen.len() < 2 {
        let left = deadline.saturating_duration_since(Instant::now());
        let (path, attributes) = exports
            .recv_timeout(left)
            .unwrap_or_else(|_| panic!("exports so far: {seen:?}"));
        seen.insert(path, attributes);
    }
    for (path, attributes) in &seen {
        let mut attributes = attributes.clone();
        assert_eq!(
            attributes.remove("celld.version").as_deref(),
            Some(env!("CARGO_PKG_VERSION")),
            "{path}"
        );
        assert!(attributes.remove("service.instance.id").is_some(), "{path}");
        assert!(attributes.remove("celld.region").is_some(), "{path}");
        let expected: BTreeMap<String, String> = [
            ("service.name", "trace-probe"),
            ("service.version", "abc123"),
            ("deployment.environment.name", "play"),
            ("team", "a,b=c d"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
        assert_eq!(attributes, expected, "{path}");
    }
    assert_eq!(
        seen.keys().collect::<Vec<_>>(),
        ["/v1/logs", "/v1/traces"],
        "both signals export"
    );
}
