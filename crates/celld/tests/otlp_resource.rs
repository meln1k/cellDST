// The tests start the built binary and a collector of their own on a socket.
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
//!
//! The ignored test deploys through S3 and starts two production nodes.
//! Supply a VersityGW v1.11.0 binary (https://github.com/versity/versitygw/releases),
//! and run it on another build with `CELLD_OTLP_TEST_BINARY`:
//!
//! ```sh
//! VERSITYGW=/path/to/versitygw cargo test -p celld --test otlp_resource -- --ignored
//! ```

mod servers;
use celld::otlp::resource_attributes;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const WORKER: &str = r#"
export class Counter {
  constructor(state) { this.state = state; }
  async fetch() {
    const count = ((await this.state.storage.get("count")) ?? 0) + 1;
    await this.state.storage.put("count", count);
    console.log("count", count);
    return new Response(String(count));
  }
}
export default {
  fetch(request, env) {
    console.log("request");
    return env.COUNTER.get(env.COUNTER.idFromName("shared")).fetch(request);
  },
};
"#;

const WRANGLER: &str = r#"{
  "name": "otlp-resource",
  "main": "index.js",
  "compatibility_date": "2025-01-01",
  "durable_objects": { "bindings": [{ "name": "COUNTER", "class_name": "Counter" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Counter"] }]
}"#;

const ATTRIBUTES: &str = "service.name=ignored,service.version=abc123,\
    deployment.environment.name=play,team=a%2Cb%3Dc%20d,service.instance.id=pod-7";

fn env(collector: &str) -> [(&'static str, &str); 4] {
    [
        ("CELLD_OTEL", collector),
        ("CELLD_OTEL_FLUSH_MS", "200"),
        ("OTEL_SERVICE_NAME", "trace-probe"),
        ("OTEL_RESOURCE_ATTRIBUTES", ATTRIBUTES),
    ]
}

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

/// A collector on a free port: its URL, and each request's path and resource.
fn collector() -> (String, mpsc::Receiver<Export>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a collector port");
    let url = format!("http://{}", listener.local_addr().unwrap());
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
    (url, rx)
}

/// Check every export until `nodes` nodes exported both signals; the nodes
/// that did.
fn check(exports: &mpsc::Receiver<Export>, nodes: usize) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while seen.len() < 2 * nodes {
        let left = deadline.saturating_duration_since(Instant::now());
        let (path, mut attributes) = exports
            .recv_timeout(left)
            .unwrap_or_else(|_| panic!("exports so far: {seen:?}"));
        assert_eq!(
            attributes.remove("celld.version").as_deref(),
            Some(env!("CARGO_PKG_VERSION")),
            "{path}: {attributes:?}"
        );
        assert!(attributes.remove("celld.region").is_some(), "{path}");
        // celld's own node name, not the operator's `pod-7`.
        let node = attributes.remove("service.instance.id").unwrap();
        let expected: BTreeMap<String, String> = [
            ("service.name", "trace-probe"),
            ("service.version", "abc123"),
            ("deployment.environment.name", "play"),
            ("team", "a,b=c d"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
        assert_eq!(attributes, expected, "{path} from {node}");
        seen.insert((node, path));
    }
    seen.into_iter().map(|(node, _)| node).collect()
}

#[test]
fn the_attribute_list_parses_as_the_spec_says() {
    let pairs = |list: &[(&str, &str)]| -> Vec<(String, String)> {
        list.iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    };
    // A later key replaces an earlier one, and values are percent-decoded.
    assert_eq!(
        resource_attributes(Some(" a=1 , b=x%2Cy%3Dz , a=2 ,"), None).unwrap(),
        pairs(&[("service.name", "celld"), ("b", "x,y=z"), ("a", "2")])
    );
    // OTEL_SERVICE_NAME wins; without it, the list's service.name does.
    assert_eq!(
        resource_attributes(Some("service.name=listed"), Some("named".into())).unwrap(),
        pairs(&[("service.name", "named")])
    );
    assert_eq!(
        resource_attributes(Some("service.name=listed"), None).unwrap(),
        pairs(&[("service.name", "listed")])
    );
    // Unset, the resource names celld and no version.
    assert_eq!(
        resource_attributes(None, None).unwrap(),
        pairs(&[("service.name", "celld")])
    );
    for malformed in ["service.version", "=abc", "k=%ff", "%ff=v"] {
        assert!(
            resource_attributes(Some(malformed), None).is_err(),
            "{malformed:?}"
        );
    }
}

#[test]
fn the_resource_carries_the_operators_attributes() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("index.js"), WORKER).unwrap();
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).unwrap();
    let (url, exports) = collector();
    let (_server, port) = servers::dev(project.path(), &env(&url));
    assert_eq!(servers::get(port, "/").expect("celld listens").0, 200);
    assert_ne!(check(&exports, 1).pop_first().unwrap(), "pod-7");
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn two_production_nodes_export_the_operators_attributes_on_s3() {
    let binary = std::env::var_os("CELLD_OTLP_TEST_BINARY")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_celld").into());
    let bucket = servers::Bucket::deploy("otlp-resource", binary, WRANGLER, WORKER);
    let (url, exports) = collector();
    let (_a, a) = bucket.node_with("otlp-a", "bucket", &env(&url));
    let (_b, b) = bucket.node_with("otlp-b", "bucket", &env(&url));
    // One counter, owned by one node and reached through the other.
    for (count, port) in [a, b, a, b].into_iter().enumerate() {
        let (status, body) = servers::get(port, "/").expect("celld listens");
        assert_eq!((status, body), (200, (count + 1).to_string()));
    }
    assert_eq!(
        check(&exports, 2),
        BTreeSet::from(["otlp-a".to_string(), "otlp-b".to_string()])
    );
}
