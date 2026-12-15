//! `examples/r2`: an R2 bucket keeps each object's bytes and content type,
//! streams a body above the 8 MiB multipart threshold, and on production
//! nodes holds objects that `celld r2` reads and writes in the bucket
//! directly.

use std::io::Write;
use std::process::Stdio;

use crate::App;
use md5::{Digest, Md5};
use reqwest::Method;

e2e!("../../examples/r2");

fn put(
    app: &App,
    node: usize,
    key: &str,
    request: impl FnOnce(reqwest::RequestBuilder) -> reqwest::RequestBuilder,
) {
    let reply = app.send(request(app.request(Method::PUT, node, key)));
    assert_eq!(reply.status, 204, "PUT {key}: {reply:?}");
}

fn get(app: &App, node: usize, key: &str) -> crate::Reply {
    let reply = app.get(node, key);
    assert_eq!(reply.status, 200, "GET {key}: {reply:?}");
    reply
}

fn scenario(app: &mut App) {
    assert_eq!(app.get(0, "/").status, 400);

    let report = b"quarterly numbers\n";
    put(app, 0, "/docs/report.txt", |request| {
        request
            .header("content-type", "text/plain; charset=utf-8")
            .body(&report[..])
    });
    let reply = get(app, 1, "/docs/report.txt");
    assert_eq!(reply.body, report);
    assert_eq!(
        reply.header("content-type"),
        Some("text/plain; charset=utf-8")
    );
    // A single-part object's ETag is the MD5 of its bytes, quoted; not yet
    // on `celld dev` (`known_bug_dev_etag_is_a_sequence_number`).
    if app.on_production() {
        assert_eq!(reply.header("etag"), Some(md5_etag(report).as_str()));
    }

    // Without a content type the Worker stores application/octet-stream,
    // and every byte value comes back.
    let bytes: Vec<u8> = (0..=255u8).cycle().take(1024).collect();
    put(app, 1, "/blob/all-bytes", |request| {
        request.body(bytes.clone())
    });
    let reply = get(app, 0, "/blob/all-bytes");
    assert_eq!(reply.body, bytes);
    assert_eq!(
        reply.header("content-type"),
        Some("application/octet-stream")
    );

    // A streamed body with no length that grows past 8 MiB becomes a
    // multipart upload.
    let large = crate::text_of_len(9 << 20);
    let chunks: Vec<Result<Vec<u8>, std::io::Error>> = large
        .chunks(1 << 20)
        .map(|chunk| Ok(chunk.to_vec()))
        .collect();
    put(app, 0, "/large/archive.bin", |request| {
        request.body(reqwest::Body::wrap_stream(futures_util::stream::iter(
            chunks,
        )))
    });
    let reply = get(app, 1, "/large/archive.bin");
    assert_eq!(reply.body.len(), large.len());
    assert!(
        reply.body == large,
        "the multipart object reads back intact"
    );

    // An overwrite replaces the bytes and the content type.
    put(app, 1, "/docs/report.txt", |request| {
        request
            .header("content-type", "text/markdown")
            .body("# Q4\n")
    });
    let reply = get(app, 0, "/docs/report.txt");
    assert_eq!(reply.text(), "# Q4\n");
    assert_eq!(reply.header("content-type"), Some("text/markdown"));

    let reply = app.send(app.request(Method::PATCH, 0, "/docs/report.txt"));
    assert_eq!(
        (reply.status, reply.text()),
        (405, "Method not allowed.".to_string())
    );

    if app.on_production() {
        check_cli(app, &bytes);
    }

    let reply = app.send(app.request(Method::DELETE, 1, "/docs/report.txt"));
    assert_eq!(reply.status, 204, "{reply:?}");
    for node in 0..app.nodes() {
        let reply = app.get(node, "/docs/report.txt");
        assert_eq!(
            (reply.status, reply.text()),
            (404, "Not found.".to_string())
        );
    }
    if app.on_production() {
        let output = app
            .cli()
            .args(["r2", "get", "example-files", "docs/report.txt"])
            .output()
            .unwrap();
        assert!(
            !output.status.success(),
            "the deleted object is gone from the bucket"
        );
    }
}

/// The Worker's objects are in the bucket, and an object `celld r2 put`
/// writes there reads through the Worker.
fn check_cli(app: &App, bytes: &[u8]) {
    let output = app
        .cli()
        .args(["r2", "get", "example-files", "blob/all-bytes"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, bytes);

    let mut put = app
        .cli()
        .args(["r2", "put", "example-files", "from-cli.md", "--pipe"])
        .args(["--content-type", "text/markdown; charset=utf-8"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    put.stdin
        .take()
        .unwrap()
        .write_all("# z CLI 🐎\n".as_bytes())
        .unwrap();
    assert!(put.wait().unwrap().success());
    for node in 0..app.nodes() {
        let reply = get(app, node, "/from-cli.md");
        assert_eq!(reply.text(), "# z CLI 🐎\n");
        assert_eq!(
            reply.header("content-type"),
            Some("text/markdown; charset=utf-8")
        );
    }
}

fn md5_etag(bytes: &[u8]) -> String {
    format!("\"{:x}\"", Md5::digest(bytes))
}

#[test]
fn known_bug_dev_etag_is_a_sequence_number() {
    // local_store.rs numbers every write, and r2_store.rs uses that number
    // as the object's ETag and version, so identical bytes written twice
    // get two versions, against docs/services/r2.md ("identical content
    // produces the same version"). This test asserts the bug; when it
    // fails, the bug is fixed: assert that the two ETags are equal, and
    // drop the `on_production()` guard on the MD5 check in `scenario`.
    let app = App::dev("../../examples/r2");
    let etags: Vec<String> = (0..2)
        .map(|_| {
            put(&app, 0, "/same", |request| request.body("same bytes"));
            get(&app, 0, "/same").header("etag").unwrap().to_string()
        })
        .collect();
    assert_ne!(etags[0], etags[1], "the bug changed or is fixed");
}
