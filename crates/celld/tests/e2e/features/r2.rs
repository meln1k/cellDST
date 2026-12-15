//! R2 beyond `examples/r2`: `head`, custom metadata, SHA-256 checksums,
//! ranges, conditional reads by ETag and by upload time, conditional
//! writes, listing with a delimiter, cursors, `startAfter` and extras, bulk
//! deletes, and multipart uploads, resumed by id.

use crate::App;
use md5::Md5;
use reqwest::Method;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

e2e!("tests/fixtures/features/r2");

const BODY: &str = "0123456789abcdefghij";

fn put(app: &App, node: usize, query: &str, body: &str) -> Value {
    let reply = app.send(
        app.request(Method::PUT, node, &format!("/put?{query}"))
            .body(body.to_string()),
    );
    assert_eq!(reply.status, 200, "put {query}: {reply:?}");
    reply.json()
}

/// The body of a ranged or conditional read, with the object it describes.
fn read(app: &App, request: reqwest::RequestBuilder) -> (String, Value) {
    let reply = app.send(request);
    assert_eq!(reply.status, 200, "{reply:?}");
    let object = serde_json::from_str(reply.header("x-object").unwrap()).unwrap();
    (reply.text(), object)
}

fn list_keys(app: &App, node: usize, query: &str) -> Value {
    let page = app.json(node, &format!("/list?{query}"));
    json!({
        "keys": page["keys"],
        "prefixes": page["delimitedPrefixes"],
        "truncated": page["truncated"],
    })
}

fn scenario(app: &mut App) {
    // A write returns the object record; `head` returns the same record and
    // no body.
    // R2 checks the SHA-256 it is given and keeps it beside the MD5 of
    // every single-part object.
    let sha256 = format!("{:x}", Sha256::digest(BODY));
    let stored = put(
        app,
        0,
        &format!(
            "key=docs/a.txt&type=text/plain&custom=%7B%22owner%22%3A%22ada%22%7D&sha256={sha256}"
        ),
        BODY,
    );
    assert_eq!(
        stored["checksums"],
        json!({ "md5": format!("{:x}", Md5::digest(BODY)), "sha256": sha256 })
    );
    assert_eq!(stored["size"], BODY.len());
    assert_eq!(
        stored["httpMetadata"],
        json!({ "contentType": "text/plain" })
    );
    assert_eq!(stored["customMetadata"], json!({ "owner": "ada" }));
    let etag = stored["etag"].as_str().expect("an etag").to_string();
    assert_eq!(stored["httpEtag"], format!("\"{etag}\""));
    let head = app.json(1, "/head?key=docs/a.txt");
    assert_eq!(head["hasBody"], false);
    for field in [
        "size",
        "etag",
        "httpMetadata",
        "customMetadata",
        "checksums",
    ] {
        assert_eq!(head[field], stored[field], "{field}");
    }
    // The upload times differ by less than a second
    // (`known_bug_put_reports_an_upload_time_the_object_does_not_have`).
    let skew = stored["uploaded"].as_i64().unwrap() - head["uploaded"].as_i64().unwrap();
    assert!(skew.abs() < 1000, "put {stored} head {head}");
    assert_eq!(app.json(0, "/head?key=docs/missing"), Value::Null);

    // Ranges as an R2Range and as a Range header.
    for (node, query, expected) in [
        (1, "offset=5&length=4", "5678"),
        (0, "offset=16", "ghij"),
        (1, "length=3", "012"),
        (0, "suffix=2", "ij"),
    ] {
        let (body, _) = read(
            app,
            app.request(Method::GET, node, &format!("/get?key=docs/a.txt&{query}")),
        );
        assert_eq!(body, expected, "{query}");
    }
    let (body, object) = read(
        app,
        app.request(Method::GET, 1, "/get?key=docs/a.txt")
            .header("range", "bytes=10-12"),
    );
    assert_eq!(body, "abc");
    assert_eq!(object["range"], json!({ "offset": 10, "length": 3 }));

    // A conditional read that fails answers the object without a body.
    let reply = app.get(0, &format!("/get?key=docs/a.txt&ifNoneMatch={etag}"));
    assert_eq!(reply.status, 412, "{reply:?}");
    assert_eq!(reply.json()["hasBody"], false);
    let (body, _) = read(
        app,
        app.request(Method::GET, 1, "/get?key=docs/a.txt&ifNoneMatch=other"),
    );
    assert_eq!(body, BODY);
    // So does one by upload time, on either side of the upload.
    let uploaded = stored["uploaded"].as_u64().expect("an upload time");
    let reply = app.get(
        1,
        &format!("/get?key=docs/a.txt&uploadedBefore={}", uploaded - 60_000),
    );
    assert_eq!(reply.status, 412, "{reply:?}");
    let (body, _) = read(
        app,
        app.request(
            Method::GET,
            0,
            &format!("/get?key=docs/a.txt&uploadedAfter={}", uploaded - 60_000),
        ),
    );
    assert_eq!(body, BODY);

    // A conditional write that fails stores nothing and answers null.
    assert_eq!(
        put(app, 1, "key=docs/a.txt&ifMatch=stale", "lost"),
        Value::Null
    );
    assert_eq!(
        put(
            app,
            0,
            &format!("key=docs/a.txt&ifNoneMatch={etag}"),
            "lost"
        ),
        Value::Null
    );
    let updated = put(app, 1, &format!("key=docs/a.txt&ifMatch={etag}"), "v2");
    assert_eq!(updated["size"], 2);
    // The overwrite carried no metadata, so the old metadata is gone.
    assert_eq!(updated["customMetadata"], json!({}));
    let (body, _) = read(app, app.request(Method::GET, 0, "/get?key=docs/a.txt"));
    assert_eq!(body, "v2");

    // Listing: a delimiter folds a level into prefixes; a cursor pages.
    for key in ["docs/b.txt", "docs/img/1.png", "docs/img/2.png", "notes.md"] {
        put(app, 0, &format!("key={key}"), key);
    }
    assert_eq!(
        list_keys(app, 1, "prefix=docs/&delimiter=/"),
        json!({
            "keys": ["docs/a.txt", "docs/b.txt"],
            "prefixes": ["docs/img/"],
            "truncated": false,
        })
    );
    assert_eq!(
        list_keys(app, 0, "delimiter=/"),
        json!({ "keys": ["notes.md"], "prefixes": ["docs/"], "truncated": false })
    );
    let first = app.json(1, "/list?prefix=docs/&limit=2");
    assert_eq!(first["keys"], json!(["docs/a.txt", "docs/b.txt"]));
    assert_eq!(first["truncated"], true);
    let cursor = first["cursor"].as_str().expect("a cursor");
    assert_eq!(
        list_keys(app, 0, &format!("prefix=docs/&limit=2&cursor={cursor}")),
        json!({
            "keys": ["docs/img/1.png", "docs/img/2.png"],
            "prefixes": [],
            "truncated": false,
        })
    );
    assert_eq!(
        list_keys(app, 1, "prefix=docs/&startAfter=docs/img/1.png")["keys"],
        json!(["docs/img/2.png"])
    );
    // A listing carries metadata only when asked to.
    put(
        app,
        0,
        "key=meta.txt&type=text/csv&custom=%7B%22k%22%3A%22v%22%7D",
        "x",
    );
    let bare = app.json(1, "/list?prefix=meta");
    assert_eq!(bare["objects"][0]["customMetadata"], json!({}));
    let full = app.json(0, "/list?prefix=meta&include=httpMetadata,customMetadata");
    assert_eq!(full["objects"][0]["customMetadata"], json!({ "k": "v" }));
    assert_eq!(
        full["objects"][0]["httpMetadata"],
        json!({ "contentType": "text/csv" })
    );

    // A bulk delete removes every key it names and nothing else.
    let reply = app.get(1, "/delete?keys=docs/img/1.png,docs/img/2.png,never");
    assert_eq!(reply.status, 204, "{reply:?}");
    assert_eq!(
        list_keys(app, 0, "prefix=docs/")["keys"],
        json!(["docs/a.txt", "docs/b.txt"])
    );

    // A multipart upload, resumed by id, assembles its parts in part
    // order, with the upload's metadata.
    let assembled = app.json(0, "/multipart?key=big.bin");
    assert_eq!(assembled["size"], (5 << 20) + 4);
    let head = app.json(1, "/head?key=big.bin");
    assert_eq!(head["size"], (5 << 20) + 4);
    assert_eq!(
        head["httpMetadata"],
        json!({ "contentType": "application/x-parts" })
    );
    assert_eq!(head["customMetadata"], json!({ "parts": "2" }));
    let (body, _) = read(
        app,
        app.request(Method::GET, 1, "/get?key=big.bin&suffix=6"),
    );
    assert_eq!(body, "aatail");
    let (body, _) = read(
        app,
        app.request(Method::GET, 0, "/get?key=big.bin&length=4"),
    );
    assert_eq!(body, "aaaa");
    // An aborted upload leaves no object.
    assert_eq!(app.json(1, "/multipart-abort?key=aborted.bin"), Value::Null);

    app.crash_stateless();
    let (body, _) = read(app, app.request(Method::GET, 0, "/get?key=docs/b.txt"));
    assert_eq!(body, "docs/b.txt");
    assert_eq!(app.json(1, "/head?key=big.bin")["size"], (5 << 20) + 4);
}

#[test]
fn known_bug_dev_conditional_read_ignores_a_quoted_etag() {
    // On `celld dev` a conditional R2 read goes to local_store.rs, whose
    // object_store `check_preconditions` compares If-None-Match with the
    // bare stored ETag, so the quoted HTTP spelling never matches and the
    // read answers the body. Production nodes, and celld's own write path
    // (`etag_eq` in bucket.rs), ignore the quotes. This test asserts the
    // bug; when it fails, the bug is fixed: expect 412 here, and send the
    // quoted ETag on dev too in `scenario`.
    let app = App::dev("tests/fixtures/features/r2");
    let etag = put(&app, 0, "key=k", "v")["etag"]
        .as_str()
        .unwrap()
        .to_string();
    let reply = app.send(
        app.request(Method::GET, 0, "/get?key=k")
            .header("if-none-match", format!("\"{etag}\"")),
    );
    assert_eq!(reply.status, 200, "the bug changed or is fixed: {reply:?}");
}

#[test]
#[ignore = "requires VERSITYGW; starts a local S3 server and two production celld nodes"]
fn known_bug_put_reports_an_upload_time_the_object_does_not_have() {
    // `put()` answers with `uploaded` set to the node's clock when the write
    // ends (`wall_ms()` in bucket.rs and r2_store.rs), while `head`, `get`
    // and `list` read the object's Last-Modified, which S3 keeps in whole
    // seconds. So the record a put returns is up to a second later than the
    // object's, and an `onlyIf` by upload time built from it misjudges the
    // object. This test asserts the bug; when it fails, the bug is fixed:
    // compare `uploaded` exactly in `scenario`.
    let app = App::production("tests/fixtures/features/r2", crate::Durability::Bucket);
    // A put that ends on a whole second hides the bug, so try three.
    let differs = (0..3).any(|n| {
        let stored = put(&app, 0, &format!("key=time/{n}"), "t");
        let head = app.json(1, &format!("/head?key=time/{n}"));
        let whole = head["uploaded"].as_u64().is_some_and(|ms| ms % 1000 == 0);
        whole && stored["uploaded"] != head["uploaded"]
    });
    assert!(differs, "the bug changed or is fixed");
}
