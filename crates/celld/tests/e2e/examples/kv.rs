//! `examples/kv`: a KV namespace stores, overwrites and deletes values,
//! every node reads the latest write, a value above 1 MiB (which celld
//! stores in the bucket) reads back whole, and everything survives a crash.

use crate::App;
use reqwest::Method;

e2e!("../../examples/kv");

fn put(app: &App, node: usize, key: &str, value: impl Into<reqwest::Body>) {
    let reply = app.send(app.request(Method::PUT, node, key).body(value));
    assert_eq!(reply.status, 204, "PUT {key}: {reply:?}");
}

/// The value of `key` through `node`, or `None` when it is missing.
fn get(app: &App, node: usize, key: &str) -> Option<Vec<u8>> {
    let reply = app.get(node, key);
    match reply.status {
        200 => Some(reply.body),
        404 => {
            assert_eq!(reply.text(), "Not found.");
            None
        }
        _ => panic!("GET {key}: {reply:?}"),
    }
}

fn scenario(app: &mut App) {
    let reply = app.get(0, "/");
    assert_eq!((reply.status, reply.text()), (400, "Use /KEY.".to_string()));
    assert_eq!(get(app, 0, "/greeting"), None);

    // A read sees the latest write, made through another node on a fleet.
    put(app, 0, "/greeting", "hello");
    assert_eq!(get(app, 1, "/greeting").as_deref(), Some(&b"hello"[..]));
    let unicode = "žluťoučký kůň 🐎";
    put(app, 1, "/greeting", unicode);
    assert_eq!(get(app, 0, "/greeting"), Some(unicode.as_bytes().to_vec()));

    // The key is the raw path, and a prefix of a key is not a key.
    put(app, 0, "/dir/a%20b", "nested");
    assert_eq!(get(app, 1, "/dir/a%20b").as_deref(), Some(&b"nested"[..]));
    assert_eq!(get(app, 1, "/dir"), None);

    // An empty value is stored, unlike a missing one.
    put(app, 1, "/empty", "");
    assert_eq!(get(app, 0, "/empty"), Some(Vec::new()));

    // Above 1 MiB celld stores the value in the bucket; the test sees only
    // that it reads back whole.
    let big = crate::text_of_len(2 << 20);
    put(app, 0, "/big", big.clone());
    assert!(get(app, 1, "/big") == Some(big.clone()), "/big reads back");

    let reply = app.send(app.request(Method::DELETE, 1, "/greeting"));
    assert_eq!(reply.status, 204, "{reply:?}");
    assert_eq!(get(app, 0, "/greeting"), None);
    assert_eq!(get(app, 1, "/greeting"), None);
    // Deleting a missing key succeeds.
    let reply = app.send(app.request(Method::DELETE, 0, "/never"));
    assert_eq!(reply.status, 204, "{reply:?}");

    app.crash();
    assert!(get(app, 0, "/big") == Some(big), "/big survives the crash");
    assert_eq!(get(app, 1, "/dir/a%20b").as_deref(), Some(&b"nested"[..]));
    assert_eq!(get(app, 0, "/empty"), Some(Vec::new()));
    assert_eq!(get(app, 1, "/greeting"), None);
}
