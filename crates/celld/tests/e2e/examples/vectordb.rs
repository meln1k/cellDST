//! `examples/vectordb`: a `vec0` index in a Durable Object returns the
//! nearest color by L2 distance, rejects malformed vectors, and keeps its
//! rows through a crash.

use crate::App;
use reqwest::Method;

e2e!("../../examples/vectordb");

fn nearest(app: &App, node: usize, rgb: &str) -> (String, f64) {
    let reply = app.get(node, &format!("/{rgb}"));
    assert_eq!(reply.status, 200, "{rgb}: {reply:?}");
    let reply = reply.json();
    (
        reply["name"].as_str().expect("a name").to_string(),
        reply["distance"].as_f64().expect("a distance"),
    )
}

fn scenario(app: &mut App) {
    let reply = app.get(0, "/0,0,0");
    assert_eq!(
        (reply.status, reply.text()),
        (404, "The palette is empty.\n".to_string())
    );

    for (node, (name, rgb)) in [
        ("red", "[255, 0, 0]"),
        ("green", "[0, 255, 0]"),
        ("blue", "[0, 0, 255]"),
        // The Worker decodes the name.
        ("navy%20blue", "[0, 0, 128]"),
    ]
    .into_iter()
    .enumerate()
    {
        let reply = app.send(
            app.request(Method::PUT, node, &format!("/{name}"))
                .body(rgb),
        );
        assert_eq!(reply.status, 201, "{name}: {reply:?}");
    }

    // The vectors are scaled to 0..1: (250, 10, 10) is 15/255 from red,
    // and (0, 0, 100) is 28/255 from navy and 155/255 from blue.
    let (name, distance) = nearest(app, 1, "250,10,10");
    assert_eq!(name, "red");
    assert!((distance - 15.0 / 255.0).abs() < 1e-4, "{distance}");
    let (name, distance) = nearest(app, 0, "0,0,100");
    assert_eq!(name, "navy blue");
    assert!((distance - 28.0 / 255.0).abs() < 1e-4, "{distance}");
    assert_eq!(nearest(app, 1, "0,0,255"), ("blue".to_string(), 0.0));

    for (method, path, body) in [
        (Method::PUT, "/short", "[1, 2]"),
        (Method::PUT, "/", "[1, 2, 3]"),
        (Method::PUT, "/big", "[1, 2, 256]"),
        (Method::GET, "/1,2,300", ""),
        (Method::GET, "/a,b,c", ""),
    ] {
        let reply = app.send(app.request(method, 0, path).body(body));
        assert_eq!(reply.status, 400, "{path} {body}: {reply:?}");
    }

    app.crash();
    assert_eq!(nearest(app, 0, "0,0,100").0, "navy blue");
    assert_eq!(nearest(app, 1, "10,240,10").0, "green");
}
