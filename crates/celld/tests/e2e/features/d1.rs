//! D1 beyond `examples/d1`: `exec` of a schema, `batch` in one
//! transaction, every bind type, `raw`, `first`, numbered parameters,
//! sessions, FTS5, two databases that never share a table, and, on
//! production nodes, `celld d1 execute` and `celld d1 migrations`.

use crate::App;
use serde_json::{json, Value};

e2e!("tests/fixtures/features/d1");

fn scenario(app: &mut App) {
    assert_eq!(app.json(0, "/schema"), json!({ "count": 2 }));

    let batch = app.json(1, "/batch");
    let summary: Vec<(bool, u64)> = batch
        .as_array()
        .unwrap()
        .iter()
        .map(|result| {
            (
                result["success"].as_bool().unwrap(),
                result["changes"].as_u64().unwrap(),
            )
        })
        .collect();
    // The update sees the inserts before it in the same batch.
    assert_eq!(summary, [(true, 1), (true, 1), (true, 1), (true, 2)]);
    let ids: Vec<&Value> = batch.as_array().unwrap()[..3]
        .iter()
        .map(|result| &result["last_row_id"])
        .collect();
    assert_eq!(ids, [&json!(1), &json!(2), &json!(3)]);

    // A boolean binds as 1 or 0, and a typed array or a byte array as a
    // BLOB, which reads back as an array of bytes.
    let all = app.json(0, "/all");
    assert_eq!(
        all["results"],
        json!([
            { "id": 1, "name": "apple", "qty": 4, "data": [0, 1, 255], "flag": 1 },
            { "id": 2, "name": "pear", "qty": 0, "data": null, "flag": 0 },
            { "id": 3, "name": "plum", "qty": 8, "data": [104, 105], "flag": 0 },
        ])
    );
    assert_eq!(all["served_by_primary"], true);

    assert_eq!(
        app.json(1, "/raw"),
        json!({
            "plain": [["apple", 4], ["pear", 0], ["plum", 8]],
            "named": [["name", "qty"], ["apple", 4], ["pear", 0], ["plum", 8]],
        })
    );
    assert_eq!(
        app.json(0, "/first"),
        json!({
            "row": { "name": "plum", "qty": 8 },
            "column": 4,
            "none": null,
            "numbered": { "b": "two", "a": "one" },
        })
    );
    // celld has one copy of a database, so its bookmark is a constant
    // where Cloudflare's names a point in the database's history.
    assert_eq!(
        app.json(1, "/session"),
        json!({ "n": 3, "bookmark": "celld:primary" })
    );
    assert_eq!(
        app.json(0, "/fts"),
        json!([{ "body": "the quick brown fox" }])
    );

    // The second database has its own tables.
    assert_eq!(app.json(1, "/schema?db=other"), json!({ "count": 2 }));
    assert_eq!(app.json(0, "/all?db=other")["results"], json!([]));

    if app.on_production() {
        // The CLI reads and writes the database the Worker uses.
        let project = app.project().to_str().unwrap().to_string();
        let rows = app.run_cli(&[
            "d1",
            "execute",
            "features-main",
            "--json",
            "--command",
            "UPDATE items SET qty = 9 WHERE name = 'pear'; SELECT name, qty FROM items ORDER BY id",
            &project,
        ]);
        let rows: Vec<Value> = rows
            .lines()
            .map(|row| serde_json::from_str(row).expect("a JSON row"))
            .collect();
        assert_eq!(
            rows,
            [
                json!({ "name": "apple", "qty": 4 }),
                json!({ "name": "pear", "qty": 9 }),
                json!({ "name": "plum", "qty": 8 }),
            ]
        );
        assert_eq!(app.json(0, "/raw")["plain"][1], json!(["pear", 9]));
        let pending = app.run_cli(&["d1", "migrations", "list", "features-main", &project]);
        assert!(pending.contains("0001_tags.sql"), "{pending}");
        app.run_cli(&["d1", "migrations", "apply", "features-main", &project]);
        assert_eq!(app.json(1, "/tags"), json!(["migrated"]));
        let pending = app.run_cli(&["d1", "migrations", "list", "features-main", &project]);
        assert!(!pending.contains("0001_tags.sql"), "{pending}");
    }

    app.crash();
    assert_eq!(app.json(0, "/raw")["plain"][2], json!(["plum", 8]));
    // This second call inserts the notes again.
    assert_eq!(
        app.json(1, "/fts"),
        json!([
            { "body": "the quick brown fox" },
            { "body": "the quick brown fox" },
        ])
    );
}
