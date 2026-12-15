// Each route exercises one D1 feature and answers its results as JSON.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const db = url.searchParams.get("db") === "other" ? env.OTHER : env.DB;
    switch (url.pathname) {
      case "/schema": {
        const result = await db.exec(`
          CREATE TABLE IF NOT EXISTS items (
            id INTEGER PRIMARY KEY, name TEXT, qty INTEGER, data BLOB, flag INTEGER
          );
          CREATE INDEX IF NOT EXISTS items_name ON items (name);
        `);
        return Response.json({ count: result.count });
      }
      case "/batch": {
        // One transaction: three inserts and an update that reads them.
        const insert = db.prepare(
          "INSERT INTO items (name, qty, data, flag) VALUES (?1, ?2, ?3, ?4)",
        );
        const results = await db.batch([
          insert.bind("apple", 3, new Uint8Array([0, 1, 255]), true),
          insert.bind("pear", 0, null, false),
          insert.bind("plum", 7, [104, 105], 0),
          db.prepare("UPDATE items SET qty = qty + 1 WHERE qty > ?").bind(0),
        ]);
        return Response.json(results.map((result) => ({
          success: result.success,
          changes: result.meta.changes,
          last_row_id: result.meta.last_row_id,
        })));
      }
      case "/all": {
        const { results, meta } = await db
          .prepare("SELECT id, name, qty, data, flag FROM items ORDER BY id")
          .all();
        return Response.json({
          results,
          served_by_primary: meta.served_by_primary,
          rows_read: meta.rows_read,
        });
      }
      case "/raw":
        return Response.json({
          plain: await db.prepare("SELECT name, qty FROM items ORDER BY id").raw(),
          named: await db
            .prepare("SELECT name, qty FROM items ORDER BY id")
            .raw({ columnNames: true }),
        });
      case "/first": {
        const by = db.prepare("SELECT name, qty FROM items WHERE name = ?");
        return Response.json({
          row: await by.bind("plum").first(),
          column: await by.bind("apple").first("qty"),
          none: await by.bind("kiwi").first(),
          numbered: await db
            .prepare("SELECT ?2 AS b, ?1 AS a")
            .bind("one", "two")
            .first(),
        });
      }
      case "/tags": {
        // The table `migrations/0001_tags.sql` creates.
        const { results } = await db.prepare("SELECT name FROM tags ORDER BY name").all();
        return Response.json(results.map((row) => row.name));
      }
      case "/session": {
        const session = db.withSession("first-primary");
        const n = await session.prepare("SELECT count(*) AS n FROM items").first("n");
        return Response.json({ n, bookmark: session.getBookmark() });
      }
      case "/fts": {
        // Every call inserts the two notes again.
        await db.exec(
          "CREATE VIRTUAL TABLE IF NOT EXISTS notes USING fts5(body);" +
            "INSERT INTO notes (body) VALUES ('the quick brown fox');" +
            "INSERT INTO notes (body) VALUES ('a lazy dog');",
        );
        const { results } = await db
          .prepare("SELECT body FROM notes WHERE notes MATCH ?")
          .bind("quick")
          .all();
        return Response.json(results);
      }
    }
    return new Response("unknown route", { status: 404 });
  },
};
