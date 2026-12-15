import { DurableObject, RpcTarget } from "cloudflare:workers";

// A running total an RPC call hands out, which writes through to the
// object's storage.
class Ledger extends RpcTarget {
  constructor(storage) {
    super();
    this.storage = storage;
  }
  async add(n) {
    const total = ((await this.storage.get("ledger")) ?? 0) + n;
    await this.storage.put("ledger", total);
    return total;
  }
}

// Each route exercises one feature of the object the Worker picked, and
// answers its result as JSON.
export class Store extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // The constructor's gate holds every event until the table exists.
    ctx.blockConcurrencyWhile(async () => {
      this.ctx.storage.sql.exec(
        "CREATE TABLE IF NOT EXISTS rows (id INTEGER PRIMARY KEY, label TEXT)",
      );
      this.starts = ((await this.ctx.storage.get("starts")) ?? 0) + 1;
      await this.ctx.storage.put("starts", this.starts);
    });
  }

  ledger() {
    return new Ledger(this.ctx.storage);
  }

  async total() {
    return (await this.ctx.storage.get("ledger")) ?? 0;
  }

  async fetch(request) {
    const url = new URL(request.url);
    const q = (name) => url.searchParams.get(name);
    const storage = this.ctx.storage;
    const answer = (value) => Response.json(value ?? null);
    switch (url.pathname) {
      case "/identity":
        return answer({ id: this.ctx.id.toString(), name: this.ctx.id.name ?? null });
      case "/put-many":
        await storage.put(JSON.parse(await request.text()));
        return answer(true);
      case "/get-many":
        return answer(Object.fromEntries(await storage.get(q("keys").split(","))));
      case "/list": {
        const options = {};
        for (const name of ["prefix", "start", "startAfter", "end"]) {
          if (q(name) !== null) options[name] = q(name);
        }
        if (q("limit")) options.limit = Number(q("limit"));
        if (q("reverse")) options.reverse = true;
        return answer([...(await storage.list(options)).keys()]);
      }
      case "/delete-many":
        return answer(await storage.delete(q("keys").split(",")));
      case "/values":
        // Structured clone keeps types JSON would lose.
        await storage.put("value", {
          date: new Date(86_400_000),
          map: new Map([["a", 1]]),
          set: new Set([1, 2]),
          big: 2n ** 70n,
          bytes: new Uint8Array([1, 2, 3]),
        });
        const value = await storage.get("value");
        return answer({
          date: value.date instanceof Date && value.date.getTime(),
          map: value.map instanceof Map && value.map.get("a"),
          set: value.set instanceof Set && [...value.set],
          big: typeof value.big === "bigint" && value.big.toString(),
          bytes: value.bytes instanceof Uint8Array && [...value.bytes],
        });
      case "/transaction": {
        // A throw rolls the whole transaction back; a return commits.
        await storage.put("balance", 100);
        try {
          await storage.transaction(async (txn) => {
            await txn.put("balance", 0);
            throw new Error("abort");
          });
        } catch {}
        const kept = await storage.get("balance");
        await storage.transaction(async (txn) => {
          await txn.put("balance", (await txn.get("balance")) - 30);
        });
        try {
          storage.transactionSync(() => {
            storage.sql.exec("INSERT INTO rows (label) VALUES ('rolled back')");
            throw new Error("abort");
          });
        } catch {}
        return answer({
          kept,
          after: await storage.get("balance"),
          rolledBack: storage.sql
            .exec("SELECT count(*) AS n FROM rows WHERE label = 'rolled back'")
            .one().n,
        });
      }
      case "/sql": {
        const insert = storage.sql.exec(
          "INSERT INTO rows (label) VALUES (?), (?), (?)",
          "a", "b", "c",
        );
        insert.toArray();
        const cursor = storage.sql.exec("SELECT id, label FROM rows ORDER BY id");
        const raw = [...cursor.raw()];
        return answer({
          written: insert.rowsWritten,
          columns: cursor.columnNames,
          raw,
          read: cursor.rowsRead,
          one: storage.sql.exec("SELECT label FROM rows WHERE id = ?", 2).one(),
          size: storage.sql.databaseSize > 0,
        });
      }
      case "/kv": {
        // The synchronous KV API shares the object's storage.
        storage.kv.put("sync/a", 1);
        storage.kv.put("sync/b", 2);
        storage.kv.delete("sync/a");
        return answer({
          get: storage.kv.get("sync/b"),
          asyncGet: await storage.get("sync/b"),
          list: [...storage.kv.list({ prefix: "sync/" })],
        });
      }
      case "/alarm": {
        await storage.setAlarm(Date.now() + 3_600_000);
        const armed = await storage.getAlarm();
        await storage.deleteAlarm();
        return answer({ armed: armed !== null, after: await storage.getAlarm() });
      }
      case "/sync":
        await storage.put("synced", q("value"));
        await storage.sync();
        return answer(await storage.get("synced"));
      case "/delete-all":
        await storage.deleteAll();
        return answer([...(await storage.list()).keys()]);
      case "/starts":
        return answer(this.starts);
      case "/later":
        // The write lands after the response.
        this.ctx.waitUntil(
          new Promise((resolve) => setTimeout(resolve, 300)).then(() =>
            storage.put("later", "done")
          ),
        );
        return answer(await storage.get("later"));
      case "/abort":
        this.ctx.abort(new Error("reset by the test"));
        return answer("still running");
    }
    return new Response("unknown route", { status: 404 });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/unique") {
      const id = env.STORE.newUniqueId();
      return Response.json({ id: id.toString() });
    }
    const name = url.searchParams.get("name");
    const id = name !== null
      ? env.STORE.idFromName(name)
      : env.STORE.idFromString(url.searchParams.get("id"));
    const stub = env.STORE.get(id);
    switch (url.pathname) {
      case "/ledger": {
        // An RpcTarget from one call keeps working on later calls.
        const ledger = await stub.ledger();
        await ledger.add(2);
        const total = await ledger.add(5);
        return Response.json({ total, stored: await stub.total() });
      }
      case "/abort":
        try {
          const response = await stub.fetch(request);
          return Response.json({ answered: response.status });
        } catch (error) {
          return Response.json({ aborted: error.message });
        }
    }
    return stub.fetch(request);
  },
};
