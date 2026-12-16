// `request.signal` aborts when the client disconnects, also after the
// handler has returned a body that JavaScript still writes. Each request
// records what happened under its `?tag=` in the `Log` Durable Object, which
// `/events` reads back.
import { DurableObject } from "cloudflare:workers";

export class Log extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS ev (tag TEXT, text TEXT)");
  }
  add(tag, text) {
    this.ctx.storage.sql.exec("INSERT INTO ev VALUES (?, ?)", tag, text);
  }
  list(tag) {
    return this.ctx.storage.sql
      .exec("SELECT text FROM ev WHERE tag = ? ORDER BY rowid", tag)
      .toArray()
      .map((row) => row.text);
  }
  // A Durable Object that streams its own body.
  fetch(request) {
    const tag = new URL(request.url).searchParams.get("tag");
    return stream(request, 50, (text) => this.add(tag, text), (work) => work);
  }
}

const log = (env) => env.LOG.get(env.LOG.idFromName("log"));

// A body of `chunks` lines, one every 100 ms, written after the handler
// returns. The writer stops once `request.signal` aborts, as Cloudflare's
// documentation tells a Worker to.
function stream(request, chunks, note, keep) {
  request.signal.addEventListener("abort", () => note("aborted"), { once: true });
  const { readable, writable } = new TransformStream();
  const writer = writable.getWriter();
  keep((async () => {
    for (let i = 0; i < chunks && !request.signal.aborted; i++) {
      try {
        await writer.write(new TextEncoder().encode(`line ${i}\n`));
      } catch {
        return;
      }
      await scheduler.wait(100);
    }
    if (!request.signal.aborted) {
      await writer.close();
      note("ended");
    }
  })());
  return new Response(readable, { headers: { "content-type": "text/plain" } });
}

export default {
  // Not async, as in Cloudflare's example: `/sync` returns its Response
  // itself, not a promise.
  fetch(request, env, ctx) {
    const url = new URL(request.url);
    const tag = url.searchParams.get("tag");
    const note = (text) => ctx.waitUntil(log(env).add(tag, text));
    switch (url.pathname) {
      case "/sync":
        return stream(request, 50, note, () => {});
      case "/stream":
        // An async handler whose body work runs under waitUntil.
        return (async () => {
          await scheduler.wait(1);
          return stream(request, 50, note, (work) => ctx.waitUntil(work));
        })();
      case "/complete":
        return stream(request, 3, note, (work) => ctx.waitUntil(work));
      case "/do":
        return log(env).fetch(request);
      case "/events":
        return log(env).list(tag).then((events) => Response.json(events));
    }
    return new Response("not found", { status: 404 });
  },
};
