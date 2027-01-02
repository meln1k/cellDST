// Upstream denoland/celld#301's shape: a member holds a WebSocket to a pool
// Durable Object, which relays each SSE request to it and closes the request's
// stream from its WebSocket message handler. The Worker pipes that stream to
// its client. tests/sse_burst.rs and tests/sse_burst_s3.py run it.
import { DurableObject } from "cloudflare:workers";
const enc = new TextEncoder();
export class Pool extends DurableObject {
  constructor(ctx, env) { super(ctx, env); this.open = new Map(); }
  async fetch(req) {
    const url = new URL(req.url);
    if (url.pathname === "/member") {
      const [client, server] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === "/warm") {
      await this.ctx.storage.put("warmed", Date.now());
      return new Response("warm");
    }
    const [member] = this.ctx.getWebSockets();
    if (!member) return new Response("no member", { status: 503 });
    const id = url.searchParams.get("id");
    const request = await req.json();
    const body = new ReadableStream({
      start: (controller) => { this.open.set(id, controller); },
      cancel: () => { this.open.delete(id); },
    });
    member.send(JSON.stringify({ id, request }));
    return new Response(body, { headers: { "content-type": "text/event-stream" } });
  }
  webSocketMessage(ws, message) {
    const { id, delta, done } = JSON.parse(message);
    const controller = this.open.get(id);
    if (!controller) return;
    if (done) {
      controller.enqueue(enc.encode("data: [DONE]\n\n"));
      controller.close();
      this.open.delete(id);
    } else {
      controller.enqueue(enc.encode(`data: ${delta}\n\n`));
    }
  }
}
export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const stub = env.POOL.get(env.POOL.idFromName(url.searchParams.get("pool")));
    if (url.pathname === "/member") return stub.fetch(req);
    const response = await stub.fetch(req);
    if (!response.ok) return response;
    const { readable, writable } = new TransformStream();
    response.body.pipeTo(writable);
    return new Response(readable, { headers: response.headers });
  }
};
