import { DurableObject } from "cloudflare:workers";

// A chat room on the hibernation API: tags, attachments, broadcast, an
// automatic ping reply, binary frames and a close handler.
export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/closed") {
      return Response.json((await this.ctx.storage.get("closed")) ?? []);
    }
    const user = url.searchParams.get("user");
    const pair = new WebSocketPair();
    this.ctx.acceptWebSocket(pair[0], [user, `team:${url.searchParams.get("team")}`]);
    pair[0].serializeAttachment({ user, joined: Date.now() });
    return new Response(null, { status: 101, webSocket: pair[1] });
  }

  async webSocketMessage(ws, message) {
    const { user } = ws.deserializeAttachment();
    if (message instanceof ArrayBuffer) {
      // Binary frames echo reversed.
      ws.send(new Uint8Array(message).reverse());
      return;
    }
    const [command, rest] = message.split(" ", 2);
    switch (command) {
      case "who":
        ws.send(JSON.stringify(
          this.ctx.getWebSockets().map((socket) => socket.deserializeAttachment().user).sort(),
        ));
        return;
      case "tags":
        ws.send(JSON.stringify(this.ctx.getTags(ws)));
        return;
      case "team": {
        // Only sockets tagged with the team hear it.
        for (const socket of this.ctx.getWebSockets(`team:${rest}`)) {
          socket.send(`${user} to team ${rest}`);
        }
        return;
      }
      case "all":
        for (const socket of this.ctx.getWebSockets()) socket.send(`${user}: ${rest}`);
        return;
      case "auto":
        ws.send(String(this.ctx.getWebSocketAutoResponseTimestamp(ws) !== null));
        return;
      case "bye":
        ws.close(4001, "bye " + user);
        return;
    }
  }

  async webSocketClose(ws, code, reason) {
    const closed = (await this.ctx.storage.get("closed")) ?? [];
    closed.push({ user: ws.deserializeAttachment().user, code, reason });
    await this.ctx.storage.put("closed", closed);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/stateless") {
      // A Worker's own socket, outside any Durable Object.
      const pair = new WebSocketPair();
      pair[1].accept();
      pair[1].addEventListener("message", (event) => pair[1].send(`worker got ${event.data}`));
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    return env.ROOM.getByName(url.searchParams.get("room") ?? "lobby").fetch(request);
  },
};
