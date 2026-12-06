export default {
  fetch(request, env) {
    return env.ROOM.get(env.ROOM.idFromName("room")).fetch(request);
  },
};

export class Room {
  constructor(state, env) {
    this.state = state;
    this.env = env;
  }
  async fetch(request) {
    await this.state.storage.put("marker", "durable");
    const order = new URL(request.url).pathname.slice(1);
    const [client, server] = Object.values(new WebSocketPair());
    const attachment = {
      order,
      date: new Date("2026-01-02T03:04:05.000Z"),
      map: new Map([["count", 7]]),
    };
    if (order === "before") {
      server.serializeAttachment(attachment);
      // Acceptance must persist the serialization-time snapshot, not encode
      // this now-mutated value again.
      attachment.order = "mutated";
      attachment.date.setUTCFullYear(2040);
      attachment.map.set("count", 99);
    }
    this.state.acceptWebSocket(server);
    if (order === "after") server.serializeAttachment(attachment);
    return new Response(null, { status: 101, webSocket: client });
  }
  async webSocketMessage(ws, message) {
    if (message === "ready") {
      ws.send("ready");
      return;
    }
    if (message === "version") {
      ws.send(this.env.VERSION);
      return;
    }
    if (message === "stored") {
      ws.send(await this.state.storage.get("marker"));
      return;
    }
    if (message === "update") {
      ws.serializeAttachment({
        order: "updated",
        date: new Date("2027-06-07T08:09:10.000Z"),
        map: new Map([["count", 23]]),
      });
    }
    const value = ws.deserializeAttachment();
    ws.send(String(JSON.stringify(value && {
      order: value.order,
      date: value.date instanceof Date ? value.date.toISOString() : "not a Date",
      count: value.map instanceof Map ? value.map.get("count") : "not a Map",
    })));
  }
}
