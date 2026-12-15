// The producer routes send; the consumer logs one JSON line per delivery,
// prefixed with "delivery ", which the test reads from the node's output.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    switch (url.pathname) {
      case "/types": {
        const tag = url.searchParams.get("tag");
        // JSON is the default since `queues_json_messages`; v8 keeps a Date.
        await env.TYPES.send(
          { tag, kind: "v8", when: new Date(0) },
          { contentType: "v8" },
        );
        await env.TYPES.send({ tag, kind: "json" }, { contentType: "json" });
        await env.TYPES.send(`${tag} text`, { contentType: "text" });
        await env.TYPES.send(new Uint8Array([1, 2, 3]), { contentType: "bytes" });
        return new Response(null, { status: 204 });
      }
      case "/delayed":
        await env.TYPES.send(
          { tag: url.searchParams.get("tag"), kind: "delayed", sent: Date.now() },
          { delaySeconds: 3 },
        );
        return new Response(null, { status: 204 });
      case "/batch": {
        const tag = url.searchParams.get("tag");
        await env.BATCH.sendBatch(
          [0, 1, 2].map((n) => ({ body: { tag, n } })),
        );
        return new Response(null, { status: 204 });
      }
      case "/each": {
        const tag = url.searchParams.get("tag");
        await env.EACH.sendBatch(
          [0, 1, 2, 3].map((n) => ({ body: { tag, n, retry: n % 2 === 1 } })),
        );
        return new Response(null, { status: 204 });
      }
    }
    return new Response("unknown route", { status: 404 });
  },

  async queue(batch) {
    for (const message of batch.messages) {
      const body = message.body;
      console.log("delivery " + JSON.stringify({
        queue: batch.queue,
        id: message.id,
        attempts: message.attempts,
        timestamp: message.timestamp instanceof Date,
        at: Date.now(),
        body: body instanceof Uint8Array
          ? { bytes: [...body] }
          : body && body.when instanceof Date
          ? { ...body, when: body.when.getTime() }
          : body,
      }));
    }
    // The batch queue retries its whole first delivery, then acks it all.
    if (batch.queue === "features-batch") {
      if (batch.messages.every((message) => message.attempts === 1)) {
        batch.retryAll();
      } else {
        batch.ackAll();
      }
    }
    // The each queue settles message by message: a message marked `retry`
    // comes back once, two seconds later.
    if (batch.queue === "features-each") {
      for (const message of batch.messages) {
        if (message.body.retry && message.attempts === 1) {
          message.retry({ delaySeconds: 2 });
        } else {
          message.ack();
        }
      }
    }
  },
};
