// Each route makes one KV call, so a test drives the API call by call,
// through any node. `ns=other` selects the second namespace.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const q = (name) => url.searchParams.get(name);
    const kv = q("ns") === "other" ? env.OTHER : env.KV;
    const key = q("key");
    switch (url.pathname) {
      case "/put": {
        const options = {};
        if (q("metadata")) options.metadata = JSON.parse(q("metadata"));
        if (q("ttl")) options.expirationTtl = Number(q("ttl"));
        if (q("expiration")) options.expiration = Number(q("expiration"));
        const value = q("as") === "bytes"
          ? new Uint8Array(await request.arrayBuffer())
          : q("as") === "stream"
          ? request.body
          : await request.text();
        await kv.put(key, value, options);
        return new Response(null, { status: 204 });
      }
      case "/get": {
        const type = q("type") ?? "text";
        const value = await kv.get(key, { type });
        if (value === null) return new Response("null", { status: 404 });
        if (type === "json") return Response.json({ value });
        if (type === "arrayBuffer") {
          return new Response(value, {
            headers: { "x-type": value.constructor.name },
          });
        }
        if (type === "stream") {
          return new Response(value, {
            headers: { "x-type": value.constructor.name },
          });
        }
        return new Response(value);
      }
      case "/meta": {
        const { value, metadata } = await kv.getWithMetadata(key, "json");
        return Response.json({ value, metadata });
      }
      case "/bulk": {
        const found = await kv.get(q("keys").split(","), q("type") ?? "text");
        return Response.json({
          map: found instanceof Map,
          entries: Object.fromEntries(found),
        });
      }
      case "/bulk-meta": {
        const found = await kv.getWithMetadata(q("keys").split(","), "text");
        return Response.json(Object.fromEntries(found));
      }
      case "/list": {
        const options = {};
        for (const name of ["prefix", "cursor"]) {
          if (q(name)) options[name] = q(name);
        }
        if (q("limit")) options.limit = Number(q("limit"));
        return Response.json(await kv.list(options));
      }
      case "/delete":
        await kv.delete(key);
        return new Response(null, { status: 204 });
    }
    return new Response("unknown route", { status: 404 });
  },
};
