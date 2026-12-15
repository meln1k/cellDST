// Each route makes one R2 call, or one multipart upload from start to end,
// and answers what it returned as JSON, so a test drives the API call by
// call, through any node.
const describe = (object) =>
  object && {
    key: object.key,
    size: object.size,
    etag: object.etag,
    httpEtag: object.httpEtag,
    httpMetadata: object.httpMetadata,
    customMetadata: object.customMetadata,
    checksums: object.checksums.toJSON(),
    uploaded: object.uploaded.getTime(),
    range: object.range,
    hasBody: "body" in object,
  };

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const q = (name) => url.searchParams.get(name);
    const key = q("key");
    switch (url.pathname) {
      case "/put": {
        const options = {};
        if (q("type")) options.httpMetadata = { contentType: q("type") };
        if (q("custom")) options.customMetadata = JSON.parse(q("custom"));
        if (q("ifMatch")) options.onlyIf = { etagMatches: q("ifMatch") };
        if (q("ifNoneMatch")) options.onlyIf = { etagDoesNotMatch: q("ifNoneMatch") };
        if (q("sha256")) options.sha256 = q("sha256");
        const stored = await env.BUCKET.put(key, await request.arrayBuffer(), options);
        return Response.json(describe(stored));
      }
      case "/head":
        return Response.json(describe(await env.BUCKET.head(key)));
      case "/get": {
        const options = {};
        if (q("offset") || q("length")) {
          options.range = {};
          if (q("offset")) options.range.offset = Number(q("offset"));
          if (q("length")) options.range.length = Number(q("length"));
        }
        if (q("suffix")) options.range = { suffix: Number(q("suffix")) };
        if (q("ifNoneMatch")) options.onlyIf = { etagDoesNotMatch: q("ifNoneMatch") };
        if (q("uploadedBefore")) {
          options.onlyIf = { uploadedBefore: new Date(Number(q("uploadedBefore"))) };
        }
        if (q("uploadedAfter")) {
          options.onlyIf = { uploadedAfter: new Date(Number(q("uploadedAfter"))) };
        }
        // A Headers object carries Range and If-None-Match the HTTP way.
        if (request.headers.has("range") || request.headers.has("if-none-match")) {
          if (request.headers.has("range")) options.range = request.headers;
          if (request.headers.has("if-none-match")) options.onlyIf = request.headers;
        }
        const object = await env.BUCKET.get(key, options);
        if (object === null) return new Response("null", { status: 404 });
        if (!("body" in object)) {
          return Response.json(describe(object), { status: 412 });
        }
        return new Response(object.body, {
          headers: { "x-object": JSON.stringify(describe(object)) },
        });
      }
      case "/list": {
        const options = {};
        for (const name of ["prefix", "delimiter", "cursor", "startAfter"]) {
          if (q(name)) options[name] = q(name);
        }
        if (q("limit")) options.limit = Number(q("limit"));
        if (q("include")) options.include = q("include").split(",");
        const page = await env.BUCKET.list(options);
        return Response.json({
          keys: page.objects.map((object) => object.key),
          objects: page.objects.map(describe),
          truncated: page.truncated,
          cursor: page.cursor ?? null,
          delimitedPrefixes: page.delimitedPrefixes,
        });
      }
      case "/delete":
        await env.BUCKET.delete(q("keys").split(","));
        return new Response(null, { status: 204 });
      case "/multipart": {
        // R2 needs every part but the last to be at least 5 MiB.
        const first = new Uint8Array(5 << 20).fill(97);
        const last = new TextEncoder().encode("tail");
        const created = await env.BUCKET.createMultipartUpload(key, {
          httpMetadata: { contentType: "application/x-parts" },
          customMetadata: { parts: "2" },
        });
        // Out of order, as R2 allows, and the first part through a handle
        // resumed from the upload's id, as another request would.
        const second = await created.uploadPart(2, last);
        const upload = env.BUCKET.resumeMultipartUpload(key, created.uploadId);
        const one = await upload.uploadPart(1, first);
        const object = await upload.complete([one, second]);
        return Response.json(describe(object));
      }
      case "/multipart-abort": {
        const upload = await env.BUCKET.createMultipartUpload(key);
        await upload.uploadPart(1, "never assembled");
        await upload.abort();
        return Response.json(describe(await env.BUCKET.head(key)));
      }
    }
    return new Response("unknown route", { status: 404 });
  },
};
