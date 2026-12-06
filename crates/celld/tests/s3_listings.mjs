// Real-server S3 control for https://github.com/denoland/celld/issues/328.
// Requires Node, curl with --aws-sigv4, esbuild, and VersityGW v1.11.0.
// node crates/celld/tests/s3_listings.mjs /path/to/celld-before /path/to/celld-after /path/to/versitygw
// Starts only loopback listeners, uses disposable credentials/data, and removes
// them on exit. Unlike local_store's regression tests, both binaries should
// PASS: normal servers use S3, not the SQLite development object store.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { once } from "node:events";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const [before, after, versity] = process.argv.slice(2).map((p) => path.resolve(p));
assert(before && after && versity, "Pass before, after and VersityGW executables");
const root = await mkdtemp(path.join(os.tmpdir(), "celld-s3-listings-"));
const children = new Set();
const requests = [];
let proxy;
// Do not inherit credentials, tuning, or configuration for an existing fleet.
const env = {
  PATH: process.env.PATH,
  HOME: root,
  AWS_ACCESS_KEY_ID: "celld-local-test",
  AWS_SECRET_ACCESS_KEY: randomBytes(24).toString("hex"),
  AWS_REGION: "us-east-1",
  AWS_EC2_METADATA_DISABLED: "true",
  CELLD_DURABILITY: "bucket",
};

async function freePort() {
  const server = net.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = server.address().port;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

async function start(binary, args, extraEnv, log) {
  const output = createWriteStream(log);
  const child = spawn(binary, args, { env: { ...env, ...extraEnv }, stdio: ["ignore", "pipe", "pipe"] });
  const server = {
    child,
    exited: new Promise((resolve) => child.once("close", (code) => {
      output.end(() => {
        children.delete(server);
        resolve(code);
      });
    })),
  };
  children.add(server);
  child.stdout.pipe(output, { end: false });
  child.stderr.pipe(output, { end: false });
  // spawn reports ENOENT/EACCES asynchronously. Await it inside the caller's
  // try/finally, after registering ownership and completion for cleanup.
  await once(child, "spawn");
  return server;
}

async function stop({ child, exited }) {
  if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
  await exited;
}

async function waitFor({ child }, url, ready = (r) => r.ok) {
  for (let attempt = 0; attempt < 300; attempt++) {
    assert(child.exitCode === null && child.signalCode === null, `${url}: server exited`);
    try {
      const response = await fetch(url, { signal: AbortSignal.timeout(2000) });
      await response.arrayBuffer();
      if (ready(response)) return;
    } catch { /* starting */ }
    await delay(200);
  }
  throw new Error(`${url}: did not become ready`);
}

async function json(url, init) {
  const response = await fetch(url, { ...init, signal: AbortSignal.timeout(30000) });
  const body = await response.text();
  assert(response.ok, `${url}: ${response.status} ${body}`);
  return JSON.parse(body);
}

async function sha256(file) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(file)) hash.update(chunk);
  return hash.digest("hex");
}

try {
  const project = path.join(root, "worker");
  await mkdir(path.join(project, "public"), { recursive: true });
  await writeFile(path.join(project, "wrangler.json"), JSON.stringify({
    name: "s3-listings", main: "index.js", compatibility_date: "2026-01-01",
    assets: { directory: "./public", binding: "ASSETS", run_worker_first: true },
    durable_objects: { bindings: [{ name: "COUNTER", class_name: "Counter" }] },
    migrations: [{ tag: "v1", new_sqlite_classes: ["Counter"] }],
    r2_buckets: [{ binding: "FILES", bucket_name: "listing-control" }],
  }));
  await writeFile(path.join(project, "index.js"), `
export class Counter {
  constructor(state) { this.state = state; }
  async fetch() {
    const n = ((await this.state.storage.get("n")) ?? 0) + 1;
    await this.state.storage.put("n", n);
    return Response.json({ n });
  }
}
export default { async fetch(request, env) {
  const url = new URL(request.url);
  if (url.pathname === "/counter") return env.COUNTER.get(env.COUNTER.idFromName("one")).fetch(request);
  if (url.pathname === "/list") return Response.json(await env.FILES.list({ prefix: url.searchParams.get("prefix") ?? "", limit: 1, cursor: url.searchParams.get("cursor") ?? undefined }));
  if (request.method === "PUT") { await env.FILES.put(url.pathname.slice(1), request.body); return Response.json({ ok: true }); }
  return Response.json({ ready: true });
} };
`);
  for (let i = 0; i < 32; i++) await writeFile(path.join(project, "public", `${i}.bin`), randomBytes(1024 * 1024));

  const s3Port = await freePort();
  const s3Root = path.join(root, "s3");
  await mkdir(s3Root);
  await mkdir(path.join(root, "iam"));
  const gateway = await start(versity, ["--port", `127.0.0.1:${s3Port}`, "--iam-dir", path.join(root, "iam"), "posix", s3Root], {
    ROOT_ACCESS_KEY: env.AWS_ACCESS_KEY_ID, ROOT_SECRET_KEY: env.AWS_SECRET_ACCESS_KEY,
  }, path.join(root, "versity.log"));
  await waitFor(gateway, `http://127.0.0.1:${s3Port}/`, () => true);
  // Streaming reverse proxy counts actual S3 response payloads, not SQLite or
  // process-wide I/O. Preserve Host so the original SigV4 signature still verifies.
  proxy = http.createServer((incoming, outgoing) => {
    const entry = {
      method: incoming.method, url: incoming.url, bytes: 0, complete: false,
      finished: new Promise((resolve) => outgoing.once("close", resolve)),
    };
    requests.push(entry);
    const upstream = http.request({ hostname: "127.0.0.1", port: s3Port, method: incoming.method, path: incoming.url, headers: incoming.headers }, (response) => {
      entry.status = response.statusCode;
      outgoing.writeHead(response.statusCode, response.headers);
      response.on("data", (chunk) => { entry.bytes += chunk.length; });
      response.once("end", () => { entry.complete = response.complete; });
      response.on("error", (error) => outgoing.destroy(error));
      response.pipe(outgoing);
    });
    upstream.on("error", (error) => outgoing.destroy(error));
    incoming.pipe(upstream);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  const endpoint = `http://127.0.0.1:${proxy.address().port}`;

  for (const [label, binary] of [["before", before], ["after", after]]) {
    const bucket = `celld-listings-${label}`;
    // Async curl leaves the event loop free to forward its signed request.
    const curl = await start("curl", ["--fail", "--silent", "--show-error", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", `${env.AWS_ACCESS_KEY_ID}:${env.AWS_SECRET_ACCESS_KEY}`, "-X", "PUT", `${endpoint}/${bucket}`], {}, path.join(root, `${label}-create.log`));
    const created = await curl.exited;
    assert.equal(created, 0, "create isolated S3 bucket");
    const flags = ["--bucket", `s3://${bucket}`, "--endpoint", endpoint, "--region", "us-east-1"];
    const deployment = await start(binary, ["deploy", project, ...flags], {}, path.join(root, `${label}-deploy.log`));
    const deployed = await deployment.exited;
    assert.equal(deployed, 0, "deploy fixture with 32 MiB assets");
    const nodes = [];
    for (let i = 0; i < 2; i++) {
      const port = await freePort();
      const peer = await freePort();
      const child = await start(binary, [...flags, "--listen", `127.0.0.1:${port}`, "--internal-listen", `127.0.0.1:${peer}`, "--advertise", `127.0.0.1:${peer}`], {
        CELLD_WATCH: path.join(root, `${label}-node-${i}`),
        CELLD_ASSET_CACHE_DIR: path.join(root, `${label}-assets-${i}`),
      }, path.join(root, `${label}-node-${i}.log`));
      const url = `http://127.0.0.1:${port}`;
      nodes.push({ child, url });
      await waitFor(child, `${url}/.well-known/celld/health`);
      assert.deepEqual(await json(url), { ready: true });
    }
    const idleStart = requests.length;
    // Includes default five-second fleet sampling and the orphan-wake scan.
    await delay(72000);
    const idle = requests.slice(idleStart);
    // Include requests already in flight at the window boundary, but do not
    // mistake an incomplete or failed response for a cheap successful scan.
    await Promise.all(idle.map((r) => r.finished));
    const prefixes = {};
    for (const r of idle) {
      const query = new URL(r.url, endpoint).searchParams;
      if (query.get("list-type") === "2") {
        assert(r.complete, `background listing did not complete: ${r.url}`);
        assert.equal(r.status, 200, `background listing failed: ${r.url}`);
        const prefix = query.get("prefix");
        prefixes[prefix] = (prefixes[prefix] ?? 0) + 1;
      }
    }
    assert(prefixes["nodes/"], "fleet sampling really occurred");
    assert(prefixes["wake/entries/"], "orphan-alarm scan really occurred");
    const idleBytes = idle.reduce((sum, r) => sum + r.bytes, 0);
    assert(idleBytes < 1024 * 1024, `idle reads must not scan 32 MiB asset bodies: ${idleBytes}`);
    for (const key of ["wanted/a", "wanted/b", "unrelated/c"]) await json(`${nodes[0].url}/${key}`, { method: "PUT", body: key });
    const listStart = requests.length;
    for (let i = 0; i < 10; i++) {
      assert.deepEqual((await json(`${nodes[i % 2].url}/list?prefix=missing/`)).objects, []);
      const first = await json(`${nodes[i % 2].url}/list?prefix=wanted/`);
      assert.equal(first.objects.length, 1);
      assert.equal(first.objects[0].key, "wanted/a");
      assert.equal(first.truncated, true);
      const last = await json(`${nodes[i % 2].url}/list?prefix=wanted/&cursor=${encodeURIComponent(first.cursor)}`);
      assert.deepEqual(last.objects.map((o) => o.key), ["wanted/b"]);
      assert.equal(last.truncated, false);
    }
    const listing = requests.slice(listStart);
    await Promise.all(listing.map((r) => r.finished));
    const listBytes = listing.reduce((sum, r) => sum + r.bytes, 0);
    assert(listBytes < 1024 * 1024, `R2 listings must not read asset bodies: ${listBytes}`);
    console.log(JSON.stringify({ label, phase: "listings", binarySha256: await sha256(binary), assetBytes: 32 * 1024 * 1024, idleSeconds: 72, idleRequests: idle.length, idleBytes, idleListPrefixes: prefixes, r2ListCalls: 30, r2S3ResponseBytes: listBytes }));
    assert.equal((await json(`${nodes[0].url}/counter`)).n, 1);
    assert.equal((await json(`${nodes[1].url}/counter`)).n, 2);
    // Killing both nodes prevents a live owner from hiding lost bucket state.
    for (const { child } of nodes) await stop(child);
    // A killed node still owns its lease until its ten-second TTL expires.
    // Avoid a mutating retry while that dead owner is legitimately fenced in.
    await delay(12000);
    const port = await freePort();
    const peer = await freePort();
    const fresh = await start(binary, [...flags, "--listen", `127.0.0.1:${port}`, "--internal-listen", `127.0.0.1:${peer}`, "--advertise", `127.0.0.1:${peer}`], {
      CELLD_WATCH: path.join(root, `${label}-fresh-node`),
      CELLD_ASSET_CACHE_DIR: path.join(root, `${label}-fresh-assets`),
    }, path.join(root, `${label}-fresh-node.log`));
    await waitFor(fresh, `http://127.0.0.1:${port}/.well-known/celld/health`);
    assert.equal((await json(`http://127.0.0.1:${port}/counter`)).n, 3);
    await stop(fresh);
    console.log(JSON.stringify({ label, phase: "recovery", counter: [1, 2, 3], restoredOnFreshNode: true }));
  }
  console.log("PASS: real S3 server control; neither binary reads the development SQLite store");
} catch (error) {
  console.error(`FAIL: ${error.stack}`);
  for (const name of ["versity.log", "before-deploy.log", "before-node-0.log", "before-node-1.log", "before-fresh-node.log", "after-deploy.log", "after-node-0.log", "after-node-1.log", "after-fresh-node.log"]) {
    try { console.error(`--- ${name} ---\n${(await readFile(path.join(root, name), "utf8")).slice(-12000)}`); } catch { /* not started */ }
  }
  process.exitCode = 1;
} finally {
  for (const child of [...children]) await stop(child);
  if (proxy) { proxy.closeAllConnections(); await new Promise((resolve) => proxy.close(resolve)); }
  await rm(root, { recursive: true, force: true });
}
