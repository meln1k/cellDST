// Production-mode regression for denoland/celld#329. No `celld dev` or mocks.
// Requires Node >=22, curl (SigV4 support), esbuild, a celld binary and MinIO.
// Run from the repo root after `cargo build -p celld --bin celld`:
// MINIO_BIN=/path/to/minio node crates/celld/tests/ws_attachment_s3.mjs
// CELLD_BIN selects a baseline binary; CELLD_TEST_DURABILITY=bucket|fleet.
// Failed runs preserve data and logs; CELLD_TEST_KEEP=1 also keeps successful runs.
// Use MinIO RELEASE.2025-04-22T22-12-26Z, not the incompatible September release.

import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { closeSync, openSync } from "node:fs";
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

const run = promisify(execFile);
const binary = resolve(process.env.CELLD_BIN || "target/debug/celld");
const root = await mkdtemp(join(tmpdir(), "celld-ws-s3-"));
const children = [];
const sockets = [];
const env = {
  ...process.env,
  AWS_ACCESS_KEY_ID: "attachment-test",
  AWS_SECRET_ACCESS_KEY: "attachment-test-only",
  AWS_REGION: "us-east-1",
  MINIO_ROOT_USER: "attachment-test",
  MINIO_ROOT_PASSWORD: "attachment-test-only",
  NO_COLOR: "1",
  CELLD_DURABILITY: process.env.CELLD_TEST_DURABILITY || "bucket",
};
for (const key of ["AWS_SESSION_TOKEN", "AWS_PROFILE", "CELLD_INTERNAL_DEV_STORE",
  "CELLD_CLOUD", "CELLD_BUCKET", "CELLD_ADDR", "CELLD_INTERNAL_ADDR", "CELLD_ADVERTISE"])
  delete env[key];

async function port() {
  const listener = createServer().listen(0, "127.0.0.1");
  await once(listener, "listening");
  const value = listener.address().port;
  await new Promise((resolve, reject) => listener.close(error => error ? reject(error) : resolve()));
  return value;
}

async function start(name, executable, args, extra = {}) {
  const log = openSync(join(root, `${name}.log`), "w");
  try {
    const child = spawn(executable, args, { env: { ...env, ...extra }, stdio: ["ignore", log, log] });
    children.push(child);
    await once(child, "spawn");
    return child;
  } finally {
    closeSync(log);
  }
}

async function ready(url, child) {
  const deadline = Date.now() + 120_000;
  while (Date.now() < deadline) {
    assert.equal(child.exitCode, null, `server exited before ready; logs: ${root}`);
    try {
      if ((await fetch(url, { signal: AbortSignal.timeout(2000) })).ok) return;
    } catch { /* The listener may not be bound yet. */ }
    await delay(200);
  }
  throw new Error(`readiness timed out: ${url}; logs: ${root}`);
}

async function ask(ws, message) {
  const reply = new Promise((resolve, reject) => {
    const onMessage = event => { cleanup(); resolve(event.data); };
    const onClose = event => { cleanup(); reject(new Error(`socket closed: ${event.code}`)); };
    const timer = setTimeout(() => { cleanup(); reject(new Error("reply timed out")); }, 20_000);
    function cleanup() {
      clearTimeout(timer);
      ws.removeEventListener("message", onMessage);
      ws.removeEventListener("close", onClose);
    }
    ws.addEventListener("message", onMessage);
    ws.addEventListener("close", onClose);
  });
  ws.send(message);
  return reply;
}

console.log(`binary=${binary} durability=${env.CELLD_DURABILITY} data=${root}`);
try {
  const endpoint = `http://127.0.0.1:${await port()}`;
  const minio = await start("minio", process.env.MINIO_BIN || "minio", [
    "server", join(root, "s3"), "--address", new URL(endpoint).host,
    "--console-address", `127.0.0.1:${await port()}`,
  ]);
  await ready(`${endpoint}/minio/health/live`, minio);
  const bucket = "attachment-test";
  const s3 = ["--fail", "--silent", "--show-error", "--aws-sigv4", "aws:amz:us-east-1:s3",
    "--user", `${env.AWS_ACCESS_KEY_ID}:${env.AWS_SECRET_ACCESS_KEY}`];
  await run("curl", [...s3, "-X", "PUT", `${endpoint}/${bucket}`]);
  const options = ["--bucket", `s3://${bucket}`, "--endpoint", endpoint, "--region", "us-east-1"];
  const project = join(root, "worker");
  await mkdir(join(project, "src"), { recursive: true });
  await cp(new URL("./fixtures/ws_attachment/index.js", import.meta.url), join(project, "src/index.js"));
  const config = JSON.parse(await readFile(new URL("./fixtures/ws_attachment/wrangler.json", import.meta.url)));
  await writeFile(join(project, "wrangler.json"), JSON.stringify(config));
  async function deploy(version) {
    config.vars.VERSION = version;
    await writeFile(join(project, "wrangler.json"), JSON.stringify(config));
    const output = await run(binary, ["deploy", project, ...options], { env, timeout: 120_000 });
    await writeFile(join(root, `deploy-${version}.log`), output.stdout + output.stderr);
    console.log(`deployed ${version} through S3`);
  }
  await deploy("v1");
  const nodes = [];
  for (let i = 0; i < 3; i++) {
    const publicAddress = `127.0.0.1:${await port()}`;
    const internal = `127.0.0.1:${await port()}`;
    const child = await start(`node${i}`, binary, [...options, "--no-control-plane",
      "--listen", publicAddress, "--internal-listen", internal, "--advertise", internal], {
      CELLD_NODE: `node${i}`, CELLD_WATCH: join(root, `node${i}`),
    });
    nodes.push({ publicAddress, internal, child });
  }
  for (const node of nodes)
    await ready(`http://${node.publicAddress}/.well-known/celld/health`, node.child);
  console.log("three real server nodes ready against MinIO");
  for (const [i, node] of nodes.entries()) {
    for (const order of ["before", "after"]) {
      const ws = new WebSocket(`ws://${node.publicAddress}/${order}`);
      await once(ws, "open", { signal: AbortSignal.timeout(20_000) });
      sockets.push({ ws, node: i, order });
      assert.equal(await ask(ws, "version"), "v1");
      assert.equal(await ask(ws, "stored"), "durable");
    }
    const state = await (await fetch(`http://${node.internal}/state`)).text();
    await writeFile(join(root, `node${i}-before.json`), state);
    const snapshot = JSON.parse(state);
    assert.equal(snapshot.ownership, "s3", "not the dev local store");
    console.log(`node${i} ownership=${snapshot.ownership} owned_cells=${snapshot.owned_cells}`);
  }
  await deploy("v2");
  for (const [i, node] of nodes.entries()) {
    const response = await fetch(`http://${node.internal}/reload`, { method: "POST", signal: AbortSignal.timeout(60_000) });
    const reload = await response.json();
    assert.ok(response.ok && reload.ok, JSON.stringify(reload));
    console.log(`node${i} reload: ${JSON.stringify(reload)}`);
    const state = await (await fetch(`http://${node.internal}/state`)).text();
    await writeFile(join(root, `node${i}-after.json`), state);
  }
  const failures = [];
  for (const { ws, node, order } of sockets) {
    assert.equal(await ask(ws, "version"), "v2", "the open socket must run the new deployment");
    assert.equal(await ask(ws, "stored"), "durable", "SQLite data must survive the deploy");
    const actual = await ask(ws, "?");
    const expected = JSON.stringify({ order, date: "2026-01-02T03:04:05.000Z", count: 7 });
    console.log(`node${node} /${order}: version=v2 stored=durable attachment=${actual}`);
    if (actual !== expected) failures.push(`node${node}/${order}: ${actual}`);
  }
  // Fleet acknowledgements can precede the paced S3 upload. Wait for the
  // actual durable artifact, not an arbitrary sleep or a changed flush interval.
  const tierDeadline = Date.now() + 30_000;
  let listing;
  let keys;
  do {
    ({ stdout: listing } = await run("curl", [...s3, `${endpoint}/${bucket}?list-type=2`], { timeout: 5000 }));
    keys = [...listing.matchAll(/<Key>(.*?)<\/Key>/g)].map(match => match[1]);
    if (keys.some(key => key.endsWith(".ltx") || key.endsWith(".ltxb"))) break;
    await delay(200);
  } while (Date.now() < tierDeadline);
  await writeFile(join(root, "bucket.xml"), listing);
  assert.ok(keys.includes("deploy/current.json"), "S3 has the deployment pointer");
  assert.ok(keys.some(key => key.startsWith("cells/")), "S3 has cell ownership/data");
  const artifacts = keys.filter(key => key.endsWith(".ltx") || key.endsWith(".ltxb"));
  assert.ok(artifacts.length > 0, "S3 has durable SQLite artifacts");
  console.log(`S3 objects=${keys.length} durable artifacts=${artifacts.length}`);
  assert.deepEqual(failures, [], "attachments survive a real deployment on all ingress nodes");
  console.log("PASS: six open sockets retain attachments across an S3-backed deployment");
} catch (error) {
  console.error(error);
  process.exitCode = 1;
} finally {
  for (const { ws } of sockets) ws.close();
  for (const child of children.reverse()) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) continue;
    const exited = once(child, "exit");
    child.kill("SIGTERM");
    await Promise.race([exited, delay(3000)]);
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await exited;
  }
  if (process.exitCode === 1 || process.env.CELLD_TEST_KEEP === "1")
    console.log(`logs and isolated S3 data preserved at ${root}`);
  else await rm(root, { recursive: true, force: true });
}
