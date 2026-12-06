// Run with node --test crates/celld/tests/s3_listings.test.mjs (requires curl).
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";

const exec = promisify(execFile);
const harness = fileURLToPath(new URL("./s3_listings.mjs", import.meta.url));

for (const runningGateway of [false, true]) {
  test(`spawn failure cleans up ${runningGateway ? "a running gateway and " : ""}the fixture`, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "celld-harness-test-"));
    const pidFile = path.join(root, "gateway.pid");
    t.after(async () => {
      try { process.kill(Number(await readFile(pidFile, "utf8")), "SIGKILL"); } catch { /* already stopped or never started */ }
      await rm(root, { recursive: true, force: true });
    });
    const missing = path.join(root, "missing-executable");
    let celld = missing;
    let gateway = missing;
    if (runningGateway) {
      gateway = path.join(root, "gateway.mjs");
      // Only a process-lifecycle fixture: no S3 semantics are tested here.
      // Answer the readiness probe and bucket creation, then stay alive until
      // the harness fails to start its first server.
      await writeFile(gateway, `#!${process.execPath}
import http from "node:http";
import fs from "node:fs";
const address = process.argv[process.argv.indexOf("--port") + 1];
http.createServer((request, response) => response.end()).listen(Number(address.split(":")[1]), "127.0.0.1", () => {
  fs.writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
});
`, { mode: 0o755 });
      celld = path.join(root, "celld.mjs");
      // Deployment succeeds, but removes the executable so server startup
      // fails after the gateway is already running.
      await writeFile(celld, `#!${process.execPath}
import fs from "node:fs";
fs.unlinkSync(process.argv[1]);
`, { mode: 0o755 });
    }
    await assert.rejects(exec(process.execPath, [harness, celld, missing, gateway], {
      env: { ...process.env, TMPDIR: root }, timeout: 15000,
    }), { code: 1 });
    assert.deepEqual((await readdir(root)).filter((name) => name.startsWith("celld-s3-listings-")), []);
    if (runningGateway) {
      const pid = Number(await readFile(pidFile, "utf8"));
      assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
    }
  });
}
