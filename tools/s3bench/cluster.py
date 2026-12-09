#!/usr/bin/env python3
"""Start a trial fleet of celld nodes that share one bucket.

Each node gets only PATH, a trial-local HOME and TMPDIR, the S3 settings,
and the CELLD_* settings the caller passes. Ported from ryuzcorp/cello
tools/s3bench (Apache-2.0).
"""

import contextlib
import http.client
import json
import os
import socket
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

DEPLOY_TIMEOUT_S = 120
NODE_READY_TIMEOUT_S = 90
EXIT_TIMEOUT_S = 5
# The app answers unmatched paths itself and touches no storage, so the
# readiness poll adds no S3 traffic.
PROBE_PATH = "/s3bench-no-such-route"
NOT_FOUND_BODY = b"not found"


class NotReady(Exception):
    """A probe reached a node that is not serving the app yet."""


def ports(n):
    """n distinct free loopback ports."""
    held = [socket.socket() for _ in range(n)]
    try:
        for sock in held:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in held]
    finally:
        for sock in held:
            sock.close()


def wait_until(action, *, timeout=20):
    deadline = time.monotonic() + timeout
    while True:
        try:
            return action()
        except (NotReady, AssertionError, OSError, http.client.HTTPException) as error:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"readiness timed out: {error}") from error
            time.sleep(0.15)


@contextlib.contextmanager
def process(argv, log, *, env):
    """Run argv with its output in log, and stop it on exit."""
    with open(log, "w") as stream:
        proc = subprocess.Popen([str(arg) for arg in argv], env=env,
                                stdout=stream, stderr=subprocess.STDOUT)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=EXIT_TIMEOUT_S)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def _get(port, path, timeout=5):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


@dataclass(frozen=True)
class Cluster:
    public: tuple[int, ...]
    internal: tuple[int, ...]

    def port(self, i):
        """The public port that client i talks to: clients spread round-robin."""
        return self.public[i % len(self.public)]

    def dormant_count(self):
        """Cells the fleet holds hibernated, from each node's /state census."""
        total = 0
        for port in self.internal:
            status, body = _get(port, "/state")
            if status != 200:
                raise RuntimeError(f"/state on 127.0.0.1:{port}: {status} {body[:200]!r}")
            total += int(json.loads(body)["phases"].get("dormant", 0))
        return total


@contextlib.contextmanager
def cluster(binary, nodes, out, app, bucket, endpoint, s3_env, node_env):
    """Deploy app to bucket, then run nodes celld nodes against it."""
    home = Path(out).resolve()
    home.mkdir(parents=True)
    (home / "tmp").mkdir()
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(home),
           "TMPDIR": str(home / "tmp"), "LANG": os.environ.get("LANG", "C.UTF-8"),
           **s3_env, "S3_ENDPOINT": endpoint, "AWS_ENDPOINT_URL": endpoint, **node_env}
    common = ["--bucket", f"s3://{bucket}", "--endpoint", endpoint,
              "--region", s3_env["AWS_REGION"]]
    with open(home / "deploy.log", "w") as deploy_log:
        subprocess.run([binary, "deploy", app, *common], stdout=deploy_log,
                       stderr=subprocess.STDOUT, check=True, timeout=DEPLOY_TIMEOUT_S,
                       env={**env, "CELLD_NODE": "bench", "CELLD_WATCH": str(home / "watch")})
    flat = ports(2 * nodes)
    public, internal = tuple(flat[::2]), tuple(flat[1::2])
    with contextlib.ExitStack() as stack:
        for i, (pub, priv) in enumerate(zip(public, internal)):
            node_dir = home / f"node-{i}"
            node_dir.mkdir()
            addr = f"127.0.0.1:{priv}"
            argv = [binary, *common, "--listen", f"127.0.0.1:{pub}",
                    "--internal-listen", addr, "--advertise", addr]
            proc = stack.enter_context(process(
                argv, home / f"node-{i}.log",
                env={**env, "CELLD_NODE": f"bench-{i}", "CELLD_WATCH": str(node_dir)}))

            def serving(proc=proc, pub=pub, i=i):
                if proc.poll() is not None:
                    raise RuntimeError(f"node {i} exited; see {home}/node-{i}.log")
                status, body = _get(pub, PROBE_PATH)
                if (status, body) != (404, NOT_FOUND_BODY):
                    raise NotReady(f"node {i}: {status} {body[:100]!r}")

            wait_until(serving, timeout=NODE_READY_TIMEOUT_S)
        yield Cluster(public, internal)
