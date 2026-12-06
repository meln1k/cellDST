#!/usr/bin/env python3
"""Arm a cron schedule at the end of time on two real celld servers over local S3.

From the repository root:
  uv run --with 'moto[server]==5.1.18' --with boto3 \
    python crates/celld/tests/cron_overflow_s3.py target/release/celld

The first deployment sets `Date.now` past the last millisecond an i64 holds,
so the reserved cron cell asks `cron::next_after` for the occurrence after
i64::MAX. None exists, so the cell must retire and `scheduled` must not run.
The second deployment leaves the clock alone, and the schedule must run again
within a minute. Use --expect-bug with an unpatched release binary to check
the original failure: the occurrence wraps to a negative deadline that no wake
entry can carry, so it never fires, and every later arm reads it as a late
tick and leaves it, so the cron stays silent after the clean redeploy too.

Moto is an S3 emulator, not a production-qualified storage provider. This
uses celld's real S3 client, deploy, cron cell, alarms and ownership; it does
not use `celld dev`, LocalStore or the scripted DST handler.
"""

import argparse
import json
import logging
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

import boto3
from moto.server import ThreadedMotoServer


WORKER = r"""
if (SKEW) Date.now = () => 2 ** 63;
export default {
  fetch() { return new Response("up"); },
  scheduled(controller) { console.log("CRON-FIRED " + controller.scheduledTime); },
};
"""


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def read(logs):
    text = ""
    for log in logs:
        log.flush()
        log.seek(0)
        text += log.read()
    return text


def fired(logs):
    return [int(t) for t in re.findall(r"CRON-FIRED (-?\d+)", read(logs))]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda p: str(Path(p).resolve()))
    parser.add_argument("--durability", choices=["bucket", "fleet"], default="bucket")
    parser.add_argument("--expect-bug", action="store_true")
    args = parser.parse_args()
    env = os.environ.copy()
    env.update(
        AWS_ACCESS_KEY_ID=secrets.token_hex(12),
        AWS_SECRET_ACCESS_KEY=secrets.token_hex(24),
        AWS_DEFAULT_REGION="us-east-1",
        AWS_REGION="us-east-1",
        AWS_EC2_METADATA_DISABLED="true",
        CELLD_DURABILITY=args.durability,
        CELLD_DEPLOY_POLL_S="1",
        CELLD_TOKIO_THREADS="2",
    )
    env.pop("AWS_SESSION_TOKEN", None)
    s3port = port()
    endpoint = f"http://127.0.0.1:{s3port}"
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    moto = ThreadedMotoServer(ip_address="127.0.0.1", port=s3port, verbose=False)
    moto.start()
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="us-east-1",
        aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"],
    )
    bucket = "cron-test-" + secrets.token_hex(6)
    s3.create_bucket(Bucket=bucket)
    common = ["--bucket", bucket, "--endpoint", endpoint, "--region", "us-east-1"]
    nodes = []
    logs = []
    project = tempfile.TemporaryDirectory(prefix="celld-s3-cron-")
    root = Path(project.name)
    try:
        app = root / "app"
        app.mkdir()
        (app / "wrangler.jsonc").write_text(
            json.dumps(
                dict(
                    name="cron-overflow-probe",
                    main="index.js",
                    compatibility_date="2026-01-01",
                    triggers=dict(crons=["* * * * *"]),
                )
            )
        )

        def deploy(skew):
            (app / "index.js").write_text(WORKER.replace("SKEW", skew))
            subprocess.run(
                [args.binary, "deploy", str(app), *common], env=env, check=True
            )

        deploy("true")
        addresses = []
        for i in range(2):
            public, internal = port(), port()
            addresses.append(f"http://127.0.0.1:{public}")
            log = open(root / f"node{i}.log", "w+")
            logs.append(log)
            node_env = dict(env, CELLD_WATCH=str(root / f"state{i}"))
            nodes.append(
                subprocess.Popen(
                    [
                        args.binary,
                        *common,
                        "--listen",
                        f"127.0.0.1:{public}",
                        "--internal-listen",
                        f"127.0.0.1:{internal}",
                        "--advertise",
                        f"127.0.0.1:{internal}",
                    ],
                    env=node_env,
                    stdout=log,
                    stderr=log,
                )
            )
        for address in addresses:
            deadline = time.monotonic() + 120
            while True:
                assert all(n.poll() is None for n in nodes), "node exited"
                try:
                    with urllib.request.urlopen(address, timeout=3) as response:
                        if response.read() == b"up":
                            break
                except (OSError, urllib.error.HTTPError):
                    pass
                assert time.monotonic() < deadline, "fleet did not become ready"
                time.sleep(0.25)
        # Every node arms the schedule once it serves.
        time.sleep(15)
        skewed = fired(logs)
        deploy("false")
        # An ordinary occurrence is at most a minute after adoption.
        deadline = time.monotonic() + 80
        while time.monotonic() < deadline and not fired(logs):
            assert all(n.poll() is None for n in nodes), "node exited"
            time.sleep(1)
        after = fired(logs)
        result = dict(
            durability=args.durability,
            nodes=2,
            runs_with_skewed_clock=skewed,
            runs_after_clean_redeploy=after,
            redeploy_adoptions=read(logs).count('event="deployment_adopted"'),
            unpublishable_alarm_warnings=read(logs).count(
                "armed alarm has no committed wake identity"
            ),
        )
        print(json.dumps(result), flush=True)
        assert not skewed, result
        assert result["redeploy_adoptions"] == 2, result
        if args.expect_bug:
            assert not after, result
        else:
            assert after and all(t > 0 and t % 60_000 == 0 for t in after), result
    except BaseException:
        for i, log in enumerate(logs):
            log.flush()
            log.seek(0)
            print(f"NODE {i} LOG:\n" + log.read()[-16000:])
        raise
    finally:
        for node in nodes:
            node.terminate()
        for node in nodes:
            try:
                node.wait(timeout=45)
            except subprocess.TimeoutExpired:
                node.kill()
                node.wait()
        for log in logs:
            log.close()
        moto.stop()
        project.cleanup()


if __name__ == "__main__":
    main()
