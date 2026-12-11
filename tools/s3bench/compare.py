#!/usr/bin/env python3
"""Measure what celld builds cost in bucket requests.

Runs every combination of --bin, --scenario, --nodes and --durability for
--rounds rounds, each trial on a fresh bucket in a pinned local RustFS store
behind a logging proxy, and writes one JSON line per trial to
<out>/results.jsonl. report.py prints the results. Ported from
ryuzcorp/cello tools/s3bench (Apache-2.0).
"""

import argparse
import concurrent.futures
import dataclasses
import http.client
import itertools
import json
import math
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable

import boto3
from botocore.config import Config

from cluster import Cluster, cluster, ports, process, wait_until
from count import summarize
from stored import inventory

HERE = Path(__file__).resolve().parent
APP = HERE / "app"
PROXY = HERE / "proxy.py"
# Pinned multi-arch (amd64+arm64) RustFS 1.0.5 store image.
STORE_IMAGE = ("rustfs/rustfs@sha256:"
               "b81d16a90ee25bd9511280127ca1471788c6e874cf0f0da759645f46b2dc1d74")
CONTAINER_PREFIX = "s3bench-"
USER = "s3bench"
REGION = "us-east-1"
LABEL = re.compile(r"[a-z0-9-]{1,16}")
# Churn cells evict after CELLD_IDLE_EVICT_S=10; wait past it.
EVICT_WAIT_S = 13


def latency(samples):
    """Nearest-rank p50/p95/p99 in milliseconds."""
    ordered = sorted(samples)
    return {f"p{p}_ms": round(ordered[min(len(ordered) - 1,
                                          math.ceil(len(ordered) * p / 100) - 1)], 2)
            for p in (50, 95, 99)}


def drive(lanes, timeout=12):
    """Run lanes concurrently, one connection per lane and port.

    A lane is a list of (port, path, delay_s, want) steps run in order, each
    no earlier than delay_s after the shared start. Every step must answer
    2xx with {"n": ...}, equal to want unless want is None. Returns the
    (n, ms) of every step, lane by lane.
    """
    start = time.monotonic() + 0.2

    def run(steps):
        conns = {}
        try:
            out = []
            for port, path, delay, want in steps:
                conn = conns.get(port)
                if conn is None:
                    conn = conns[port] = http.client.HTTPConnection(
                        "127.0.0.1", port, timeout=timeout)
                time.sleep(max(0.0, start + delay - time.monotonic()))
                begun = time.perf_counter()
                conn.request("POST", path)
                res = conn.getresponse()
                body = res.read()
                ms = (time.perf_counter() - begun) * 1000.0
                if not 200 <= res.status < 300:
                    raise RuntimeError(f"{path}: {res.status} {body[:200]!r}")
                n = json.loads(body)["n"]
                if want is not None and n != want:
                    raise RuntimeError(f"{path}: counter {n}, want {want}")
                out.append((n, ms))
            return out
        finally:
            for conn in conns.values():
                conn.close()

    with concurrent.futures.ThreadPoolExecutor(len(lanes)) as pool:
        return list(pool.map(run, lanes))


@dataclasses.dataclass
class Trial:
    """One running fleet, its request log, and its bucket."""
    args: argparse.Namespace
    fleet: Cluster
    log: Path
    s3: object
    bucket: str

    def mark(self):
        return self.log.stat().st_size

    def since(self, mark):
        """The requests logged since mark, counted and priced."""
        return summarize(str(self.log), mark, self.mark())


def churn(t):
    """Short-lived cells: write, idle until evicted, then return once."""
    a = t.args
    mark = t.mark()
    got = drive([[(t.fleet.port(i), f"/agent/{i}/write", turn * 0.8 + i * 0.6 / a.agents,
                   turn + 1) for turn in range(a.turns)] for i in range(a.agents)])
    write = t.since(mark)
    mark = t.mark()
    time.sleep(EVICT_WAIT_S)
    evict = t.since(mark)
    dormant = t.fleet.dormant_count()
    if dormant != a.agents:
        raise RuntimeError(f"{dormant} cells dormant after eviction, want {a.agents}")
    stored = inventory(t.s3, t.bucket, "cells/")
    mark = t.mark()
    back = drive([[(t.fleet.port(i), f"/agent/{i}/write", i * 0.6 / a.agents, a.turns + 1)]
                  for i in range(a.agents)])
    return {"cells": a.agents, "writes": a.agents * (a.turns + 1),
            "windows": {"write": write, "evict": evict, "return": t.since(mark)},
            "latency": {"cold": latency([lane[0][1] for lane in got]),
                        "warm": latency([ms for lane in got for _, ms in lane[1:]]),
                        "return": latency([ms for lane in back for _, ms in lane])},
            "stored": stored}


def hot(t):
    """One primed cell under concurrent writers."""
    a = t.args
    drive([[(t.fleet.port(0), "/hot/write", 0, 1)]])
    mark = t.mark()
    got = drive([[(t.fleet.port(0), "/hot/write", 0, None)] * a.per_client
                 for _ in range(a.clients)])
    writes = a.clients * a.per_client
    if sorted(n for lane in got for n, _ in lane) != list(range(2, writes + 2)):
        raise RuntimeError("hot counters incomplete or duplicated")
    return {"writes": writes, "windows": {"write": t.since(mark)},
            "latency": {"write": latency([ms for lane in got for _, ms in lane])}}


def idle(t):
    """A deployed fleet that serves nothing."""
    time.sleep(t.args.idle_warmup_s)
    mark = t.mark()
    time.sleep(t.args.idle_s)
    return {"seconds": t.args.idle_s, "windows": {"idle": t.since(mark)}}


@dataclasses.dataclass(frozen=True)
class Scenario:
    delay_ms: int  # added to every proxied S3 request
    node_env: dict
    run: Callable[[Trial], dict]


# Write trials poll for the deploy every second so it serves at once; the
# idle trial keeps the production poll, whose reads are part of what it
# measures.
SCENARIOS = {
    "churn": Scenario(100, {"CELLD_IDLE_EVICT_S": "10", "CELLD_DEPLOY_POLL_S": "1"}, churn),
    "hot": Scenario(40, {"CELLD_DEPLOY_POLL_S": "1"}, hot),
    "idle": Scenario(0, {}, idle),
}


@dataclasses.dataclass
class Store:
    s3: object
    port: int
    password: str
    out: Path


def run_trial(args, store, tid, binary, scenario, nodes, durability):
    out = store.out / tid
    out.mkdir()
    bucket = "s3bench-" + tid
    store.s3.create_bucket(Bucket=bucket)
    proxy_port = ports(1)[0]
    endpoint = f"http://127.0.0.1:{proxy_port}"
    log = out / "s3.jsonl"
    log.touch()
    proxy_env = {"PROXY_PORT": str(proxy_port), "UPSTREAM": f"127.0.0.1:{store.port}",
                 "LOG": str(log), "DELAY_MS": str(SCENARIOS[scenario].delay_ms)}
    with process([sys.executable, PROXY], out / "proxy.log", env=proxy_env):
        wait_until(lambda: socket.create_connection(("127.0.0.1", proxy_port), timeout=2).close())
        s3_env = {"AWS_ACCESS_KEY_ID": USER, "AWS_SECRET_ACCESS_KEY": store.password,
                  "AWS_REGION": REGION, "AWS_DEFAULT_REGION": REGION}
        node_env = {**SCENARIOS[scenario].node_env, "CELLD_DURABILITY": durability, **args.env}
        with cluster(binary, nodes, out / "cluster", APP, bucket, endpoint,
                     s3_env, node_env) as fleet:
            return SCENARIOS[scenario].run(Trial(args, fleet, log, store.s3, bucket))


def labelled_binary(value):
    label, sep, path = value.partition("=")
    if not sep or not LABEL.fullmatch(label):
        raise argparse.ArgumentTypeError(
            f"want LABEL=PATH with a label of 1-16 of [a-z0-9-]: {value!r}")
    path = Path(path).resolve()
    if not os.access(path, os.X_OK):
        raise argparse.ArgumentTypeError(f"no executable binary at {path}")
    return label, path


def env_setting(value):
    key, sep, val = value.partition("=")
    if not sep or not key.startswith("CELLD_"):
        raise argparse.ArgumentTypeError(f"want CELLD_NAME=VALUE: {value!r}")
    return key, val


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", required=True, type=Path,
                        help="a new directory for results.jsonl and trial logs")
    parser.add_argument("--bin", action="append", required=True, type=labelled_binary,
                        metavar="LABEL=PATH", help="a celld binary to measure; repeat to compare")
    parser.add_argument("--scenario", nargs="+", choices=list(SCENARIOS), default=list(SCENARIOS))
    parser.add_argument("--nodes", nargs="+", type=int, default=[1, 3])
    parser.add_argument("--durability", nargs="+", choices=["fleet", "bucket"],
                        default=["fleet", "bucket"])
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--agents", type=int, default=24, help="churn cells")
    parser.add_argument("--turns", type=int, default=4, help="churn writes per cell")
    parser.add_argument("--clients", type=int, default=8, help="hot writers")
    parser.add_argument("--per-client", type=int, default=12, help="hot writes per writer")
    parser.add_argument("--idle-s", type=int, default=300, help="measured idle window")
    parser.add_argument("--idle-warmup-s", type=int, default=60,
                        help="wait after the fleet serves before the idle window")
    parser.add_argument("--env", action="append", type=env_setting, default=[],
                        metavar="CELLD_NAME=VALUE", help="extra setting for every node")
    args = parser.parse_args()
    args.env = dict(args.env)
    labels = [label for label, _ in args.bin]
    if len(set(labels)) != len(labels):
        parser.error(f"duplicate --bin labels: {labels}")
    for key in ("nodes", "rounds", "agents", "turns", "clients", "per_client", "idle_s"):
        values = getattr(args, key)
        if min(values if isinstance(values, list) else [values]) < 1:
            parser.error(f"--{key.replace('_', '-')} must be >= 1")
    if args.idle_warmup_s < 0:
        parser.error("--idle-warmup-s must be >= 0")
    docker = shutil.which("docker") or parser.error("docker is required")
    if subprocess.run([docker, "ps", "-q", f"--filter=name=^/{CONTAINER_PREFIX}"],
                      capture_output=True, text=True, timeout=20, check=True).stdout.strip():
        parser.error(f"another {CONTAINER_PREFIX}* run is up; one run per machine")
    try:
        args.out.mkdir(parents=True)
    except FileExistsError:
        parser.error(f"output directory already exists: {args.out}")
    versions = {label: subprocess.run([path, "--version"], capture_output=True, text=True,
                                      timeout=10, check=True).stdout.strip()
                for label, path in args.bin}

    # Keep the caller's AWS settings away from the trial's store client.
    for key in [k for k in os.environ if k.startswith("AWS_")]:
        del os.environ[key]
    os.environ["AWS_CONFIG_FILE"] = os.environ["AWS_SHARED_CREDENTIALS_FILE"] = os.devnull
    store = Store(None, ports(1)[0], f"{USER}-{secrets.token_hex(8)}", args.out.resolve())
    name = f"{CONTAINER_PREFIX}{os.getpid()}-{secrets.token_hex(4)}"
    try:
        # Host networking: the store binds loopback itself, so no Docker
        # bridge is needed, which an orb (gVisor) does not have.
        subprocess.run(
            [docker, "run", "-d", "--name", name, "--network", "host",
             "-e", f"RUSTFS_ACCESS_KEY={USER}", "-e", f"RUSTFS_SECRET_KEY={store.password}",
             STORE_IMAGE, "server", "/data", "--address", f"127.0.0.1:{store.port}"],
            check=True, stdout=subprocess.DEVNULL, timeout=60)
        store.s3 = boto3.client(
            "s3", endpoint_url=f"http://127.0.0.1:{store.port}", region_name=REGION,
            aws_access_key_id=USER, aws_secret_access_key=store.password,
            config=Config(retries={"total_max_attempts": 1}, s3={"addressing_style": "path"},
                          request_checksum_calculation="when_required",
                          response_checksum_validation="when_required"))
        def store_ready():
            try:
                store.s3.list_buckets()
            except Exception as error:  # botocore errors are not OSErrors
                raise AssertionError(str(error)) from error

        wait_until(store_ready, timeout=30)
        with (args.out / "results.jsonl").open("w", encoding="utf-8") as sink:
            for rnd in range(args.rounds):
                # Alternate the binary order so neither build always runs first.
                binaries = args.bin if rnd % 2 == 0 else args.bin[::-1]
                for scenario, nodes, durability, (label, path) in itertools.product(
                        args.scenario, args.nodes, args.durability, binaries):
                    tid = f"r{rnd}-{scenario}-{label}-n{nodes}-{durability}"
                    result = run_trial(args, store, tid, path, scenario, nodes, durability)
                    line = json.dumps({"trial": tid, "round": rnd, "label": label,
                                       "version": versions[label], "scenario": scenario,
                                       "nodes": nodes, "durability": durability, **result},
                                      separators=(",", ":"))
                    print(line, flush=True)
                    sink.write(line + "\n")
                    sink.flush()
    finally:
        subprocess.run([docker, "rm", "-fv", name], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=30)


if __name__ == "__main__":
    main()
