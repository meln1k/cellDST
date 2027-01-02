#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Exercise upstream denoland/celld#311 on two real servers and local S3.

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/ltx_retention_s3.py --binary target/debug/celld
Add --without-fix PATH to check a binary without local retention too.

A Durable Object counts requests, one transaction each, on two ordinary
celld nodes in bucket and then in fleet durability. The script counts the
files on the owner's disk:

- local L0 files once compaction has folded the writes;
- live databases of the cell's older epochs after the owner crashed and
  claimed the cell again;
- a live older epoch an earlier process left, after a restart.

Then a graceful handoff, a clean reload that resumes the cell's database,
and fresh nodes with empty disks read the count back from S3. Moto
supplies HTTP S3, not a real cloud service. No dev mode or test-only celld
hooks are used. All processes and data are disposable.
"""

import contextlib
import shutil
import signal
import time
import urllib.error
import urllib.request

from celld_s3 import durable, main, request


WRITES = 120
# A fold every 16 transactions, so a short run folds several times.
FOLD_TXIDS = 16
WORKER = """
import { DurableObject } from 'cloudflare:workers';
export class Counter extends DurableObject {
  async fetch(request) {
    const n = ((await this.ctx.storage.get('n')) ?? 0) + 1;
    if (new URL(request.url).pathname === '/add') {
      await this.ctx.storage.put('n', n);
      return new Response(String(n));
    }
    return new Response(String(n - 1));
  }
}
export default {
  async fetch(request, env) {
    try {
      const { searchParams } = new URL(request.url);
      return await env.COUNTER.getByName(searchParams.get('name')).fetch(request);
    } catch (e) {
      return new Response(`${e.code ?? e.name}: ${e.message}`,
        { status: e.code === 'owner_unreachable' ? 503 : 500 });
    }
  }
};
"""


def local_l0(watch):
    """Local L0 files under a node's data directory."""
    return list(watch.glob('*/ltx/e*/.db.sqlite-litestream/ltx/0/*.ltx'))


def live_epochs(watch):
    """Each cell directory's epochs with a live database, ascending."""
    epochs = {}
    for db in watch.glob('*/ltx/e*/db.sqlite'):
        cell = db.parent.parent.parent.name
        epochs.setdefault(cell, []).append(int(db.parent.name[1:]))
    return {cell: sorted(found) for cell, found in epochs.items()}


def owner(watches):
    """The node whose disk holds the cell's newest live database, by index.
    Each posture runs one cell on its own data directories."""
    newest = {index: max(max(found) for found in live_epochs(watch).values())
              for index, watch in enumerate(watches) if live_epochs(watch)}
    return max(newest, key=newest.get)


def post(url):
    request = urllib.request.Request(url, method='POST')
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def add(url, name, expected):
    status, body = durable(f'{url}/add?name={name}')
    assert (status, body) == (200, str(expected)), (status, body)


def read(url, name):
    status, body = durable(f'{url}/read?name={name}')
    assert status == 200, (status, body)
    return int(body)


def wait_for(check, seconds=30):
    deadline = time.monotonic() + seconds
    while not check():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.5)
    return True


def posture(fleet, fixed, durability):
    """One durability posture's run; returns the cell name and its count."""
    fleet.env = dict(fleet.env, CELLD_DURABILITY=durability,
                     CELLD_LTX_COMPACTION_MIN_TXIDS=str(FOLD_TXIDS))
    name = f'counter-{durability}'
    label = f'{fleet.bucket} {durability}'
    generation = f'{durability}'
    watches = [fleet.project / f'{generation}-{index}' for index in range(2)]
    count = 0

    # 1. Local L0 files of a resident cell after compaction folded them.
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, generation)
        for _ in range(WRITES):
            count += 1
            add(urls[0], name, count)
        held = owner(watches)
        # Once folds caught up: fewer than a fold's worth above the last one,
        # and the newest file at or below it, which the capture reads.
        folded = wait_for(lambda: len(local_l0(watches[held])) <= FOLD_TXIDS)
        files = len(local_l0(watches[held]))
        print(f'{label}: {count} writes leave {files} local L0 files on the owner', flush=True)
        if fixed:
            assert folded, f'{files} local L0 files after {count} writes'
        else:
            assert files >= WRITES, files
        # The nodes are killed here, as a crash would.

    # 2. The crashed owner claims the cell again at a later epoch. Only the
    # owner runs, so the claim lands on it.
    with contextlib.ExitStack() as stack:
        url, = fleet.nodes(stack, generation, only=[held])
        count += 1
        add(url, name, count)
        epochs = live_epochs(watches[held])
        print(f'{label}: after a crash and a new claim, live epochs {epochs}', flush=True)
        (cell, found), = epochs.items()
        if fixed:
            assert len(found) == 1, found
        else:
            assert len(found) == 2, found

    # 3. A live epoch an earlier process left below the newest, on a restart.
    # A copy of the newest epoch stands in for one a crash left at e0, as a
    # node upgraded from a version without the fix holds them.
    newest = max(found)
    stale = watches[held] / cell / 'ltx' / 'e0'
    shutil.copytree(watches[held] / cell / 'ltx' / f'e{newest}', stale)
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, generation)
        epochs = live_epochs(watches[held])
        print(f'{label}: after a restart over a leftover e0, live epochs {epochs}', flush=True)
        assert (0 not in epochs[cell]) == fixed, epochs
        count += 1
        add(urls[1 - held], name, count)
        # 4. A graceful stop hands the cell to the other node.
        owner_now = owner(watches)
        fleet.stop(f'{generation}-{owner_now}', signal.SIGTERM)
        heir = 1 - owner_now
        assert read(urls[heir], name) == count
        print(f'{label}: handed off on SIGTERM; the other node reads {count}', flush=True)
        # 5. A clean reload keeps the cell's database for the next process,
        # which resumes it; the restart's prune must leave it.
        status, body = post(fleet.internal[f'{generation}-{heir}'] + '/shutdown?handoff=preserve')
        assert status == 200, (status, body)
        fleet.children[f'{generation}-{heir}'].wait(timeout=120)
    with contextlib.ExitStack() as stack:
        url, = fleet.nodes(stack, generation, only=[heir])
        count += 1
        add(url, name, count)
        epochs = live_epochs(watches[heir])
        log = (fleet.project / f'{generation}-{heir}.log').read_text()
        print(f'{label}: after a clean reload, live epochs {epochs}', flush=True)
        assert 'resuming clean local replica' in log
        assert [len(found) for found in epochs.values()] == [1], epochs
    return name, count


def run(fleet, fixed):
    fleet.deploy(WORKER, {
        'name': 'ltx-retention-s3', 'main': 'worker.js', 'compatibility_date': '2026-08-01',
        'durable_objects': {'bindings': [{'name': 'COUNTER', 'class_name': 'Counter'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Counter']}],
    })
    counts = [posture(fleet, fixed, durability) for durability in ('bucket', 'fleet')]
    # Both nodes were killed. New paths hold no local state, so S3 alone
    # must restore every count retention left behind.
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'fresh')
        for name, count in counts:
            assert read(urls[0], name) == count, name
        print(f'{fleet.bucket}: fresh nodes restore every count from S3', flush=True)


if __name__ == '__main__':
    main(__doc__, run)
    print('PASS: normal celld servers, HTTP S3, bucket and fleet durability, two nodes, '
          'local L0 retention, superseded epoch pruning on claim and on restart')
