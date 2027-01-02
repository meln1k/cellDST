#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Exercise upstream denoland/celld#290 on two real servers and local S3.

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/moved_cell_files_s3.py --binary target/debug/celld
Add --without-fix PATH to check a binary without the fix too.

A node that dies without a clean stop leaves each resident cell's live
database on its disk. Once the cell has moved to another node, or been
claimed again, nothing opens that file again, and the local cache's byte
limit counts only eviction copies, so the files pile up.

Two ordinary celld nodes run in bucket and then in fleet durability, with
rebalancing off so only a stop moves a cell. Node 0 starts alone and owns
cells `moved`, `kept` and `preserved`. Then:

1. Node 0 is killed (SIGKILL), `moved` moves to node 1, and node 0
   restarts on its old data directory. Its disk must drop `moved`'s live
   database. `kept` still names node 0, so its file stays, which lets a
   later restart find the cell, until `kept` runs on node 0 again at a new
   epoch.
2. Node 0 wakes `preserved` again, leaves with
   `POST /shutdown?handoff=preserve`, `preserved` moves to node 1, and node
   0 restarts and resumes its clean reload. Its disk must drop
   `preserved`'s database, which it can no longer resume.

Every count is read back through the nodes, and at the end from fresh nodes
with empty disks, from S3 alone. Moto supplies HTTP S3, not a real cloud
service. No dev mode or test-only celld hooks are used.
"""

import contextlib
import signal
import time
import urllib.error
import urllib.request

from celld_s3 import durable, main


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
# How long a restarted node gets to settle what its disk holds before the
# script looks: the ownership confirmation runs right after its node lease.
SETTLE_S = 20


def live_epochs(watch):
    """Each cell directory's epochs with a live database, ascending."""
    epochs = {}
    for db in watch.glob('*/ltx/e*/db.sqlite'):
        cell = db.parent.parent.parent.name
        epochs.setdefault(cell, []).append(int(db.parent.name[1:]))
    return {cell: sorted(found) for cell, found in epochs.items()}


def post(url):
    request = urllib.request.Request(url, method='POST')
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def add(url, name, expected):
    status, body = durable(f'{url}/add?name={name}')
    assert (status, body) == (200, str(expected)), (name, status, body)


def read(url, name):
    status, body = durable(f'{url}/read?name={name}')
    assert status == 200, (name, status, body)
    return int(body)


def new_cells(watch, before):
    """The cell directories on `watch` that are not in `before`."""
    return {path.name for path in watch.iterdir() if path.is_dir()} - before


def posture(fleet, fixed, durability):
    """One durability posture's run; returns each cell's name and count."""
    fleet.env = dict(fleet.env, CELLD_DURABILITY=durability, CELLD_REBALANCE_INTERVAL_MS='0')
    label = f'{fleet.bucket} {durability}'
    names = {role: f'{role}-{durability}' for role in ('moved', 'kept', 'preserved')}
    counts = dict.fromkeys(names, 0)
    watch = fleet.project / f'{durability}-0'

    def bump(url, role):
        counts[role] += 1
        add(url, names[role], counts[role])

    # Node 0 starts alone, so it owns every cell. Each cell's directory is
    # named by its id, so note which directory each name created.
    cells = {}
    with contextlib.ExitStack() as stack:
        url0, = fleet.nodes(stack, durability, only=[0])
        for role in names:
            before = set(live_epochs(watch))
            bump(url0, role)
            cells[role], = new_cells(watch, before)
        url1, = fleet.nodes(stack, durability, only=[1])

        # 1. Node 0 dies holding every cell; `moved` moves to node 1.
        fleet.stop(f'{durability}-0', signal.SIGKILL)
        held = live_epochs(watch)
        assert set(held) == set(cells.values()), held
        bump(url1, 'moved')
        url0, = fleet.nodes(stack, durability, only=[0])
        time.sleep(SETTLE_S)
        left = live_epochs(watch)
        print(f'{label}: after a crash and a restart, node 0 keeps live '
              f'{ {role: left.get(cell) for role, cell in cells.items()} }', flush=True)
        if fixed:
            assert cells['moved'] not in left, left
        else:
            assert left.get(cells['moved']) == held[cells['moved']], (held, left)
        assert left.get(cells['kept']) == held[cells['kept']], (held, left)
        # The restarted node serves what it kept at a new epoch, restored
        # from the bucket, and deletes the epoch the crash left.
        assert read(url0, names['kept']) == counts['kept']
        deadline = time.monotonic() + 30
        while min(live_epochs(watch).get(cells['kept'], [0])) <= max(held[cells['kept']]):
            assert time.monotonic() < deadline, (held, live_epochs(watch))
            time.sleep(0.5)
        assert read(url1, names['moved']) == counts['moved']

        # 2. Node 0 wakes `preserved`, leaves with a clean reload, and
        # `preserved` moves to node 1 while it is down.
        bump(url0, 'preserved')
        status, body = post(fleet.internal[f'{durability}-0'] + '/shutdown?handoff=preserve')
        assert status == 200, (status, body)
        fleet.children[f'{durability}-0'].wait(timeout=120)
        log = (fleet.project / f'{durability}-0.log').read_text()
        assert 'clean_reload_prepared' in log, log[-2000:]
        assert cells['preserved'] in live_epochs(watch)
        bump(url1, 'preserved')
        fleet.nodes(stack, durability, only=[0])
        time.sleep(SETTLE_S)
        left = live_epochs(watch)
        print(f'{label}: after a clean reload the cell left, node 0 keeps live '
              f'{left.get(cells["preserved"])} of it', flush=True)
        if fixed:
            assert cells['preserved'] not in left, left
        else:
            assert cells['preserved'] in left, left
        for role in names:
            assert read(url1, names[role]) == counts[role], role
    return [(names[role], counts[role]) for role in names]


def run(fleet, fixed):
    fleet.deploy(WORKER, {
        'name': 'moved-cell-files-s3', 'main': 'worker.js', 'compatibility_date': '2026-08-01',
        'durable_objects': {'bindings': [{'name': 'COUNTER', 'class_name': 'Counter'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Counter']}],
    })
    counts = [count for durability in ('bucket', 'fleet')
              for count in posture(fleet, fixed, durability)]
    # Both nodes were killed. New paths hold no local state, so S3 alone
    # must restore every count the deleted files held.
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'fresh')
        for name, count in counts:
            assert read(urls[0], name) == count, name
        print(f'{fleet.bucket}: fresh nodes restore every count from S3', flush=True)


if __name__ == '__main__':
    main(__doc__, run)
    print('PASS: normal celld servers, HTTP S3, bucket and fleet durability, two nodes, '
          'a crashed or reloaded node drops the local files of cells it no longer runs')
