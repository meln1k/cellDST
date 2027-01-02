#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Send a request while a cell resets after a storage failure (#179).

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/storage_reset_s3.py --binary target/debug/celld
Add --without-fix PATH to run another binary first, which must fail, and
--durability fleet for fleet durability.

Two real nodes share a Moto bucket. A preloaded library fails every write
to a cell's WAL with `EIO` while a trigger file exists, so a Durable Object
write fails, and the core resets the cell: it stops the runtime and restores
the cell from what replication holds. The script removes the trigger as soon
as the failed write answers and sends the next request at once, while the
reset's stop is still in flight. That request never reached the discarded
runtime, so it must be served by the restored cell. A binary without the fix
fails it with `DurabilityUnproven` when the stop lands.
"""

import contextlib
import os
from pathlib import Path
import subprocess

from celld_s3 import durable, main


ROUNDS = 10
WORKER = """
import { DurableObject } from 'cloudflare:workers';
export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS t (v TEXT)');
  }
  async fetch(request) {
    const path = new URL(request.url).pathname;
    this.ctx.storage.sql.exec('INSERT INTO t VALUES (?)', path);
    return new Response('ok');
  }
}
export default {
  fetch(request, env) {
    return env.CELL.get(env.CELL.idFromName('one')).fetch(request);
  },
};
"""
WRANGLER = {
    'name': 'storage-reset',
    'main': 'worker.js',
    'compatibility_date': '2026-01-01',
    'durable_objects': {'bindings': [{'name': 'CELL', 'class_name': 'Cell'}]},
    'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Cell']}],
}
SHIM = Path(__file__).parent / 'fixtures' / 'storage_failure' / 'preload.c'


def run(fleet, fixed):
    library = fleet.project / 'preload.so'
    subprocess.run([os.environ.get('CC', 'cc'), '-shared', '-fPIC', '-o', str(library),
                    str(SHIM), '-ldl'], check=True)
    trigger = fleet.project / 'fault'
    fleet.deploy(WORKER, WRANGLER)
    with contextlib.ExitStack() as stack:
        url = fleet.nodes(stack, 'a', env={
            'LD_PRELOAD': str(library),
            'FAULT_TRIGGER': str(trigger),
            'FAULT_MATCH': '/db.sqlite-wal',
        })[0]
        assert durable(f'{url}/warm') == (200, 'ok')
        failures = []
        for round in range(ROUNDS):
            trigger.write_text('')
            status, body = durable(f'{url}/fail-{round}')
            trigger.unlink()
            assert status != 200, f'a write on a failing disk answered {body}'
            after = durable(f'{url}/after-{round}')
            print(f'{fleet.bucket}: round {round}: failed write {status}, '
                  f'next request {after}', flush=True)
            if after != (200, 'ok'):
                failures.append((round, after))
        if fixed:
            assert not failures, failures
            print(f'{fleet.bucket}: every request sent during a reset was served',
                  flush=True)
        else:
            assert failures, 'the unfixed binary served every request during a reset'
            print(f'{fleet.bucket}: {len(failures)} of {ROUNDS} requests failed '
                  f'during a reset', flush=True)


if __name__ == '__main__':
    main(__doc__.splitlines()[0], run)
