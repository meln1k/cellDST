#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Upgrade a fleet whose facet celld 0.5.1 wrote, on two real servers.

Fork issue meln1k/cellDST#138 (upstream denoland/celld#292). Build celld
first, install esbuild on PATH, download celld 0.5.1
(https://github.com/denoland/celld/releases/tag/v0.5.1), then run:
  uv run crates/celld/tests/facet_legacy_import_s3.py \
    --legacy celld-0.5.1 --binary target/debug/celld
Add --without-fix PATH to check an unfixed binary too, --durability fleet for
fleet durability, and --empty to start the upgraded nodes on empty working
directories, so they restore everything from the bucket. With --empty,
--paged pages the root in instead of downloading it, with no background
hydration, and pads it first, so the facet's image stays in pages the root's
local file does not hold yet.

Celld 0.5.1 kept a facet's database as an image in a `_cf_FACETS` row of its
root's database; later versions give each facet a database and stream of its
own, and import that image the first time the facet opens. Two 0.5.1 nodes
serve a root Durable Object that writes a row to its own table and one to a
facet's, twice, and then stop. Both restart on the binary under test, on
their earlier local state or, with --empty, on none. Fixed, the facet reads
back both rows. Unfixed, the facet reads back empty while the root keeps its
rows. A write after the upgrade must reach both, and a third pair of nodes
on empty working directories must restore all of it from the bucket.

Moto supplies HTTP S3, not a real cloud service. celld uses its normal
deploy, facet, restart and durability paths. No dev mode or test-only celld
hooks are used. All processes and data are disposable.
"""

import contextlib
import copy
import json
from pathlib import Path
import signal

from celld_s3 import durable, main


CHILD = """import { DurableObject } from 'cloudflare:workers';
export class Child extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY, v TEXT NOT NULL)');
  }
  write(v) { this.ctx.storage.sql.exec('INSERT INTO items(v) VALUES (?)', v); }
  read() { return this.ctx.storage.sql.exec('SELECT v FROM items ORDER BY id').toArray().map(r => r.v); }
}"""

# The issue's probe: 0.5.1 has no `ctx.exports` and takes a facet's class
# only from a Worker Loader.
WORKER = """import { DurableObject } from 'cloudflare:workers';
const CHILD = %s;
export class Root extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS log(id INTEGER PRIMARY KEY, v TEXT NOT NULL)');
  }
  child() {
    const worker = this.env.LOADER.load({
      compatibilityDate: '2026-09-16',
      mainModule: 'child.js',
      modules: { 'child.js': { js: CHILD } },
    });
    return this.ctx.facets.get('child', () => ({ class: worker.getDurableObjectClass('Child') }));
  }
  pad(bytes) {
    this.ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS pad(b BLOB NOT NULL)');
    for (let i = 0; i < bytes / 65536; i++)
      this.ctx.storage.sql.exec('INSERT INTO pad(b) VALUES (randomblob(65536))');
  }
  async write(v) {
    this.ctx.storage.sql.exec('INSERT INTO log(v) VALUES (?)', v);
    await this.child().write(v);
  }
  async read() {
    return {
      root: this.ctx.storage.sql.exec('SELECT v FROM log ORDER BY id').toArray().map(r => r.v),
      facet: await this.child().read(),
    };
  }
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const stub = env.ROOT.get(env.ROOT.idFromName('probe'));
    if (url.pathname === '/pad') { await stub.pad(Number(url.searchParams.get('bytes'))); return new Response('ok'); }
    if (url.pathname === '/write') { await stub.write(url.searchParams.get('v')); return new Response('ok'); }
    if (url.pathname === '/read') return Response.json(await stub.read());
    return new Response('not found', { status: 404 });
  },
};
""" % json.dumps(CHILD)
WRANGLER = {
    'name': 'facet-probe', 'main': 'worker.js', 'compatibility_date': '2026-09-16',
    'worker_loaders': [{'binding': 'LOADER'}],
    'durable_objects': {'bindings': [{'name': 'ROOT', 'class_name': 'Root'}]},
    'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Root']}],
}


def write(url, value):
    status, body = durable(f'{url}/write?v={value}')
    assert (status, body) == (200, 'ok'), (status, body)


def read(url):
    status, body = durable(f'{url}/read')
    assert status == 200, (status, body)
    return json.loads(body)


def generation(fleet, name, check, env=None):
    """Start two nodes as `name`, run `check(url)`, then stop them gracefully."""
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, name, env=env)
        result = check(urls[0])
        for index in range(2):
            fleet.stop(f'{name}-{index}', signal.SIGTERM)
        return result


def run(fleet, fixed):
    assert fleet.args.empty or not fleet.args.paged, '--paged needs --empty'
    old = copy.copy(fleet)
    old.binary = fleet.args.legacy.resolve()
    old.deploy(WORKER, WRANGLER)

    def seed(url):
        if fleet.args.paged:
            # Pages before the facet's image, so faulting the root's first
            # pages in does not bring the image along.
            status, body = durable(f'{url}/pad?bytes={4 << 20}')
            assert (status, body) == (200, 'ok'), (status, body)
        write(url, 'a1')
        write(url, 'a2')
        return read(url)

    seeded = generation(old, 'old', seed)
    print(f'{fleet.bucket}: celld 0.5.1 wrote {seeded}', flush=True)
    assert seeded == {'root': ['a1', 'a2'], 'facet': ['a1', 'a2']}, seeded

    def upgrade(url):
        before = read(url)
        write(url, 'a3')
        return before, read(url)

    # The same node names reuse 0.5.1's local state; new names start empty.
    # Paged restore leaves a restored root's local file sparse.
    paged = {'CELLD_LTX_PAGED_MIN_MB': '0', 'CELLD_LTX_HYDRATE_MBPS': '0'} if fleet.args.paged else None
    before, after = generation(fleet, 'new' if fleet.args.empty else 'old', upgrade, paged)
    print(f'{fleet.bucket}: after the upgrade {before}, after a write {after}', flush=True)
    if fleet.args.paged:
        logs = ''.join(log.read_text() for log in fleet.project.glob('new-*.log'))
        assert 'paged remote replica' in logs, 'the root was not paged in'
    if not fixed:
        assert before == {'root': ['a1', 'a2'], 'facet': []}, before
        return
    assert before == {'root': ['a1', 'a2'], 'facet': ['a1', 'a2']}, before
    assert after == {'root': ['a1', 'a2', 'a3'], 'facet': ['a1', 'a2', 'a3']}, after

    restored = generation(fleet, 'restored', read)
    print(f'{fleet.bucket}: empty nodes restored {restored}', flush=True)
    assert restored == after, restored
    fleet.assert_durable_ltx()


if __name__ == '__main__':
    def arguments(parser):
        parser.add_argument('--legacy', type=Path, required=True,
                            help='celld 0.5.1, which writes the facet into its root')
        parser.add_argument('--empty', action='store_true',
                            help='start the upgraded nodes on empty working directories')
        parser.add_argument('--paged', action='store_true',
                            help='page every restored cell in, with --empty')

    main(__doc__, run, arguments)
    print('PASS: two real celld servers over HTTP S3; a facet celld 0.5.1 wrote '
          'reads back whole after the upgrade and replicates')
