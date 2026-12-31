#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Exercise upstream denoland/celld#326 on two real servers and local S3.

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/scrypt_s3.py --binary target/debug/celld
Add --without-fix PATH to check a binary with the original scrypt stubs too.
Moto supplies HTTP S3, not a real cloud service. celld uses its normal deploy,
startup storage probes, peer routing, and bucket durability paths. No dev mode
or test-only celld hooks are used. All processes and data are disposable.
"""

import contextlib
import json

from celld_s3 import durable, main, request


KEY = (
    "4492c239e5f7cde6b80026c442569a0a51ac2e47e57af11519f19cfec693ad10"
    "da45c7615a5eebd7286336f1e35727d895114939b08e5d1bc23a9d2ddb610bb9"
)
WORKER = """
import { scrypt, scryptSync } from 'node:crypto';
import { DurableObject } from 'cloudflare:workers';
const options = { N: 16384, r: 16, p: 1, maxmem: 128 * 16384 * 16 * 2 };
const derive = () => new Promise((resolve, reject) =>
  scrypt('password', 'salt', 64, options,
    (e, k) => e ? reject(e) : resolve(k)));
export class Keys extends DurableObject {
  async fetch() {
    const key = (await derive()).toString('hex');
    const previous = await this.ctx.storage.get('record');
    if (previous && previous.key !== key) throw new Error('stored key changed');
    const record = { key, count: (previous?.count ?? 0) + 1 };
    await this.ctx.storage.put('record', record);
    return Response.json(record);
  }
}
export default {
  async fetch(request, env) {
    try {
      const path = new URL(request.url).pathname;
      if (path === '/durable') return await env.KEYS.getByName('one').fetch(request);
      const key = path === '/sync'
        ? scryptSync('password', 'salt', 64, options) : await derive();
      return new Response(key.toString('hex'));
    } catch (e) {
      return new Response(`${e.code}: ${e.message}`,
        { status: e.code === 'owner_unreachable' ? 503 : 500 });
    }
  }
};
"""


def run(fleet, fixed):
    fleet.deploy(WORKER, {
        'name': 'scrypt-s3', 'main': 'worker.js', 'compatibility_date': '2026-09-08',
        'compatibility_flags': ['nodejs_compat'],
        'durable_objects': {'bindings': [{'name': 'KEYS', 'class_name': 'Keys'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Keys']}],
    })
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'first')
        for index, url in enumerate(urls):
            for path in ['/', '/sync']:
                status, body = request(url + path)
                if fixed:
                    assert (status, body) == (200, KEY), (url, path, status, body)
                else:
                    assert status == 500 and 'ERR_METHOD_NOT_IMPLEMENTED' in body, (status, body)
                print(f'{fleet.bucket}: node {index} {path}: HTTP {status} {body[:80]}', flush=True)
        if not fixed:
            return
        for count, url in enumerate(urls, 1):
            status, body = request(url + '/durable')
            assert status == 200 and json.loads(body) == {'key': KEY, 'count': count}, body
            print(f'fixed: durable write through node {count - 1}, count={count}', flush=True)
        fleet.assert_durable_ltx()
    # Both nodes have been killed, not drained. New paths hold no local state.
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'fresh')
        status, body = durable(urls[1] + '/durable')
        assert status == 200 and json.loads(body) == {'key': KEY, 'count': 3}, body
        print('fixed: both nodes lost; fresh local state restored key and count=3 from S3', flush=True)


if __name__ == '__main__':
    main(__doc__, run)
    print('PASS: normal celld servers, HTTP S3, both APIs, two-node routing and cold recovery')
