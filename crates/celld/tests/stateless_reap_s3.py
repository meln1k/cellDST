#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Exercise upstream denoland/celld#332 on two real servers and local S3.

A stateless Worker's traffic comes in bursts that need two isolates. Each
pass of the 30 s stateless reap retired one of them between two bursts, and
the next burst built a cold isolate: module compile, top-level evaluation
and module-scope state again. With the fix the pool keeps both while bursts
use them, and gives one back once they stop.

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/stateless_reap_s3.py --binary target/debug/celld
  uv run crates/celld/tests/stateless_reap_s3.py --binary target/debug/celld \
    --durability fleet
Add --without-fix PATH to show the churn on an unfixed binary first. Moto
supplies HTTP S3. celld runs its normal deploy, storage probes, peer routing
and durability paths; no dev mode or test-only hooks. About 4 minutes per
binary, because the reap interval is 30 s.
"""

import concurrent.futures
import contextlib
import json
import time

from celld_s3 import durable, main, request


WORKER = """
import { DurableObject } from 'cloudflare:workers';
// Module scope: what a cold isolate builds again.
let isolate;
let served = 0;
export class Counter extends DurableObject {
  async fetch() {
    const count = (await this.ctx.storage.get('count') ?? 0) + 1;
    await this.ctx.storage.put('count', count);
    return Response.json({ count });
  }
}
export default {
  async fetch(request, env) {
    isolate ??= crypto.randomUUID().slice(0, 8);
    served += 1;
    const path = new URL(request.url).pathname;
    if (path === '/durable') return env.COUNTER.getByName('one').fetch(request);
    if (path === '/burn') {
      // One turn of CPU, long enough for a burst's requests to overlap.
      let x = 0;
      for (let i = 0; i < 60_000_000; i++) x = (x * 31 + i) | 0;
      if (x === 42) served += 0;
    }
    return Response.json({ isolate, served });
  }
};
"""

BURST = 3
BURST_EVERY_S = 5
# Three reap passes at least: each interval starts at the node's boot.
TRAFFIC_S = 100
# The first quiet pass may still see the last burst's work; the next does not.
QUIET_S = 70


def burst(url):
    with concurrent.futures.ThreadPoolExecutor(BURST) as pool:
        answers = list(pool.map(lambda _: request(url + '/burn'), range(BURST)))
    for status, body in answers:
        assert status == 200, (status, body)
    return [json.loads(body)['isolate'] for _, body in answers]


def retirements(log):
    # Any pool's retirement logs this line; the isolate ids are the gate.
    return log.read_text().count('isolate retiring')


def run(fleet, fixed):
    fleet.deploy(WORKER, {
        'name': 'stateless-reap', 'main': 'worker.js', 'compatibility_date': '2026-10-01',
        'durable_objects': {'bindings': [{'name': 'COUNTER', 'class_name': 'Counter'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Counter']}],
    })
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'first', env={'CELLD_MAX_STATELESS_ISOLATES': '2'})
        log = fleet.project / 'first-0.log'
        for count, url in enumerate(urls, 1):
            status, body = durable(url + '/durable')
            assert status == 200 and json.loads(body) == {'count': count}, body
        seen = []
        start = time.monotonic()
        while time.monotonic() - start < TRAFFIC_S:
            seen.append(burst(urls[0]))
            time.sleep(BURST_EVERY_S)
        isolates = sorted({isolate for answers in seen for isolate in answers})
        busy = retirements(log)
        print(f'{fleet.bucket}: {len(seen)} bursts over {TRAFFIC_S} s used '
              f'{len(isolates)} isolates {isolates}; {busy} retired during traffic',
              flush=True)
        if not fixed:
            assert len(isolates) >= 3, isolates
            return
        assert len(isolates) == 2, isolates
        time.sleep(QUIET_S)
        quiet = retirements(log) - busy
        print(f'fixed: {quiet} retired after {QUIET_S} s without traffic', flush=True)
        assert quiet >= 1, quiet
        # The pool kept one of the warm isolates, not zero.
        status, body = request(urls[0] + '/')
        assert status == 200 and json.loads(body)['isolate'] in isolates, body
        status, body = durable(urls[1] + '/durable')
        assert status == 200 and json.loads(body) == {'count': 3}, body
        fleet.assert_durable_ltx()


if __name__ == '__main__':
    main(__doc__, run)
    print('PASS: two real celld nodes on HTTP S3 keep the isolates their bursts use')
