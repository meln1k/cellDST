#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Run a Worker that replaces `Date.now` on two real servers and local S3 (#163).

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/engine_clock_s3.py --binary target/debug/celld
Add --without-fix PATH to check a binary whose engine reads the global
`Date.now` too, and --durability fleet for fleet durability.

The Worker pins `Date.now` to 2100-01-01. It must still see its own clock,
and the engine must not: the cron schedule must run at the next real minute,
a queue message sent with a one-second delay and a workflow's one-second
`step.sleep` must each end a second later, and a KV key put with a 60-second
TTL must expire 60 seconds from now. A binary without the fix schedules all
of them in 2100. `performance.now()`, which the Worker leaves alone, reports
the real turn time.
Moto supplies HTTP S3, not a real cloud service. celld uses its normal deploy,
peer routing, cron cell, queue cell, alarms and S3 durability. No dev mode or
test-only celld hooks are used. All processes and data are disposable.
"""

import contextlib
import json
import re
import time

from celld_s3 import main, request


YEAR_2100 = 4102444800000
WORKER = """
import { WorkflowEntrypoint } from 'cloudflare:workers';
Date.now = () => Date.UTC(2100, 0, 1);
export class Nap extends WorkflowEntrypoint {
  async run(event, step) {
    const sent = event.payload.sent;
    await step.sleep('nap', '1 second');
    console.log('WORKFLOW-WOKE ' + JSON.stringify({ sent, at: performance.now() }));
  }
}
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === '/send') {
      const sent = performance.now();
      // First, so the put reads the clock of this turn's start.
      await env.KV.put('key', 'value', { expirationTtl: 60 });
      await env.QUEUE.send({ sent }, { delaySeconds: 1 });
      await env.NAP.create({ params: { sent } });
      return Response.json({ sent, expiration: (await env.KV.list()).keys[0].expiration });
    }
    return new Response(String(Date.now()));
  },
  async queue(batch) {
    for (const message of batch.messages)
      console.log('QUEUE-DELIVERED ' + JSON.stringify({ ...message.body, at: performance.now() }));
  },
  scheduled(controller) {
    console.log('CRON-FIRED ' + controller.scheduledTime);
  },
};
"""


def logs(fleet):
    return ''.join(log.read_text() for log in fleet.project.glob('*.log'))


def wait(fleet, pattern, seconds):
    deadline = time.monotonic() + seconds
    while True:
        found = re.findall(pattern, logs(fleet))
        if found or time.monotonic() > deadline:
            return found
        time.sleep(1)


def run(fleet, fixed):
    fleet.deploy(WORKER, {
        'name': 'engine-clock', 'main': 'worker.js', 'compatibility_date': '2026-09-08',
        'triggers': {'crons': ['* * * * *']},
        'queues': {
            'producers': [{'binding': 'QUEUE', 'queue': 'engine-clock'}],
            'consumers': [{'queue': 'engine-clock', 'max_batch_size': 1,
                           'max_batch_timeout': 1}],
        },
        'workflows': [{'binding': 'NAP', 'name': 'engine-clock-nap', 'class_name': 'Nap'}],
        'kv_namespaces': [{'binding': 'KV', 'id': 'engine-clock'}],
    })
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'node')
        for url in urls:
            # The Worker's own replacement stays in force for its own code.
            answer = request(url)
            assert answer == (200, str(YEAR_2100)), answer
        status, body = request(urls[1] + '/send')
        assert status == 200, body
        sent = json.loads(body)
        delivered = [json.loads(m) for m in wait(fleet, r'QUEUE-DELIVERED (\S+)', 30)]
        woke = [json.loads(m) for m in wait(fleet, r'WORKFLOW-WOKE (\S+)', 30)]
        print(f'{fleet.bucket}: {sent}; within 30 s: queue deliveries {delivered}, '
              f'workflow wakes {woke}', flush=True)
        # A minute boundary passes within 60 s; arming and firing get 30 more.
        fired = [int(t) for t in wait(fleet, r'CRON-FIRED (-?\d+)', 90)]
        print(f'{fleet.bucket}: cron runs within 90 s: {fired}', flush=True)
        if not fixed:
            assert sent['expiration'] == YEAR_2100 // 1000 + 60, sent
            assert not delivered and not woke and not fired, (delivered, woke, fired)
            return
        # Queues and workflows deliver at least once.
        for late in delivered + woke:
            assert late['sent'] == sent['sent'] and 1000 <= late['at'] - late['sent'] < 30_000, late
        assert delivered and woke, (delivered, woke)
        assert sent['expiration'] == sent['sent'] // 1000 + 60, sent
        assert fired and all(t % 60_000 == 0 and abs(t - sent['sent']) < 150_000
                             for t in fired), fired
        fleet.assert_durable_ltx()


if __name__ == '__main__':
    main(__doc__, run)
    print('PASS: engine scheduling ignores the Worker clock on two celld nodes over S3')
