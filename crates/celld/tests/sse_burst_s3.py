#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6", "websockets==15.0.1"]
# ///
"""Exercise upstream denoland/celld#301 on two real servers and local S3.

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/sse_burst_s3.py --binary target/debug/celld
Add --durability fleet for fleet durability. --without-fix PATH runs another
binary first, which must end every leg too: no celld release is known to
fail this, so there is no fix to compare against.

The issue's shape, in fixtures/sse_burst: one member holds a WebSocket to a
pool Durable Object, 32 SSE requests fan in through the Worker, the Durable
Object relays each to the member, and the member answers each with three deltas and a done frame
1.5 s later. The Durable Object closes each request's stream from its
WebSocket message handler, and the Worker pipes that stream to its client.
Every client must see all four frames and the end of its body. Moto
supplies HTTP S3; celld uses its normal deploy, peer routing and durability
paths, with no dev mode or test-only hooks.
"""

import asyncio
import contextlib
import json
import time
import urllib.parse
from pathlib import Path

import websockets

from celld_s3 import durable, main


STREAMS = 32
ROUNDS = 3
FIXTURE = Path(__file__).parent / 'fixtures' / 'sse_burst'
EXPECTED = ''.join(f'data: {n}\n\n' for n in range(3)) + 'data: [DONE]\n\n'


async def member(url, pool, stop):
    """The issue's member: answer every request 1.5 s later."""
    ws_url = url.replace('http://', 'ws://') + '/member?pool=' + pool
    async with websockets.connect(ws_url) as ws:
        async def answer(id):
            await asyncio.sleep(1.5)
            for n in range(3):
                await ws.send(json.dumps({'id': id, 'delta': n}))
            await ws.send(json.dumps({'id': id, 'done': True}))
        tasks = []
        while not stop.is_set():
            try:
                frame = await asyncio.wait_for(ws.recv(), 0.2)
            except TimeoutError:
                continue
            tasks.append(asyncio.create_task(answer(json.loads(frame)['id'])))
        await asyncio.gather(*tasks)


async def sse(url, pool, id):
    """One keep-alive client leg: (status, body, whether the body ended)."""
    parts = urllib.parse.urlsplit(url)
    reader, writer = await asyncio.open_connection(parts.hostname, parts.port)
    payload = json.dumps({'model': 'm', 'stream': True,
                          'messages': [{'role': 'user', 'content': id}]}).encode()
    writer.write(f'POST /v1/chat/completions?pool={pool}&id={id} HTTP/1.1\r\n'
                 f'Host: {parts.netloc}\r\nContent-Type: application/json\r\n'
                 f'Content-Length: {len(payload)}\r\n\r\n'.encode() + payload)
    await writer.drain()
    body = b''
    try:
        head = await reader.readuntil(b'\r\n\r\n')
        status = head.split(b' ', 2)[1].decode()
        assert b'transfer-encoding: chunked' in head.lower(), head
        # The body ends at its terminal chunk; the connection stays open.
        while True:
            size = int((await reader.readuntil(b'\r\n')).strip(), 16)
            if size == 0:
                await reader.readuntil(b'\r\n')
                return status, body.decode(), True
            body += (await reader.readexactly(size + 2))[:-2]
    except (OSError, asyncio.IncompleteReadError) as error:
        return f'error {error!r}', body.decode(), False
    finally:
        writer.close()


async def burst(urls, pool):
    stop = asyncio.Event()
    # The member connects through the first node; requests alternate nodes.
    serving = asyncio.create_task(member(urls[0], pool, stop))
    await asyncio.sleep(0.5)
    started = time.monotonic()
    legs = [asyncio.create_task(asyncio.wait_for(sse(urls[n % len(urls)], pool, str(n)), 20))
            for n in range(STREAMS)]
    results = await asyncio.gather(*legs, return_exceptions=True)
    stop.set()
    await serving
    stuck, bad = [], []
    for n, result in enumerate(results):
        if isinstance(result, TimeoutError):
            stuck.append(n)
            continue
        if isinstance(result, BaseException):
            bad.append((n, repr(result)))
            continue
        status, body, complete = result
        if (status, body, complete) != ('200', EXPECTED, True):
            bad.append((n, result))
    return time.monotonic() - started, stuck, bad


def run(fleet, _fixed):
    fleet.deploy((FIXTURE / 'worker.js').read_text(),
                 json.loads((FIXTURE / 'wrangler.json').read_text()))
    failures = 0
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'first')
        for round in range(ROUNDS):
            pool = f'pool-{round}'
            # Place the Durable Object and wait out a new owner's lease.
            status, body = durable(urls[0] + f'/warm?pool={pool}')
            assert (status, body) == (200, 'warm'), (status, body)
            took, stuck, bad = asyncio.run(burst(urls, pool))
            print(f'{fleet.bucket}: round {round}: {STREAMS - len(stuck) - len(bad)}/{STREAMS} '
                  f'ended whole in {took:.1f}s; never ended: {stuck}; wrong: {bad}', flush=True)
            failures += len(stuck) + len(bad)
        fleet.assert_durable_ltx()
    assert failures == 0, f'{failures} legs did not end whole'


if __name__ == '__main__':
    main(__doc__, run)
    print('PASS: two celld servers, HTTP S3, every SSE leg of every burst ended whole')
