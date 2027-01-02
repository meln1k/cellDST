#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["boto3==1.40.61"]
# ///
"""Deploy a multi-GB container image over a slow link and run it on two
real celld nodes (upstream denoland/celld#307, fork issue #144).

Build celld first, start a Docker daemon, put esbuild on PATH and VersityGW
(https://github.com/versity/versitygw) on PATH or in $VERSITYGW, then run:
  uv run crates/celld/tests/image_upload_s3.py --binary target/debug/celld
Add --durability fleet for fleet durability, and --without-fix PATH to run
an unfixed binary first, which must fail to upload the image.

celld reaches VersityGW through a proxy that caps the link at --rate MB/s,
shared by every connection as an uplink is. The image carries --size MiB of
random bytes, so it cannot compress. `celld deploy` must upload its tar, and
the nodes must then load it from the bucket and serve from the container.
The S3 client bounds a request at 15 s and an operation at 30 s, so a tar
that must travel as one request over this link never arrives. The nodes
share one Docker daemon, so the first node to load the image can leave the
other finding it present.

When the upload fails, the script seeds the tar out of band, as the issue's
workaround does, and deploys again, so the nodes' load runs either way: a
node that reads the whole tar in one request cannot load it either.
"""

import asyncio
import contextlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from celld_s3 import SECRET, main, port, request, start  # noqa: E402


SERVER = '''import http.server, os
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = str(os.path.getsize("/ballast")).encode()
        self.send_response(200)
        self.end_headers()
        self.wfile.write(body)
http.server.HTTPServer(("", 8080), Handler).serve_forever()
'''

WORKER = '''import { DurableObject } from "cloudflare:workers";

export class Big extends DurableObject {
  async fetch() {
    const container = this.ctx.container;
    if (!container.running) {
      container.start();
      container.monitor().catch((error) => {
        this.failure = String(error?.message ?? error);
      });
    }
    try {
      const reply = await container.getTcpPort(8080).fetch("http://container/");
      return new Response(await reply.text(), { status: reply.status });
    } catch (error) {
      const failure = this.failure ?? String(error?.message ?? error);
      return new Response(failure, { status: 503 });
    }
  }
}

export default {
  fetch(request, env) {
    return env.BIG.get(env.BIG.idFromName("big")).fetch(request);
  },
};
'''


def arguments(parser):
    parser.add_argument('--size', type=int, default=2200, help='image ballast, MiB')
    parser.add_argument('--rate', type=float, default=40, help='link cap, MB/s')


class Link:
    """One direction of the capped link: every connection draws from it."""

    def __init__(self, rate):
        self.rate, self.free = rate, 0.0

    async def take(self, size):
        now = time.monotonic()
        self.free = max(self.free, now) + size / self.rate
        await asyncio.sleep(self.free - now)


async def pump(reader, writer, link):
    try:
        while chunk := await reader.read(64 << 10):
            await link.take(len(chunk))
            writer.write(chunk)
            await writer.drain()
    except (ConnectionError, asyncio.CancelledError):
        pass
    finally:
        writer.close()


def throttle(target, rate):
    """Serve a proxy to `target` capped at `rate` bytes/s each way; return
    its port."""
    up, down = Link(rate), Link(rate)
    listener = socket.create_server(('127.0.0.1', 0))

    async def connection(client_reader, client_writer):
        server_reader, server_writer = await asyncio.open_connection('127.0.0.1', target)
        await asyncio.gather(pump(client_reader, server_writer, up),
                             pump(server_reader, client_writer, down))

    async def serve():
        server = await asyncio.start_server(connection, sock=listener)
        await server.serve_forever()

    threading.Thread(target=lambda: asyncio.run(serve()), daemon=True).start()
    return listener.getsockname()[1]


def versitygw(stack, root, env, args):
    binary = os.environ.get('VERSITYGW') or shutil.which('versitygw')
    assert binary, 'put versitygw on PATH or set VERSITYGW'
    data = root / 's3'
    data.mkdir()
    direct = port()
    log = root / 's3.log'
    start(stack, [binary, '--access', 'local-test', '--secret', SECRET,
                  '--port', f'127.0.0.1:{direct}', 'posix', str(data)], log, env)
    deadline = time.monotonic() + 30
    while True:
        with contextlib.suppress(OSError), socket.create_connection(('127.0.0.1', direct)):
            break
        assert time.monotonic() < deadline, log.read_text()
        time.sleep(0.2)
    return f'http://127.0.0.1:{throttle(direct, args.rate * 1e6)}', f'http://127.0.0.1:{direct}'


def write_project(fleet):
    """The Worker, and an image of random ballast and a server that answers
    the ballast's size."""
    (fleet.project / 'server.py').write_text(SERVER)
    (fleet.project / 'Dockerfile').write_text(
        'FROM python:3.12-alpine\n'
        f'RUN dd if=/dev/urandom of=/ballast bs=1M count={fleet.args.size} 2>/dev/null\n'
        'COPY server.py /server.py\n'
        'CMD ["python3", "/server.py"]\n')
    (fleet.project / 'worker.js').write_text(WORKER)
    (fleet.project / 'wrangler.json').write_text(json.dumps({
        'name': 'big-image', 'main': 'worker.js', 'compatibility_date': '2026-01-01',
        'containers': [{'class_name': 'Big', 'image': './Dockerfile'}],
        'durable_objects': {'bindings': [{'name': 'BIG', 'class_name': 'Big'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Big']}],
    }))


def deploy(fleet):
    """Deploy; return whether it succeeded, and its stderr."""
    started = time.monotonic()
    done = subprocess.run([str(fleet.binary), 'deploy', str(fleet.project), *fleet.flags],
                          env=fleet.env, capture_output=True, text=True)
    took = time.monotonic() - started
    if done.returncode == 0:
        print(f'{fleet.bucket}: deploy succeeded in {took:.0f}s', flush=True)
    else:
        print(f'{fleet.bucket}: deploy FAILED after {took:.0f}s:\n{done.stderr.strip()}',
              flush=True)
    return done.returncode == 0, done.stderr


def seed(fleet, stderr):
    """The issue's workaround: upload the tar the failed deploy names with
    a multipart client, for the next deploy to find."""
    content = re.search(r'deploy/images/([0-9a-f]{64})\.tar', stderr).group(1)
    with tempfile.TemporaryDirectory() as scratch:
        tar = Path(scratch, 'image.tar')
        subprocess.run(['docker', 'save', '-o', str(tar), f'celld-image:{content}'], check=True)
        fleet.s3.upload_file(str(tar), fleet.bucket, f'deploy/images/{content}.tar')
    print(f'{fleet.bucket}: seeded deploy/images/{content}.tar out of band', flush=True)


def image(fleet):
    """The content reference of the test image, the bucket's largest tar
    beside the small fence image's, and the tar's size."""
    listing = fleet.s3.list_objects_v2(Bucket=fleet.bucket, Prefix='deploy/images/')
    sizes = {obj['Key']: obj['Size'] for obj in listing['Contents']}
    print(f'{fleet.bucket}: bucket holds {sizes}', flush=True)
    key = max(sizes, key=sizes.get)
    assert sizes[key] > fleet.args.size << 20, sizes
    return 'celld-image:' + key.removeprefix('deploy/images/').removesuffix('.tar'), sizes[key]


def outcome(log, reference, size):
    """How the node's prewarm settled the image, once it has: 'streamed'
    the whole tar from the bucket, found it 'present' in the engine, or
    'timed out' reading it; None before, and 'other' for any other end."""
    for line in log.read_text().splitlines():
        if reference not in line:
            continue
        if 'loaded from the bucket' in line:
            return 'streamed' if f'bytes={size} ' in line else 'other'
        if 'present in the engine' in line:
            return 'present'
        if 'container image is unavailable' in line:
            return 'timed out' if 'operation timed out' in line else 'other'
    return None


def run(fleet, fixed):
    write_project(fleet)
    uploaded, stderr = deploy(fleet)
    assert uploaded == fixed, f'the deploy uploaded: {uploaded}'
    if not uploaded:
        assert 'operation timed out' in stderr, 'the deploy failed for another reason'
        seed(fleet, stderr)
        assert deploy(fleet)[0], 'the deploy failed with the tar in place'
    reference, size = image(fleet)
    # Untag the image so each node must load the tar from the bucket rather
    # than find it in the engine.
    subprocess.run(['docker', 'rmi', reference], check=True, stdout=subprocess.DEVNULL)
    logs = [fleet.project / f'first-{n}.log' for n in range(2)]
    served, outcomes, (status, body) = None, [None, None], (None, '')
    with contextlib.ExitStack() as stack:
        started = time.monotonic()
        urls = fleet.nodes(stack, 'first')
        deadline = started + 15 * 60
        while time.monotonic() < deadline:
            outcomes = [outcome(log, reference, size) for log in logs]
            if served is None and fixed:
                with contextlib.suppress(OSError, TimeoutError):
                    status, body = request(urls[0] + '/')
                    if (status, body) == (200, str(fleet.args.size << 20)):
                        served = time.monotonic() - started
            if None not in outcomes and (served is not None or not fixed):
                break
            time.sleep(2)
        for n, log in enumerate(logs):
            for line in log.read_text().splitlines():
                if reference in line:
                    print(f'{fleet.bucket}: node {n}: {line.strip()[:400]}', flush=True)
    print(f'{fleet.bucket}: nodes {outcomes}; ' + (
        f'served from the image {served:.0f}s after start' if served is not None
        else f'no node served from the image; last answer {status}: {body[:200]}'), flush=True)
    if fixed:
        assert 'streamed' in outcomes and set(outcomes) <= {'streamed', 'present'}, outcomes
        assert served is not None, 'no node served from the image'
    else:
        assert outcomes == ['timed out', 'timed out'], outcomes


if __name__ == '__main__':
    main(__doc__, run, arguments, server=versitygw)
    print('PASS: a multi-GB image uploaded over a slow link, and a celld node streamed it '
          'from the bucket and served from it')
